"""Deterministic unit tests for the Holiday Memory Engine reference pipeline."""

from __future__ import annotations

import json
import unittest

from memory_engine import (
    CampaignConfig,
    DateRange,
    FaceBox,
    PhotoAsset,
    ScaleCostInput,
    UserSafetyPolicy,
    assign_rollout_slot,
    build_sample_library,
    compute_face_safe_crop,
    deduplicate_bursts,
    estimate_scale_costs,
    generate_holiday_recap,
    hamming_distance_64,
    parse_utc_timestamp,
    validate_recipe_against_live_library,
)


class HolidayMemoryEngineTests(unittest.TestCase):
    def test_hidden_person_and_hidden_date_ranges_never_leak(self) -> None:
        policy = UserSafetyPolicy(
            hidden_person_ids=frozenset({"ex_partner"}),
            hidden_date_ranges=(DateRange("2026-05-15", "2026-05-25"),),
        )
        config = CampaignConfig(target_count=8, min_eligibility_count=4, max_per_event=2)
        result = generate_holiday_recap("user_42", build_sample_library(), policy, config)

        self.assertTrue(result.eligible)
        selected_ids = {a.asset_id for a in result.selected_assets}
        self.assertNotIn("p09", selected_ids, "Hidden person must never be selected")
        self.assertNotIn("p05", selected_ids, "Hidden date range photo must never be selected")
        self.assertNotIn("p03", selected_ids, "Receipt must never be selected")
        self.assertNotIn("p12", selected_ids, "Corrupt 1970 EXIF timestamp must never be selected")

        by_id = {d.asset_id: d for d in result.decisions}
        self.assertEqual(by_id["p09"].reason, "hidden_person")
        self.assertEqual(by_id["p05"].reason, "hidden_date_range")
        self.assertEqual(by_id["p03"].reason, "excluded_content_class")
        self.assertEqual(by_id["p12"].reason, "invalid_exif_timestamp")

    def test_user_opt_out_short_circuits_completely(self) -> None:
        policy = UserSafetyPolicy(opt_out_recaps=True)
        config = CampaignConfig()
        result = generate_holiday_recap("user_opt_out", build_sample_library(), policy, config)

        self.assertFalse(result.eligible)
        self.assertEqual(result.ineligible_reason, "user_opted_out")
        self.assertIsNone(result.recipe)
        self.assertEqual(result.selected_assets, ())

    def test_burst_deduplication_keeps_higher_quality_frame_regardless_of_order(self) -> None:
        # Second frame in burst has higher quality than first frame.
        early_blur = PhotoAsset(
            "burst_1", "v1", "2026-07-01T12:00:00Z", 4000, 3000, 0xFFFF_0000_0000_0001,
            "picnic", technical_score=0.55, aesthetic_score=0.60,
        )
        later_sharp = PhotoAsset(
            "burst_2", "v1", "2026-07-01T12:00:06Z", 4000, 3000, 0xFFFF_0000_0000_0003,
            "picnic", technical_score=0.92, aesthetic_score=0.90,
        )
        distinct_shot = PhotoAsset(
            "later_3", "v1", "2026-07-01T12:00:10Z", 4000, 3000, 0x0000_FFFF_0000_FFFF,
            "picnic", technical_score=0.80, aesthetic_score=0.80,
        )
        self.assertEqual(hamming_distance_64(early_blur.phash, later_sharp.phash), 1)

        pairs = [
            (early_blur, parse_utc_timestamp(early_blur.captured_at)),
            (later_sharp, parse_utc_timestamp(later_sharp.captured_at)),
            (distinct_shot, parse_utc_timestamp(distinct_shot.captured_at)),
        ]
        kept, decisions = deduplicate_bursts(pairs, CampaignConfig())
        kept_ids = [a.asset_id for a, _ in kept]

        self.assertEqual(kept_ids, ["burst_2", "later_3"])
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].asset_id, "burst_1")
        self.assertEqual(decisions[0].reason, "burst_duplicate")

    def test_diversity_and_event_cap_prevent_single_event_monopoly(self) -> None:
        # 5 high-scoring photos from one event + 3 slightly lower photos from other months/events.
        library = [
            PhotoAsset(f"dinner_{i}", "v1", f"2026-11-20T19:{i:02d}:00Z", 4000, 3000, i * 0x1111_1111_1111, "big-dinner", ("alice",), (), 0.93, 0.93)
            for i in range(5)
        ] + [
            PhotoAsset("beach_1", "v1", "2026-06-10T10:00:00Z", 4000, 3000, 0xABCD_0001_1234_5678, "beach", ("bob",), (), 0.80, 0.82),
            PhotoAsset("hike_1", "v1", "2026-08-14T15:00:00Z", 4000, 3000, 0xDCBA_0002_8765_4321, "hike", ("claire",), (), 0.79, 0.81),
            PhotoAsset("concert_1", "v1", "2026-02-05T21:00:00Z", 4000, 3000, 0x9999_AAAA_BBBB_CCCC, "concert", ("dan",), (), 0.78, 0.80),
        ]
        config = CampaignConfig(target_count=5, min_eligibility_count=4, max_per_event=2, diversity_weight=0.5)
        result = generate_holiday_recap("user_div", library, UserSafetyPolicy(), config)

        self.assertTrue(result.eligible)
        dinner_count = sum(1 for a in result.selected_assets if a.event_id == "big-dinner")
        self.assertLessEqual(dinner_count, 2)
        self.assertEqual(len({a.event_id for a in result.selected_assets}), 4)

    def test_cold_start_user_below_eligibility_floor_skips_recipe(self) -> None:
        tiny_library = build_sample_library()[:3]  # 1 good, 1 burst dup, 1 receipt -> only 1 survivor
        config = CampaignConfig(min_eligibility_count=4)
        result = generate_holiday_recap("new_user", tiny_library, UserSafetyPolicy(), config)

        self.assertFalse(result.eligible)
        self.assertEqual(result.ineligible_reason, "below_eligibility_floor")
        self.assertIsNone(result.recipe)

    def test_face_safe_crop_encloses_off_center_face_within_bounds(self) -> None:
        # Landscape 4:3 photo cropped into a 1:1 square tile; face sits near the right edge.
        face = FaceBox(x=0.76, y=0.18, w=0.14, h=0.22)
        crop = compute_face_safe_crop(4000, 3000, target_aspect=1.0, face_boxes=(face,), zoom_factor=1.0)

        self.assertGreaterEqual(crop.x, 0.0)
        self.assertLessEqual(crop.x + crop.w, 1.0001)
        self.assertGreaterEqual(crop.y, 0.0)
        self.assertLessEqual(crop.y + crop.h, 1.0001)
        # Pixel aspect ratio matches 1.0
        self.assertAlmostEqual((crop.w * 4000) / (crop.h * 3000), 1.0, places=4)
        # Face stays completely inside the computed crop rectangle.
        self.assertLessEqual(crop.x, face.x)
        self.assertGreaterEqual(crop.x + crop.w, face.x2)
        self.assertLessEqual(crop.y, face.y)
        self.assertGreaterEqual(crop.y + crop.h, face.y2)

    def test_recipe_json_is_compact_and_validates_against_live_deletions(self) -> None:
        library = build_sample_library()
        policy = UserSafetyPolicy(
            hidden_person_ids=frozenset({"ex_partner"}),
            hidden_date_ranges=(DateRange("2026-05-15", "2026-05-25"),),
        )
        config = CampaignConfig(target_count=6, min_eligibility_count=4, max_per_event=2)
        result = generate_holiday_recap("user_42", library, policy, config)
        self.assertIsNotNone(result.recipe)
        assert result.recipe is not None

        # Declarative recipe should stay well under 5 KB.
        payload_bytes = result.recipe.payload_bytes()
        self.assertLess(payload_bytes, 5000)
        parsed = json.loads(result.recipe.to_json())
        self.assertEqual(parsed["schemaVersion"], "1.0")
        self.assertEqual(len(parsed["slideshow"]["scenes"]), len(result.selected_assets))

        # Now simulate user deleting one selected photo + hiding "dan" before opening the card.
        mutated_library = [
            PhotoAsset(**{**a.__dict__, "is_deleted": True}) if a.asset_id == "p04" else a
            for a in library
        ]
        updated_policy = UserSafetyPolicy(
            hidden_person_ids=frozenset({"ex_partner", "dan"}),
            hidden_date_ranges=policy.hidden_date_ranges,
        )
        validation = validate_recipe_against_live_library(
            result.recipe, mutated_library, updated_policy, config
        )
        # p04 (deleted), p06 (dan), p11 (dan) removed -> only 3 left (< min_eligibility_count=4)
        self.assertFalse(validation.valid)
        self.assertTrue(validation.needs_regeneration)
        self.assertIn("p04", validation.removed_asset_ids)
        self.assertIn("p06", validation.removed_asset_ids)
        self.assertIsNone(validation.pruned_recipe)

        # If only one photo (p04) is deleted and 5 remain (>= 4), recipe prunes cleanly without regen.
        pruned_check = validate_recipe_against_live_library(
            result.recipe, mutated_library, policy, config
        )
        self.assertTrue(pruned_check.valid)
        self.assertFalse(pruned_check.needs_regeneration)
        self.assertEqual(pruned_check.removed_asset_ids, ("p04",))
        assert pruned_check.pruned_recipe is not None
        self.assertNotIn("p04", pruned_check.pruned_recipe.asset_manifest)

    def test_rollout_slot_is_deterministic_and_timezone_aligned(self) -> None:
        slot_tokyo = assign_rollout_slot("user_tokyo", utc_offset_hours=9, rollout_days=4, local_delivery_hour=8)
        slot_tokyo_again = assign_rollout_slot("user_tokyo", utc_offset_hours=9, rollout_days=4, local_delivery_hour=8)
        self.assertEqual(slot_tokyo, slot_tokyo_again)
        # Same wave day in UTC-8 should deliver 17 hours later than UTC+9.
        slot_la_same_day = assign_rollout_slot("user_tokyo", utc_offset_hours=-8, rollout_days=4, local_delivery_hour=8)
        self.assertAlmostEqual(slot_la_same_day.utc_delivery_hour - slot_tokyo.utc_delivery_hour, 17.0)

    def test_scale_cost_model_shows_order_of_magnitude_savings(self) -> None:
        costs = estimate_scale_costs(ScaleCostInput())
        # At 6% export rate, declarative recipe + lazy export cuts compute & storage by >10x.
        self.assertGreater(costs.cpu_reduction_factor, 10.0)
        self.assertGreater(costs.storage_reduction_factor, 10.0)
        self.assertGreater(costs.egress_reduction_factor, 4.0)
        # Zero export rate should still produce finite, large savings.
        zero_export = estimate_scale_costs(ScaleCostInput(export_rate=0.0))
        self.assertGreater(zero_export.cpu_reduction_factor, 1000.0)
        self.assertGreater(zero_export.storage_reduction_factor, 5000.0)


if __name__ == "__main__":
    unittest.main()
