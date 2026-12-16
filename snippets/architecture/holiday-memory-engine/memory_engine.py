"""Holiday Memory Engine — reference curation, safety, recipe & scale model.

Demonstrates the decoupled architecture photo platforms use to deliver
personalized holiday greeting slideshows, highlight videos, and collages
across hundreds of millions to billions of users without melting transcoding
clusters:

    1. Continuous ingestion-time metadata (precomputed quality, faces, pHash)
    2. Pre-holiday candidate selection + emotional safety gates + burst dedup
       + MMR diversity ranking
    3. Compact declarative JSON recipe compilation (~2-4 KB) with face-safe
       cropping and playback-time stale-asset validation
    4. Late-bound client rendering + lazy MP4 export on Save/Share

Zero external dependencies (Python 3.12 stdlib only).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Iterable, Sequence


# ---------------------------------------------------------------------------
# 1. Domain Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FaceBox:
    """Normalized [0, 1] bounding box for a detected face in an image."""

    x: float
    y: float
    w: float
    h: float

    def __post_init__(self) -> None:
        if not (0.0 <= self.x <= 1.0 and 0.0 <= self.y <= 1.0):
            raise ValueError(f"FaceBox origin out of [0, 1]: ({self.x}, {self.y})")
        if not (0.0 < self.w <= 1.0 and 0.0 < self.h <= 1.0):
            raise ValueError(f"FaceBox size out of (0, 1]: ({self.w}, {self.h})")

    @property
    def x2(self) -> float:
        return min(1.0, self.x + self.w)

    @property
    def y2(self) -> float:
        return min(1.0, self.y + self.h)

    @property
    def area(self) -> float:
        return self.w * self.h


@dataclass(frozen=True)
class PhotoAsset:
    """Pre-indexed metadata produced continuously at photo ingestion time."""

    asset_id: str
    version_etag: str
    captured_at: str  # ISO 8601 UTC timestamp, e.g. "2026-07-14T18:22:10Z"
    width: int
    height: int
    phash: int  # 64-bit perceptual hash for near-duplicate burst detection
    event_id: str
    people_ids: tuple[str, ...] = ()
    face_boxes: tuple[FaceBox, ...] = ()
    technical_score: float = 0.75  # 0..1 sharpness/exposure (NIMA-inspired)
    aesthetic_score: float = 0.75  # 0..1 composition/appeal (NIMA-inspired)
    content_class: str = "photo"  # photo|screenshot|receipt|document|whiteboard|sensitive
    is_favorite: bool = False
    is_deleted: bool = False

    def composite_quality(self, favorite_boost: float = 0.12) -> float:
        """Weighted visual quality score clamped to [0, 1]."""
        base = 0.45 * self.technical_score + 0.55 * self.aesthetic_score
        if self.is_favorite:
            base += favorite_boost
        return max(0.0, min(1.0, base))


@dataclass(frozen=True)
class DateRange:
    """Inclusive YYYY-MM-DD window suppressed from resurfacing."""

    start_date: str
    end_date: str

    def contains_date(self, date_yyyy_mm_dd: str) -> bool:
        return self.start_date <= date_yyyy_mm_dd <= self.end_date


DEFAULT_EXCLUDED_CLASSES = frozenset(
    {"screenshot", "receipt", "document", "whiteboard", "sensitive"}
)


@dataclass(frozen=True)
class UserSafetyPolicy:
    """Hard user and platform suppression rules evaluated before ranking."""

    hidden_person_ids: frozenset[str] = field(default_factory=frozenset)
    hidden_date_ranges: tuple[DateRange, ...] = ()
    excluded_classes: frozenset[str] = DEFAULT_EXCLUDED_CLASSES
    opt_out_recaps: bool = False


@dataclass(frozen=True)
class CampaignConfig:
    """Campaign parameters governing selection, diversity, and rendering."""

    campaign_id: str = "holiday-recap-2026"
    locale: str = "en-US"
    theme_id: str = "warm-winter-2026"
    audio_track_id: str = "cdn://themes/holiday-acoustic-v2.aac"
    target_count: int = 8
    min_eligibility_count: int = 4
    min_technical_score: float = 0.45
    min_aesthetic_score: float = 0.40
    min_valid_year: int = 1995
    burst_window_seconds: int = 90
    burst_max_hamming: int = 8
    diversity_weight: float = 0.45  # 0 = pure quality, 1 = pure diversity
    max_per_event: int = 2
    favorite_boost: float = 0.12
    scene_duration_ms: int = 3200
    transition_ms: int = 450


@dataclass(frozen=True)
class CurationDecision:
    """Auditable per-asset decision produced by the curation pipeline."""

    asset_id: str
    stage: str  # safety_gate | burst_dedup | diversity_rank
    status: str  # selected | rejected | skipped
    reason: str
    detail: str = ""


@dataclass(frozen=True)
class CropRect:
    """Normalized [0, 1] crop rectangle inside the source asset."""

    x: float
    y: float
    w: float
    h: float

    def to_dict(self) -> dict[str, float]:
        return {
            "x": round(self.x, 4),
            "y": round(self.y, 4),
            "w": round(self.w, 4),
            "h": round(self.h, 4),
        }


@dataclass(frozen=True)
class CollageSlot:
    """One tile inside a declarative collage layout."""

    slot_index: int
    asset_id: str
    grid_col: int
    grid_row: int
    col_span: int
    row_span: int
    aspect_ratio: float
    crop: CropRect

    def to_dict(self) -> dict[str, object]:
        return {
            "slot": self.slot_index,
            "assetId": self.asset_id,
            "grid": {
                "col": self.grid_col,
                "row": self.grid_row,
                "colSpan": self.col_span,
                "rowSpan": self.row_span,
            },
            "aspectRatio": round(self.aspect_ratio, 3),
            "crop": self.crop.to_dict(),
        }


@dataclass(frozen=True)
class SlideshowScene:
    """One declarative timeline scene with face-anchored Ken Burns keyframes."""

    scene_index: int
    asset_id: str
    start_ms: int
    duration_ms: int
    transition: str
    start_crop: CropRect
    end_crop: CropRect

    def to_dict(self) -> dict[str, object]:
        return {
            "index": self.scene_index,
            "assetId": self.asset_id,
            "startMs": self.start_ms,
            "durationMs": self.duration_ms,
            "transition": self.transition,
            "kenBurns": {
                "start": self.start_crop.to_dict(),
                "end": self.end_crop.to_dict(),
            },
        }


@dataclass(frozen=True)
class RecapRecipe:
    """Compact declarative storyboard + collage manifest (~2-4 KB JSON)."""

    recipe_id: str
    campaign_id: str
    user_id: str
    locale: str
    theme_id: str
    audio_track_id: str
    generated_at_utc: str
    asset_manifest: dict[str, str]
    collage_slots: tuple[CollageSlot, ...]
    slideshow_scenes: tuple[SlideshowScene, ...]
    schema_version: str = "1.0"
    fallback_mode: str = "static_collage"

    def to_dict(self) -> dict[str, object]:
        return {
            "schemaVersion": self.schema_version,
            "recipeId": self.recipe_id,
            "campaignId": self.campaign_id,
            "userId": self.user_id,
            "locale": self.locale,
            "themeId": self.theme_id,
            "audioTrackId": self.audio_track_id,
            "generatedAtUtc": self.generated_at_utc,
            "fallbackMode": self.fallback_mode,
            "assetManifest": dict(self.asset_manifest),
            "collage": [slot.to_dict() for slot in self.collage_slots],
            "slideshow": {
                "totalDurationMs": sum(s.duration_ms for s in self.slideshow_scenes),
                "scenes": [scene.to_dict() for scene in self.slideshow_scenes],
            },
        }

    def to_json(self, indent: int | None = None) -> str:
        separators = (",", ":") if indent is None else (", ", ": ")
        return json.dumps(self.to_dict(), indent=indent, separators=separators, sort_keys=True)

    def payload_bytes(self) -> int:
        return len(self.to_json(indent=None).encode("utf-8"))


@dataclass(frozen=True)
class CurationResult:
    """End-to-end result of running the holiday recap selector for one user."""

    eligible: bool
    ineligible_reason: str | None
    selected_assets: tuple[PhotoAsset, ...]
    decisions: tuple[CurationDecision, ...]
    recipe: RecapRecipe | None


@dataclass(frozen=True)
class RecipeValidationResult:
    """Result of validating a cached recipe against live user library & policy."""

    valid: bool
    needs_regeneration: bool
    removed_asset_ids: tuple[str, ...]
    stale_etag_asset_ids: tuple[str, ...]
    pruned_recipe: RecapRecipe | None
    reason: str


# ---------------------------------------------------------------------------
# 2. Helpers: Timestamps, Perceptual Hash Distance, and Face-Safe Cropping
# ---------------------------------------------------------------------------


def parse_utc_timestamp(ts: str) -> datetime | None:
    """Parse ISO 8601 UTC timestamp, returning None on malformed EXIF strings."""
    if not ts or not isinstance(ts, str):
        return None
    normalized = ts[:-1] + "+00:00" if ts.endswith("Z") else ts
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def hamming_distance_64(hash_a: int, hash_b: int) -> int:
    """Bitwise Hamming distance between two 64-bit perceptual hashes."""
    return ((hash_a ^ hash_b) & ((1 << 64) - 1)).bit_count()


def compute_face_safe_crop(
    image_width: int,
    image_height: int,
    target_aspect: float,
    face_boxes: Sequence[FaceBox],
    zoom_factor: float = 1.0,
) -> CropRect:
    """Compute a normalized [0, 1] crop matching target_aspect while protecting faces.

    zoom_factor >= 1.0 zooms inward (for example, 1.12 for a Ken Burns end keyframe).
    If multiple faces cannot all fit inside the zoomed crop window, the crop
    centers on the union first and falls back to the largest (primary) face so
    at least the main subject stays intact.
    """
    if image_width <= 0 or image_height <= 0:
        raise ValueError("Image dimensions must be positive")
    if target_aspect <= 0 or zoom_factor < 1.0:
        raise ValueError("target_aspect must be > 0 and zoom_factor must be >= 1.0")

    image_aspect = image_width / image_height
    if image_aspect >= target_aspect:
        # Source is wider than target slot: full height, trimmed width.
        base_h = 1.0
        base_w = target_aspect / image_aspect
    else:
        # Source is taller than target slot: full width, trimmed height.
        base_w = 1.0
        base_h = image_aspect / target_aspect

    crop_w = base_w / zoom_factor
    crop_h = base_h / zoom_factor

    if not face_boxes:
        # Slight upper-third bias (0.45) preserves heads/horizons better than 0.50.
        cx, cy = 0.5, 0.45
    else:
        min_x = min(b.x for b in face_boxes)
        min_y = min(b.y for b in face_boxes)
        max_x = max(b.x2 for b in face_boxes)
        max_y = max(b.y2 for b in face_boxes)
        union_w = max_x - min_x
        union_h = max_y - min_y

        if union_w <= crop_w and union_h <= crop_h:
            cx = (min_x + max_x) / 2.0
            cy = (min_y + max_y) / 2.0
        else:
            # Union exceeds zoomed crop window; anchor on the primary (largest) face.
            primary = max(face_boxes, key=lambda b: b.area)
            cx = (primary.x + primary.x2) / 2.0
            cy = (primary.y + primary.y2) / 2.0

    x = max(0.0, min(1.0 - crop_w, cx - crop_w / 2.0))
    y = max(0.0, min(1.0 - crop_h, cy - crop_h / 2.0))
    return CropRect(x=x, y=y, w=crop_w, h=crop_h)


# ---------------------------------------------------------------------------
# 3. Curation Pipeline: Safety Gate -> Burst Dedup -> Diversity Selector
# ---------------------------------------------------------------------------


def evaluate_safety_and_quality(
    assets: Sequence[PhotoAsset],
    policy: UserSafetyPolicy,
    config: CampaignConfig,
) -> tuple[list[tuple[PhotoAsset, datetime]], list[CurationDecision]]:
    """Hard pre-ranking filter enforcing privacy, emotional safety, and floor quality."""
    survivors: list[tuple[PhotoAsset, datetime]] = []
    decisions: list[CurationDecision] = []

    for asset in assets:
        if asset.is_deleted:
            decisions.append(
                CurationDecision(asset.asset_id, "safety_gate", "rejected", "deleted_asset")
            )
            continue

        dt = parse_utc_timestamp(asset.captured_at)
        if dt is None or dt.year < config.min_valid_year:
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "safety_gate",
                    "rejected",
                    "invalid_exif_timestamp",
                    detail=asset.captured_at,
                )
            )
            continue

        if asset.content_class in policy.excluded_classes:
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "safety_gate",
                    "rejected",
                    "excluded_content_class",
                    detail=asset.content_class,
                )
            )
            continue

        hidden_hits = sorted(set(asset.people_ids) & policy.hidden_person_ids)
        if hidden_hits:
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "safety_gate",
                    "rejected",
                    "hidden_person",
                    detail=",".join(hidden_hits),
                )
            )
            continue

        day_str = dt.strftime("%Y-%m-%d")
        blocked_range = next(
            (r for r in policy.hidden_date_ranges if r.contains_date(day_str)),
            None,
        )
        if blocked_range is not None:
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "safety_gate",
                    "rejected",
                    "hidden_date_range",
                    detail=f"{blocked_range.start_date}..{blocked_range.end_date}",
                )
            )
            continue

        if (
            asset.technical_score < config.min_technical_score
            or asset.aesthetic_score < config.min_aesthetic_score
        ):
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "safety_gate",
                    "rejected",
                    "low_visual_quality",
                    detail=f"tech={asset.technical_score:.2f},aes={asset.aesthetic_score:.2f}",
                )
            )
            continue

        survivors.append((asset, dt))

    return survivors, decisions


def deduplicate_bursts(
    candidates: Sequence[tuple[PhotoAsset, datetime]],
    config: CampaignConfig,
) -> tuple[list[tuple[PhotoAsset, datetime]], list[CurationDecision]]:
    """Collapse chronologically close near-duplicates, keeping the sharpest/best frame."""
    ordered = sorted(candidates, key=lambda pair: (pair[1], pair[0].asset_id))
    kept: list[tuple[PhotoAsset, datetime]] = []
    decisions: list[CurationDecision] = []

    for asset, dt in ordered:
        matched_idx: int | None = None
        for idx in range(len(kept) - 1, -1, -1):
            prev_asset, prev_dt = kept[idx]
            delta_s = (dt - prev_dt).total_seconds()
            if delta_s > config.burst_window_seconds:
                break
            dist = hamming_distance_64(asset.phash, prev_asset.phash)
            if dist <= config.burst_max_hamming:
                matched_idx = idx
                break

        if matched_idx is None:
            kept.append((asset, dt))
            continue

        incumbent_asset, _ = kept[matched_idx]
        new_score = asset.composite_quality(config.favorite_boost)
        old_score = incumbent_asset.composite_quality(config.favorite_boost)

        if new_score > old_score:
            kept[matched_idx] = (asset, dt)
            decisions.append(
                CurationDecision(
                    incumbent_asset.asset_id,
                    "burst_dedup",
                    "rejected",
                    "burst_duplicate",
                    detail=f"replaced_by={asset.asset_id}",
                )
            )
        else:
            decisions.append(
                CurationDecision(
                    asset.asset_id,
                    "burst_dedup",
                    "rejected",
                    "burst_duplicate",
                    detail=f"kept={incumbent_asset.asset_id}",
                )
            )

    return kept, decisions


def select_diverse_candidates(
    candidates: Sequence[tuple[PhotoAsset, datetime]],
    config: CampaignConfig,
) -> tuple[list[tuple[PhotoAsset, datetime]], list[CurationDecision]]:
    """MMR-style greedy selector balancing visual quality with event/month/person spread."""
    remaining = list(candidates)
    selected: list[tuple[PhotoAsset, datetime]] = []
    decisions: list[CurationDecision] = []

    event_counts: dict[str, int] = {}
    month_counts: dict[str, int] = {}
    person_counts: dict[str, int] = {}

    w_div = max(0.0, min(1.0, config.diversity_weight))
    w_qual = 1.0 - w_div

    while remaining and len(selected) < config.target_count:
        best_idx: int | None = None
        best_score = -1.0

        for idx, (asset, dt) in enumerate(remaining):
            if event_counts.get(asset.event_id, 0) >= config.max_per_event:
                continue

            quality = asset.composite_quality(config.favorite_boost)
            month_key = dt.strftime("%Y-%m")

            # Novelty terms decay smoothly as an event, month, or person repeats.
            event_novelty = 1.0 / (1.0 + event_counts.get(asset.event_id, 0))
            month_novelty = 1.0 / (1.0 + month_counts.get(month_key, 0))
            if asset.people_ids:
                person_novelty = sum(
                    1.0 / (1.0 + person_counts.get(pid, 0)) for pid in asset.people_ids
                ) / len(asset.people_ids)
            else:
                person_novelty = 0.5  # Scenic / non-portrait shots get neutral novelty.

            novelty = 0.45 * event_novelty + 0.35 * month_novelty + 0.20 * person_novelty
            combined = w_qual * quality + w_div * novelty

            # Deterministic tie-break by asset_id.
            if combined > best_score or (
                math.isclose(combined, best_score, rel_tol=1e-9, abs_tol=1e-12)
                and best_idx is not None
                and asset.asset_id < remaining[best_idx][0].asset_id
            ):
                best_score = combined
                best_idx = idx

        if best_idx is None:
            break

        chosen_asset, chosen_dt = remaining.pop(best_idx)
        selected.append((chosen_asset, chosen_dt))
        event_counts[chosen_asset.event_id] = event_counts.get(chosen_asset.event_id, 0) + 1
        m_key = chosen_dt.strftime("%Y-%m")
        month_counts[m_key] = month_counts.get(m_key, 0) + 1
        for pid in chosen_asset.people_ids:
            person_counts[pid] = person_counts.get(pid, 0) + 1

        decisions.append(
            CurationDecision(
                chosen_asset.asset_id,
                "diversity_rank",
                "selected",
                "selected_for_recap",
                detail=f"rank_score={best_score:.3f},event={chosen_asset.event_id}",
            )
        )

    for asset, _ in remaining:
        reason = (
            "event_cap_reached"
            if event_counts.get(asset.event_id, 0) >= config.max_per_event
            else "below_cutoff"
        )
        decisions.append(
            CurationDecision(asset.asset_id, "diversity_rank", "skipped", reason)
        )

    # Storyboards play chronologically for narrative arc.
    selected.sort(key=lambda pair: (pair[1], pair[0].asset_id))
    return selected, decisions


# ---------------------------------------------------------------------------
# 4. Declarative Recipe Compiler & Live Playback Validator
# ---------------------------------------------------------------------------


# 4-column responsive collage templates keyed by slot index (hero + supporting tiles).
_COLLAGE_TEMPLATE: tuple[tuple[int, int, int, int, float], ...] = (
    # (col, row, col_span, row_span, aspect_ratio)
    (0, 0, 2, 2, 1.0),
    (2, 0, 2, 1, 2.0),
    (2, 1, 1, 1, 1.0),
    (3, 1, 1, 1, 1.0),
    (0, 2, 1, 1, 1.0),
    (1, 2, 2, 1, 2.0),
    (3, 2, 1, 1, 1.0),
    (0, 3, 4, 1, 3.0),
)


def compile_recipe(
    user_id: str,
    selected_assets: Sequence[PhotoAsset],
    config: CampaignConfig,
    generated_at_utc: str = "2026-12-20T06:00:00Z",
) -> RecapRecipe:
    """Compile selected assets into a ~2-4 KB declarative collage + slideshow recipe."""
    manifest = {asset.asset_id: asset.version_etag for asset in selected_assets}

    # Deterministic recipe ID keyed to user, campaign, and exact asset manifest.
    digest_input = f"{user_id}|{config.campaign_id}|{sorted(manifest.items())}".encode("utf-8")
    recipe_id = f"rcp_{hashlib.sha256(digest_input).hexdigest()[:12]}"

    collage_slots: list[CollageSlot] = []
    # Put highest-quality photo in the hero collage tile while keeping slideshow chronological.
    collage_order = sorted(
        selected_assets,
        key=lambda a: (-a.composite_quality(config.favorite_boost), a.asset_id),
    )
    for idx, asset in enumerate(collage_order[: len(_COLLAGE_TEMPLATE)]):
        col, row, col_span, row_span, aspect = _COLLAGE_TEMPLATE[idx]
        crop = compute_face_safe_crop(
            asset.width, asset.height, target_aspect=aspect, face_boxes=asset.face_boxes
        )
        collage_slots.append(
            CollageSlot(
                slot_index=idx,
                asset_id=asset.asset_id,
                grid_col=col,
                grid_row=row,
                col_span=col_span,
                row_span=row_span,
                aspect_ratio=aspect,
                crop=crop,
            )
        )

    slideshow_scenes: list[SlideshowScene] = []
    cursor_ms = 0
    for idx, asset in enumerate(selected_assets):
        wide_crop = compute_face_safe_crop(
            asset.width,
            asset.height,
            target_aspect=16.0 / 9.0,
            face_boxes=asset.face_boxes,
            zoom_factor=1.0,
        )
        zoomed_crop = compute_face_safe_crop(
            asset.width,
            asset.height,
            target_aspect=16.0 / 9.0,
            face_boxes=asset.face_boxes,
            zoom_factor=1.14,
        )
        # Alternate zoom-in and zoom-out across scenes for gentle visual rhythm.
        start_crop, end_crop = (wide_crop, zoomed_crop) if idx % 2 == 0 else (zoomed_crop, wide_crop)
        transition = "fade_in" if idx == 0 else "crossfade"
        slideshow_scenes.append(
            SlideshowScene(
                scene_index=idx,
                asset_id=asset.asset_id,
                start_ms=cursor_ms,
                duration_ms=config.scene_duration_ms,
                transition=transition,
                start_crop=start_crop,
                end_crop=end_crop,
            )
        )
        cursor_ms += config.scene_duration_ms - config.transition_ms

    return RecapRecipe(
        recipe_id=recipe_id,
        campaign_id=config.campaign_id,
        user_id=user_id,
        locale=config.locale,
        theme_id=config.theme_id,
        audio_track_id=config.audio_track_id,
        generated_at_utc=generated_at_utc,
        asset_manifest=manifest,
        collage_slots=tuple(collage_slots),
        slideshow_scenes=tuple(slideshow_scenes),
    )


def generate_holiday_recap(
    user_id: str,
    assets: Sequence[PhotoAsset],
    policy: UserSafetyPolicy,
    config: CampaignConfig,
    generated_at_utc: str = "2026-12-20T06:00:00Z",
) -> CurationResult:
    """Run the full pre-holiday curation and declarative recipe pipeline for one user."""
    if policy.opt_out_recaps:
        return CurationResult(
            eligible=False,
            ineligible_reason="user_opted_out",
            selected_assets=(),
            decisions=(),
            recipe=None,
        )

    safe_candidates, safety_decisions = evaluate_safety_and_quality(assets, policy, config)
    deduped, burst_decisions = deduplicate_bursts(safe_candidates, config)
    selected_pairs, rank_decisions = select_diverse_candidates(deduped, config)
    all_decisions = tuple(safety_decisions + burst_decisions + rank_decisions)

    if len(selected_pairs) < config.min_eligibility_count:
        return CurationResult(
            eligible=False,
            ineligible_reason="below_eligibility_floor",
            selected_assets=tuple(a for a, _ in selected_pairs),
            decisions=all_decisions,
            recipe=None,
        )

    selected_assets = tuple(a for a, _ in selected_pairs)
    recipe = compile_recipe(
        user_id=user_id,
        selected_assets=selected_assets,
        config=config,
        generated_at_utc=generated_at_utc,
    )
    return CurationResult(
        eligible=True,
        ineligible_reason=None,
        selected_assets=selected_assets,
        decisions=all_decisions,
        recipe=recipe,
    )


def validate_recipe_against_live_library(
    recipe: RecapRecipe,
    live_assets: Sequence[PhotoAsset],
    live_policy: UserSafetyPolicy,
    config: CampaignConfig,
) -> RecipeValidationResult:
    """Verify cached recipe assets at playback time against deletions & policy updates.

    Because pre-holiday recipes are materialized days before the user opens the
    app, an asset may have been deleted, unshared, edited, or hidden in the
    meantime. The client/edge validator strips newly-invalid assets and either
    recompiles a pruned recipe or marks the card for regeneration.
    """
    if live_policy.opt_out_recaps:
        return RecipeValidationResult(
            valid=False,
            needs_regeneration=False,
            removed_asset_ids=tuple(recipe.asset_manifest.keys()),
            stale_etag_asset_ids=(),
            pruned_recipe=None,
            reason="user_opted_out",
        )

    live_by_id = {asset.asset_id: asset for asset in live_assets}
    removed: list[str] = []
    stale_etags: list[str] = []
    surviving_assets: list[PhotoAsset] = []

    for asset_id, expected_etag in recipe.asset_manifest.items():
        live = live_by_id.get(asset_id)
        if live is None or live.is_deleted:
            removed.append(asset_id)
            continue

        # Re-check live safety policy (e.g., user hid a person or date yesterday).
        dt = parse_utc_timestamp(live.captured_at)
        if (
            dt is None
            or live.content_class in live_policy.excluded_classes
            or bool(set(live.people_ids) & live_policy.hidden_person_ids)
            or any(r.contains_date(dt.strftime("%Y-%m-%d")) for r in live_policy.hidden_date_ranges)
        ):
            removed.append(asset_id)
            continue

        if live.version_etag != expected_etag:
            stale_etags.append(asset_id)

        surviving_assets.append(live)

    if not removed and not stale_etags:
        return RecipeValidationResult(
            valid=True,
            needs_regeneration=False,
            removed_asset_ids=(),
            stale_etag_asset_ids=(),
            pruned_recipe=recipe,
            reason="ok",
        )

    if len(surviving_assets) < config.min_eligibility_count:
        return RecipeValidationResult(
            valid=False,
            needs_regeneration=True,
            removed_asset_ids=tuple(removed),
            stale_etag_asset_ids=tuple(stale_etags),
            pruned_recipe=None,
            reason="below_eligibility_after_prune",
        )

    surviving_assets.sort(
        key=lambda a: (parse_utc_timestamp(a.captured_at) or datetime.min.replace(tzinfo=timezone.utc), a.asset_id)
    )
    pruned = compile_recipe(
        user_id=recipe.user_id,
        selected_assets=surviving_assets,
        config=config,
        generated_at_utc=recipe.generated_at_utc,
    )
    return RecipeValidationResult(
        valid=True,
        needs_regeneration=False,
        removed_asset_ids=tuple(removed),
        stale_etag_asset_ids=tuple(stale_etags),
        pruned_recipe=pruned,
        reason="pruned_or_refreshed",
    )


# ---------------------------------------------------------------------------
# 5. Timezone-Staggered Rollout Planner & Billion-User Cost Estimator
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RolloutSlot:
    """Scheduled delivery cohort for one user to avoid midnight-UTC cliffs."""

    user_id: str
    utc_offset_hours: int
    wave_day: int  # 0 .. rollout_days - 1
    utc_delivery_hour: float  # Hours elapsed since campaign_start_utc


def assign_rollout_slot(
    user_id: str,
    utc_offset_hours: int,
    rollout_days: int = 4,
    local_delivery_hour: int = 8,
) -> RolloutSlot:
    """Deterministically assign a user to a multi-day timezone-aligned wave.

    Delivering at 08:00 local time across a deterministic day cohort spreads
    notification, metadata, and thumbnail traffic smoothly over 24 * rollout_days
    hours instead of spiking every user at 00:00 UTC.
    """
    if rollout_days < 1:
        raise ValueError("rollout_days must be >= 1")
    if not (-12 <= utc_offset_hours <= 14):
        raise ValueError("utc_offset_hours must be in [-12, 14]")

    bucket_hash = int(hashlib.sha256(user_id.encode("utf-8")).hexdigest()[:8], 16)
    wave_day = bucket_hash % rollout_days
    # Convert local target hour on wave_day to hours relative to UTC day 0 midnight.
    utc_hour = wave_day * 24.0 + (local_delivery_hour - utc_offset_hours)
    return RolloutSlot(
        user_id=user_id,
        utc_offset_hours=utc_offset_hours,
        wave_day=wave_day,
        utc_delivery_hour=utc_hour,
    )


@dataclass(frozen=True)
class ScaleCostInput:
    """Transparent parameters for back-of-the-envelope capacity comparisons."""

    eligible_users: int = 1_000_000_000
    open_rate: float = 0.35
    export_rate: float = 0.06  # Fraction of eligible users who export/share an MP4
    rollout_window_hours: float = 96.0  # 4-day staggered rollout
    mp4_transcode_cpu_seconds: float = 18.0  # vCPU-seconds per 30s 1080p clip
    recipe_generation_cpu_ms: float = 12.0  # Metadata query + curation selector
    mp4_size_mb: float = 18.0
    recipe_size_kb: float = 3.0
    client_open_media_kb: float = 640.0  # 8 screen-sized thumbnails + cached theme audio delta


@dataclass(frozen=True)
class ScaleCostComparison:
    """Order-of-magnitude compute, storage, and egress comparison."""

    eager_cpu_core_hours: float
    declarative_cpu_core_hours: float
    cpu_reduction_factor: float
    eager_avg_cores_in_window: float
    declarative_avg_cores_in_window: float
    eager_storage_tb: float
    declarative_storage_tb: float
    storage_reduction_factor: float
    eager_egress_tb: float
    declarative_egress_tb: float
    egress_reduction_factor: float


def estimate_scale_costs(params: ScaleCostInput) -> ScaleCostComparison:
    """Compare Eager Server MP4 Pre-Rendering vs. Declarative Recipe + Lazy Export."""
    if params.eligible_users <= 0 or params.rollout_window_hours <= 0:
        raise ValueError("eligible_users and rollout_window_hours must be > 0")
    if not (0.0 <= params.export_rate <= params.open_rate <= 1.0):
        raise ValueError("Expected 0 <= export_rate <= open_rate <= 1")

    users = float(params.eligible_users)
    opened_users = users * params.open_rate
    exported_users = users * params.export_rate

    # Compute: eager transcodes every eligible user's MP4 up front.
    # Declarative runs cheap metadata curation for everyone + MP4 export only for exporters.
    eager_cpu_hours = (users * params.mp4_transcode_cpu_seconds) / 3600.0
    recipe_cpu_hours = (users * (params.recipe_generation_cpu_ms / 1000.0)) / 3600.0
    lazy_export_cpu_hours = (exported_users * params.mp4_transcode_cpu_seconds) / 3600.0
    declarative_cpu_hours = recipe_cpu_hours + lazy_export_cpu_hours

    # Storage (decimal TB = 10^12 bytes):
    # Eager stores 1 MP4 per eligible user. Declarative stores 1 JSON recipe per user +
    # short-lived exported MP4s only for users who actually export/share.
    eager_storage_tb = (users * params.mp4_size_mb * 1e6) / 1e12
    declarative_storage_tb = (
        users * params.recipe_size_kb * 1e3 + exported_users * params.mp4_size_mb * 1e6
    ) / 1e12

    # Egress (decimal TB):
    # Eager serves an MP4 to every user who opens the card.
    # Declarative serves recipe JSON + screen-sized thumbnails on open, plus MP4 only on export.
    eager_egress_tb = (opened_users * params.mp4_size_mb * 1e6) / 1e12
    declarative_egress_tb = (
        opened_users * (params.recipe_size_kb + params.client_open_media_kb) * 1e3
        + exported_users * params.mp4_size_mb * 1e6
    ) / 1e12

    return ScaleCostComparison(
        eager_cpu_core_hours=eager_cpu_hours,
        declarative_cpu_core_hours=declarative_cpu_hours,
        cpu_reduction_factor=eager_cpu_hours / max(declarative_cpu_hours, 1e-9),
        eager_avg_cores_in_window=eager_cpu_hours / params.rollout_window_hours,
        declarative_avg_cores_in_window=declarative_cpu_hours / params.rollout_window_hours,
        eager_storage_tb=eager_storage_tb,
        declarative_storage_tb=declarative_storage_tb,
        storage_reduction_factor=eager_storage_tb / max(declarative_storage_tb, 1e-9),
        eager_egress_tb=eager_egress_tb,
        declarative_egress_tb=declarative_egress_tb,
        egress_reduction_factor=eager_egress_tb / max(declarative_egress_tb, 1e-9),
    )


# ---------------------------------------------------------------------------
# 6. CLI Smoke Run
# ---------------------------------------------------------------------------


def build_sample_library() -> list[PhotoAsset]:
    """Build a realistic 12-asset sample library exercising every pipeline stage."""
    return [
        PhotoAsset("p01", "v1", "2026-01-18T11:05:00Z", 4000, 3000, 0xAAAA_0001_0001_0001, "snow-cabin", ("alice", "bob"), (FaceBox(0.28, 0.20, 0.16, 0.22), FaceBox(0.52, 0.22, 0.16, 0.22)), 0.88, 0.90, is_favorite=True),
        PhotoAsset("p02", "v1", "2026-01-18T11:05:12Z", 4000, 3000, 0xAAAA_0001_0001_0003, "snow-cabin", ("alice", "bob"), (FaceBox(0.29, 0.21, 0.16, 0.22),), 0.72, 0.74),  # Burst dup of p01
        PhotoAsset("p03", "v1", "2026-03-04T09:12:00Z", 1170, 2532, 0xBBBB_0002_0002_0002, "errands", (), (), 0.95, 0.80, content_class="receipt"),  # Excluded receipt
        PhotoAsset("p04", "v1", "2026-04-12T17:40:00Z", 4000, 3000, 0xCCCC_0003_0003_0003, "spring-park", ("alice", "claire"), (FaceBox(0.62, 0.18, 0.18, 0.25),), 0.84, 0.86),
        PhotoAsset("p05", "v1", "2026-05-19T14:00:00Z", 4000, 3000, 0xDDDD_0004_0004_0004, "hospital-week", ("alice",), (FaceBox(0.40, 0.25, 0.20, 0.25),), 0.85, 0.82),  # Hidden date window
        PhotoAsset("p06", "v1", "2026-06-22T19:15:00Z", 4000, 2667, 0xEEEE_0005_0005_0005, "kyoto-trip", ("alice", "dan"), (FaceBox(0.36, 0.22, 0.16, 0.22),), 0.91, 0.93),
        PhotoAsset("p07", "v1", "2026-06-23T08:30:00Z", 4000, 2667, 0x1111_0006_0006_0006, "kyoto-trip", (), (), 0.86, 0.89),
        PhotoAsset("p08", "v1", "2026-06-24T16:10:00Z", 4000, 2667, 0x2222_0007_0007_0007, "kyoto-trip", ("alice",), (FaceBox(0.44, 0.24, 0.15, 0.22),), 0.80, 0.81),  # 3rd Kyoto photo hits max_per_event=2
        PhotoAsset("p09", "v1", "2026-08-09T18:45:00Z", 4000, 3000, 0x3333_0008_0008_0008, "beach-sunset", ("ex_partner", "alice"), (FaceBox(0.30, 0.22, 0.15, 0.22),), 0.94, 0.95),  # Hidden person
        PhotoAsset("p10", "v1", "2026-10-31T20:15:00Z", 3000, 4000, 0x4444_0009_0009_0009, "diwali-lights", ("alice", "bob", "claire"), (FaceBox(0.35, 0.16, 0.28, 0.24),), 0.89, 0.92, is_favorite=True),
        PhotoAsset("p11", "v1", "2026-11-26T15:00:00Z", 4000, 3000, 0x5555_000A_000A_000A, "autumn-hike", ("dan",), (FaceBox(0.45, 0.25, 0.14, 0.20),), 0.82, 0.85),
        PhotoAsset("p12", "v1", "1970-01-01T00:00:00Z", 4000, 3000, 0x6666_000B_000B_000B, "corrupt-import", (), (), 0.90, 0.90),  # Corrupt EXIF
    ]


def main() -> None:
    policy = UserSafetyPolicy(
        hidden_person_ids=frozenset({"ex_partner"}),
        hidden_date_ranges=(DateRange("2026-05-15", "2026-05-25"),),
    )
    config = CampaignConfig(target_count=6, min_eligibility_count=4, max_per_event=2)
    result = generate_holiday_recap("user_42", build_sample_library(), policy, config)

    print(f"Eligible: {result.eligible} | Selected: {[a.asset_id for a in result.selected_assets]}")
    if result.recipe:
        print(f"Recipe ID: {result.recipe.recipe_id} | Payload: {result.recipe.payload_bytes()} bytes")
    costs = estimate_scale_costs(ScaleCostInput())
    print(
        f"1B-user comparison -> Compute: {costs.cpu_reduction_factor:.1f}x less | "
        f"Storage: {costs.storage_reduction_factor:.1f}x less | "
        f"Egress: {costs.egress_reduction_factor:.1f}x less"
    )


if __name__ == "__main__":
    main()
