package memoryengine

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestSafetyGateZeroLeakage(t *testing.T) {
	policy := UserSafetyPolicy{
		HiddenPersonIDs:  map[string]bool{"ex_partner": true},
		HiddenDateRanges: []DateRange{{StartDate: "2026-05-15", EndDate: "2026-05-25"}},
	}
	cfg := DefaultCampaignConfig()
	cfg.TargetCount = 6

	res := GenerateHolidayRecap("user_42", BuildSampleLibrary(), policy, cfg, "2026-12-20T06:00:00Z")
	if !res.Eligible || res.Recipe == nil {
		t.Fatalf("expected eligible recap, got eligible=%v reason=%q", res.Eligible, res.IneligibleReason)
	}

	selected := map[string]bool{}
	for _, a := range res.SelectedAssets {
		selected[a.AssetID] = true
	}
	for _, forbidden := range []string{"p03", "p05", "p09", "p12"} {
		if selected[forbidden] {
			t.Fatalf("forbidden asset %s leaked into selected recap", forbidden)
		}
	}

	raw, err := res.Recipe.MarshalCompactJSON()
	if err != nil {
		t.Fatalf("MarshalCompactJSON failed: %v", err)
	}
	if len(raw) >= 5000 {
		t.Fatalf("expected compact recipe under 5000 bytes, got %d", len(raw))
	}
}

func TestUserOptOutShortCircuits(t *testing.T) {
	res := GenerateHolidayRecap("user_opt_out", BuildSampleLibrary(), UserSafetyPolicy{OptOutRecaps: true}, DefaultCampaignConfig(), "2026-12-20T06:00:00Z")
	if res.Eligible || res.IneligibleReason != "user_opted_out" || res.Recipe != nil {
		t.Fatalf("expected immediate opt-out, got %+v", res)
	}
}

func TestBurstDedupAndDiversityCap(t *testing.T) {
	var lib []PhotoAsset
	for i := 0; i < 5; i++ {
		lib = append(lib, PhotoAsset{
			AssetID:        fmt.Sprintf("dinner_%d", i),
			VersionETag:    "v1",
			CapturedAt:     fmt.Sprintf("2026-11-20T19:%02d:00Z", i*3),
			Width:          4000,
			Height:         3000,
			PHash:          uint64(i+1) * 0x1111111111111111,
			EventID:        "big-dinner",
			PeopleIDs:      []string{"alice"},
			TechnicalScore: 0.93,
			AestheticScore: 0.93,
			ContentClass:   "photo",
		})
	}
	lib = append(lib,
		PhotoAsset{AssetID: "beach_1", VersionETag: "v1", CapturedAt: "2026-06-10T10:00:00Z", Width: 4000, Height: 3000, PHash: 0xABCD000112345678, EventID: "beach", PeopleIDs: []string{"bob"}, TechnicalScore: 0.80, AestheticScore: 0.82, ContentClass: "photo"},
		PhotoAsset{AssetID: "hike_1", VersionETag: "v1", CapturedAt: "2026-08-14T15:00:00Z", Width: 4000, Height: 3000, PHash: 0xDCBA000287654321, EventID: "hike", PeopleIDs: []string{"claire"}, TechnicalScore: 0.79, AestheticScore: 0.81, ContentClass: "photo"},
		PhotoAsset{AssetID: "concert_1", VersionETag: "v1", CapturedAt: "2026-02-05T21:00:00Z", Width: 4000, Height: 3000, PHash: 0x9999AAAABBBBCCCC, EventID: "concert", PeopleIDs: []string{"dan"}, TechnicalScore: 0.78, AestheticScore: 0.80, ContentClass: "photo"},
	)

	cfg := DefaultCampaignConfig()
	cfg.TargetCount = 5
	cfg.MaxPerEvent = 2
	cfg.DiversityWeight = 0.50

	res := GenerateHolidayRecap("user_div", lib, UserSafetyPolicy{}, cfg, "2026-12-20T06:00:00Z")
	if !res.Eligible {
		t.Fatalf("expected eligible result")
	}
	dinnerCount := 0
	events := map[string]bool{}
	for _, a := range res.SelectedAssets {
		events[a.EventID] = true
		if a.EventID == "big-dinner" {
			dinnerCount++
		}
	}
	if dinnerCount > 2 {
		t.Fatalf("max_per_event=2 violated: got %d dinner photos", dinnerCount)
	}
	if len(events) != 4 {
		t.Fatalf("expected 4 distinct events, got %d", len(events))
	}
}

func TestFaceSafeCropEnclosesOffCenterFace(t *testing.T) {
	face := FaceBox{X: 0.76, Y: 0.18, W: 0.14, H: 0.22}
	crop, err := ComputeFaceSafeCrop(4000, 3000, 1.0, []FaceBox{face}, 1.0)
	if err != nil {
		t.Fatalf("ComputeFaceSafeCrop failed: %v", err)
	}
	pixelAspect := (crop.W * 4000.0) / (crop.H * 3000.0)
	if math.Abs(pixelAspect-1.0) > 0.002 {
		t.Fatalf("expected pixel aspect ~1.0, got %.4f", pixelAspect)
	}
	if crop.X > face.X || crop.X+crop.W < face.X2() || crop.Y > face.Y || crop.Y+crop.H < face.Y2() {
		t.Fatalf("face %+v clipped by crop %+v", face, crop)
	}
}

func TestPlaybackValidationPrunesOrInvalidates(t *testing.T) {
	lib := BuildSampleLibrary()
	policy := UserSafetyPolicy{
		HiddenPersonIDs:  map[string]bool{"ex_partner": true},
		HiddenDateRanges: []DateRange{{StartDate: "2026-05-15", EndDate: "2026-05-25"}},
	}
	cfg := DefaultCampaignConfig()
	cfg.TargetCount = 6

	res := GenerateHolidayRecap("user_42", lib, policy, cfg, "2026-12-20T06:00:00Z")
	if res.Recipe == nil {
		t.Fatalf("expected non-nil recipe")
	}

	// Delete p04 -> 5 assets remain (>= 4) -> clean prune without regeneration.
	mutated := append([]PhotoAsset(nil), lib...)
	for i := range mutated {
		if mutated[i].AssetID == "p04" {
			mutated[i].IsDeleted = true
		}
	}
	pruned := ValidateRecipeAgainstLiveLibrary(*res.Recipe, mutated, policy, cfg)
	if !pruned.Valid || pruned.NeedsRegeneration || pruned.PrunedRecipe == nil {
		t.Fatalf("expected clean prune, got %+v", pruned)
	}
	if _, stillThere := pruned.PrunedRecipe.AssetManifest["p04"]; stillThere {
		t.Fatalf("deleted asset p04 remained in pruned manifest")
	}

	// Also hide "dan" -> drops p06 and p11 -> only 3 left (< 4) -> needs regeneration.
	stricter := UserSafetyPolicy{
		HiddenPersonIDs:  map[string]bool{"ex_partner": true, "dan": true},
		HiddenDateRanges: policy.HiddenDateRanges,
	}
	invalidated := ValidateRecipeAgainstLiveLibrary(*res.Recipe, mutated, stricter, cfg)
	if invalidated.Valid || !invalidated.NeedsRegeneration || invalidated.PrunedRecipe != nil {
		t.Fatalf("expected regeneration trigger below eligibility floor, got %+v", invalidated)
	}
}

func TestRolloutSlotAndScaleCostModel(t *testing.T) {
	tokyo, err := AssignRolloutSlot("user_42", 9, 4, 8)
	if err != nil {
		t.Fatalf("AssignRolloutSlot failed: %v", err)
	}
	la, err := AssignRolloutSlot("user_42", -8, 4, 8)
	if err != nil {
		t.Fatalf("AssignRolloutSlot failed: %v", err)
	}
	if math.Abs((la.UTCDeliveryHour-tokyo.UTCDeliveryHour)-17.0) > 1e-9 {
		t.Fatalf("expected 17h timezone offset between UTC+9 and UTC-8, got %.2f", la.UTCDeliveryHour-tokyo.UTCDeliveryHour)
	}

	costs, err := EstimateScaleCosts(DefaultScaleCostInput())
	if err != nil {
		t.Fatalf("EstimateScaleCosts failed: %v", err)
	}
	if costs.CPUReductionFactor <= 10.0 || costs.StorageReductionFactor <= 10.0 || costs.EgressReductionFactor <= 4.0 {
		t.Fatalf("unexpected low reduction factors: %+v", costs)
	}
}

func TestConcurrentFanOutRaceSafety(t *testing.T) {
	lib := BuildSampleLibrary()
	cfg := DefaultCampaignConfig()
	cfg.TargetCount = 6

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			policy := UserSafetyPolicy{
				HiddenPersonIDs: map[string]bool{"ex_partner": true},
			}
			res := GenerateHolidayRecap(fmt.Sprintf("user_%d", n), lib, policy, cfg, "2026-12-20T06:00:00Z")
			if !res.Eligible || res.Recipe == nil {
				t.Errorf("worker %d: expected eligible recap", n)
			}
		}(i)
	}
	wg.Wait()
}
