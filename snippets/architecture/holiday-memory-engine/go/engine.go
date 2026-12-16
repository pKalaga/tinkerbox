// Package memoryengine implements the reference curation, emotional-safety,
// declarative recipe compilation, playback validation, rollout staggering,
// and capacity-cost model for personalized holiday photo recaps.
//
// Zero external dependencies (Go standard library only).
package memoryengine

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strings"
	"time"
)

// FaceBox represents a normalized [0, 1] face bounding box in source-image space.
type FaceBox struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
	W float64 `json:"w"`
	H float64 `json:"h"`
}

func (f FaceBox) X2() float64   { return math.Min(1.0, f.X+f.W) }
func (f FaceBox) Y2() float64   { return math.Min(1.0, f.Y+f.H) }
func (f FaceBox) Area() float64 { return f.W * f.H }

// PhotoAsset holds pre-indexed metadata extracted continuously at ingestion time.
type PhotoAsset struct {
	AssetID        string
	VersionETag    string
	CapturedAt     string // ISO 8601 UTC timestamp, e.g. "2026-07-14T18:22:10Z"
	Width          int
	Height         int
	PHash          uint64
	EventID        string
	PeopleIDs      []string
	FaceBoxes      []FaceBox
	TechnicalScore float64 // 0..1 sharpness/exposure
	AestheticScore float64 // 0..1 composition/appeal
	ContentClass   string  // photo|screenshot|receipt|document|whiteboard|sensitive
	IsFavorite     bool
	IsDeleted      bool
}

// CompositeQuality returns the weighted visual quality clamped to [0, 1].
func (p PhotoAsset) CompositeQuality(favoriteBoost float64) float64 {
	base := 0.45*p.TechnicalScore + 0.55*p.AestheticScore
	if p.IsFavorite {
		base += favoriteBoost
	}
	return math.Max(0.0, math.Min(1.0, base))
}

// DateRange defines an inclusive YYYY-MM-DD window suppressed from resurfacing.
type DateRange struct {
	StartDate string
	EndDate   string
}

// ContainsDate reports whether dateStr (YYYY-MM-DD) falls within [StartDate, EndDate].
func (r DateRange) ContainsDate(dateStr string) bool {
	return r.StartDate <= dateStr && dateStr <= r.EndDate
}

// UserSafetyPolicy holds hard suppression rules evaluated before ranking.
type UserSafetyPolicy struct {
	HiddenPersonIDs  map[string]bool
	HiddenDateRanges []DateRange
	ExcludedClasses  map[string]bool
	OptOutRecaps     bool
}

// DefaultExcludedClasses returns utility and sensitive asset classes skipped by recaps.
func DefaultExcludedClasses() map[string]bool {
	return map[string]bool{
		"screenshot": true,
		"receipt":    true,
		"document":   true,
		"whiteboard": true,
		"sensitive":  true,
	}
}

func (p UserSafetyPolicy) excludedClassesOrDefault() map[string]bool {
	if p.ExcludedClasses != nil {
		return p.ExcludedClasses
	}
	return DefaultExcludedClasses()
}

// CampaignConfig configures eligibility, burst dedup, diversity ranking, and timing.
type CampaignConfig struct {
	CampaignID          string
	Locale              string
	ThemeID             string
	AudioTrackID        string
	TargetCount         int
	MinEligibilityCount int
	MinTechnicalScore   float64
	MinAestheticScore   float64
	MinValidYear        int
	BurstWindowSeconds  int
	BurstMaxHamming     int
	DiversityWeight     float64
	MaxPerEvent         int
	FavoriteBoost       float64
	SceneDurationMs     int
	TransitionMs        int
}

// DefaultCampaignConfig returns sensible defaults matching the Python reference.
func DefaultCampaignConfig() CampaignConfig {
	return CampaignConfig{
		CampaignID:          "holiday-recap-2026",
		Locale:              "en-US",
		ThemeID:             "warm-winter-2026",
		AudioTrackID:        "cdn://themes/holiday-acoustic-v2.aac",
		TargetCount:         8,
		MinEligibilityCount: 4,
		MinTechnicalScore:   0.45,
		MinAestheticScore:   0.40,
		MinValidYear:        1995,
		BurstWindowSeconds:  90,
		BurstMaxHamming:     8,
		DiversityWeight:     0.45,
		MaxPerEvent:         2,
		FavoriteBoost:       0.12,
		SceneDurationMs:     3200,
		TransitionMs:        450,
	}
}

// CurationDecision records why a candidate asset was selected, rejected, or skipped.
type CurationDecision struct {
	AssetID string
	Stage   string
	Status  string
	Reason  string
	Detail  string
}

// CropRect is a normalized [0, 1] crop window inside the source asset.
type CropRect struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
	W float64 `json:"w"`
	H float64 `json:"h"`
}

func round4(v float64) float64 { return math.Round(v*10000) / 10000 }
func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

// GridPlacement locates a collage slot on a 4-column grid.
type GridPlacement struct {
	Col     int `json:"col"`
	Row     int `json:"row"`
	ColSpan int `json:"colSpan"`
	RowSpan int `json:"rowSpan"`
}

// CollageSlot defines one tile in a declarative collage layout.
type CollageSlot struct {
	Slot        int           `json:"slot"`
	AssetID     string        `json:"assetId"`
	Grid        GridPlacement `json:"grid"`
	AspectRatio float64       `json:"aspectRatio"`
	Crop        CropRect      `json:"crop"`
}

// KenBurnsMotion defines start and end normalized crops for smooth client panning/zooming.
type KenBurnsMotion struct {
	Start CropRect `json:"start"`
	End   CropRect `json:"end"`
}

// SlideshowScene defines one timed scene in a declarative storyboard.
type SlideshowScene struct {
	Index      int            `json:"index"`
	AssetID    string         `json:"assetId"`
	StartMs    int            `json:"startMs"`
	DurationMs int            `json:"durationMs"`
	Transition string         `json:"transition"`
	KenBurns   KenBurnsMotion `json:"kenBurns"`
}

// SlideshowTrack bundles scene order and total duration.
type SlideshowTrack struct {
	TotalDurationMs int              `json:"totalDurationMs"`
	Scenes          []SlideshowScene `json:"scenes"`
}

// RecapRecipe is the compact (~2-4 KB) declarative payload delivered to clients.
type RecapRecipe struct {
	SchemaVersion  string            `json:"schemaVersion"`
	RecipeID       string            `json:"recipeId"`
	CampaignID     string            `json:"campaignId"`
	UserID         string            `json:"userId"`
	Locale         string            `json:"locale"`
	ThemeID        string            `json:"themeId"`
	AudioTrackID   string            `json:"audioTrackId"`
	GeneratedAtUTC string            `json:"generatedAtUtc"`
	FallbackMode   string            `json:"fallbackMode"`
	AssetManifest  map[string]string `json:"assetManifest"`
	Collage        []CollageSlot     `json:"collage"`
	Slideshow      SlideshowTrack    `json:"slideshow"`
}

// MarshalCompactJSON encodes the recipe without indentation.
func (r RecapRecipe) MarshalCompactJSON() ([]byte, error) {
	return json.Marshal(r)
}

// CurationResult captures the full output of generating a user's holiday recap.
type CurationResult struct {
	Eligible         bool
	IneligibleReason string
	SelectedAssets   []PhotoAsset
	Decisions        []CurationDecision
	Recipe           *RecapRecipe
}

// RecipeValidationResult summarizes playback-time asset & policy verification.
type RecipeValidationResult struct {
	Valid             bool
	NeedsRegeneration bool
	RemovedAssetIDs   []string
	StaleETagAssetIDs []string
	PrunedRecipe      *RecapRecipe
	Reason            string
}

type timedAsset struct {
	asset PhotoAsset
	ts    time.Time
}

// HammingDistance64 returns the bitwise Hamming distance between two 64-bit hashes.
func HammingDistance64(a, b uint64) int {
	return bits.OnesCount64(a ^ b)
}

func parseUTCTimestamp(ts string) (time.Time, bool) {
	if ts == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

// ComputeFaceSafeCrop computes a normalized crop matching targetAspect while keeping
// detected faces intact. zoomFactor >= 1.0 zooms inward for Ken Burns keyframes.
func ComputeFaceSafeCrop(imgW, imgH int, targetAspect float64, faces []FaceBox, zoomFactor float64) (CropRect, error) {
	if imgW <= 0 || imgH <= 0 {
		return CropRect{}, errors.New("image dimensions must be positive")
	}
	if targetAspect <= 0 || zoomFactor < 1.0 {
		return CropRect{}, errors.New("targetAspect must be > 0 and zoomFactor must be >= 1.0")
	}

	imageAspect := float64(imgW) / float64(imgH)
	var baseW, baseH float64
	if imageAspect >= targetAspect {
		baseH = 1.0
		baseW = targetAspect / imageAspect
	} else {
		baseW = 1.0
		baseH = imageAspect / targetAspect
	}

	cropW := baseW / zoomFactor
	cropH := baseH / zoomFactor

	cx, cy := 0.5, 0.45
	if len(faces) > 0 {
		minX, minY := faces[0].X, faces[0].Y
		maxX, maxY := faces[0].X2(), faces[0].Y2()
		primary := faces[0]
		for _, f := range faces[1:] {
			if f.X < minX {
				minX = f.X
			}
			if f.Y < minY {
				minY = f.Y
			}
			if f.X2() > maxX {
				maxX = f.X2()
			}
			if f.Y2() > maxY {
				maxY = f.Y2()
			}
			if f.Area() > primary.Area() {
				primary = f
			}
		}
		if (maxX-minX) <= cropW && (maxY-minY) <= cropH {
			cx = (minX + maxX) / 2.0
			cy = (minY + maxY) / 2.0
		} else {
			cx = (primary.X + primary.X2()) / 2.0
			cy = (primary.Y + primary.Y2()) / 2.0
		}
	}

	x := math.Max(0.0, math.Min(1.0-cropW, cx-cropW/2.0))
	y := math.Max(0.0, math.Min(1.0-cropH, cy-cropH/2.0))
	return CropRect{X: round4(x), Y: round4(y), W: round4(cropW), H: round4(cropH)}, nil
}

func evaluateSafetyAndQuality(assets []PhotoAsset, policy UserSafetyPolicy, cfg CampaignConfig) ([]timedAsset, []CurationDecision) {
	excluded := policy.excludedClassesOrDefault()
	survivors := make([]timedAsset, 0, len(assets))
	decisions := make([]CurationDecision, 0, len(assets))

	for _, asset := range assets {
		if asset.IsDeleted {
			decisions = append(decisions, CurationDecision{asset.AssetID, "safety_gate", "rejected", "deleted_asset", ""})
			continue
		}
		dt, ok := parseUTCTimestamp(asset.CapturedAt)
		if !ok || dt.Year() < cfg.MinValidYear {
			decisions = append(decisions, CurationDecision{asset.AssetID, "safety_gate", "rejected", "invalid_exif_timestamp", asset.CapturedAt})
			continue
		}
		cls := asset.ContentClass
		if cls == "" {
			cls = "photo"
		}
		if excluded[cls] {
			decisions = append(decisions, CurationDecision{asset.AssetID, "safety_gate", "rejected", "excluded_content_class", cls})
			continue
		}

		var hiddenHits []string
		for _, pid := range asset.PeopleIDs {
			if policy.HiddenPersonIDs[pid] {
				hiddenHits = append(hiddenHits, pid)
			}
		}
		if len(hiddenHits) > 0 {
			sort.Strings(hiddenHits)
			decisions = append(decisions, CurationDecision{asset.AssetID, "safety_gate", "rejected", "hidden_person", strings.Join(hiddenHits, ",")})
			continue
		}

		dayStr := dt.Format("2006-01-02")
		blocked := ""
		for _, dr := range policy.HiddenDateRanges {
			if dr.ContainsDate(dayStr) {
				blocked = dr.StartDate + ".." + dr.EndDate
				break
			}
		}
		if blocked != "" {
			decisions = append(decisions, CurationDecision{asset.AssetID, "safety_gate", "rejected", "hidden_date_range", blocked})
			continue
		}

		if asset.TechnicalScore < cfg.MinTechnicalScore || asset.AestheticScore < cfg.MinAestheticScore {
			decisions = append(decisions, CurationDecision{
				asset.AssetID, "safety_gate", "rejected", "low_visual_quality",
				fmt.Sprintf("tech=%.2f,aes=%.2f", asset.TechnicalScore, asset.AestheticScore),
			})
			continue
		}

		survivors = append(survivors, timedAsset{asset: asset, ts: dt})
	}
	return survivors, decisions
}

func deduplicateBursts(candidates []timedAsset, cfg CampaignConfig) ([]timedAsset, []CurationDecision) {
	ordered := append([]timedAsset(nil), candidates...)
	sort.Slice(ordered, func(i, j int) bool {
		if !ordered[i].ts.Equal(ordered[j].ts) {
			return ordered[i].ts.Before(ordered[j].ts)
		}
		return ordered[i].asset.AssetID < ordered[j].asset.AssetID
	})

	kept := make([]timedAsset, 0, len(ordered))
	var decisions []CurationDecision

	for _, cand := range ordered {
		matchedIdx := -1
		for idx := len(kept) - 1; idx >= 0; idx-- {
			delta := cand.ts.Sub(kept[idx].ts).Seconds()
			if delta > float64(cfg.BurstWindowSeconds) {
				break
			}
			if HammingDistance64(cand.asset.PHash, kept[idx].asset.PHash) <= cfg.BurstMaxHamming {
				matchedIdx = idx
				break
			}
		}

		if matchedIdx == -1 {
			kept = append(kept, cand)
			continue
		}

		incumbent := kept[matchedIdx]
		if cand.asset.CompositeQuality(cfg.FavoriteBoost) > incumbent.asset.CompositeQuality(cfg.FavoriteBoost) {
			kept[matchedIdx] = cand
			decisions = append(decisions, CurationDecision{
				incumbent.asset.AssetID, "burst_dedup", "rejected", "burst_duplicate",
				"replaced_by=" + cand.asset.AssetID,
			})
		} else {
			decisions = append(decisions, CurationDecision{
				cand.asset.AssetID, "burst_dedup", "rejected", "burst_duplicate",
				"kept=" + incumbent.asset.AssetID,
			})
		}
	}
	return kept, decisions
}

func selectDiverseCandidates(candidates []timedAsset, cfg CampaignConfig) ([]timedAsset, []CurationDecision) {
	remaining := append([]timedAsset(nil), candidates...)
	selected := make([]timedAsset, 0, cfg.TargetCount)
	decisions := make([]CurationDecision, 0, len(candidates))

	eventCounts := make(map[string]int)
	monthCounts := make(map[string]int)
	personCounts := make(map[string]int)

	wDiv := math.Max(0.0, math.Min(1.0, cfg.DiversityWeight))
	wQual := 1.0 - wDiv

	for len(remaining) > 0 && len(selected) < cfg.TargetCount {
		bestIdx := -1
		bestScore := -1.0

		for idx, item := range remaining {
			if eventCounts[item.asset.EventID] >= cfg.MaxPerEvent {
				continue
			}

			quality := item.asset.CompositeQuality(cfg.FavoriteBoost)
			monthKey := item.ts.Format("2006-01")
			eventNov := 1.0 / float64(1+eventCounts[item.asset.EventID])
			monthNov := 1.0 / float64(1+monthCounts[monthKey])

			personNov := 0.5
			if len(item.asset.PeopleIDs) > 0 {
				sum := 0.0
				for _, pid := range item.asset.PeopleIDs {
					sum += 1.0 / float64(1+personCounts[pid])
				}
				personNov = sum / float64(len(item.asset.PeopleIDs))
			}

			novelty := 0.45*eventNov + 0.35*monthNov + 0.20*personNov
			combined := wQual*quality + wDiv*novelty

			if combined > bestScore+1e-12 || (math.Abs(combined-bestScore) <= 1e-12 && bestIdx != -1 && item.asset.AssetID < remaining[bestIdx].asset.AssetID) {
				bestScore = combined
				bestIdx = idx
			}
		}

		if bestIdx == -1 {
			break
		}

		chosen := remaining[bestIdx]
		remaining = append(remaining[:bestIdx], remaining[bestIdx+1:]...)
		selected = append(selected, chosen)
		eventCounts[chosen.asset.EventID]++
		monthCounts[chosen.ts.Format("2006-01")]++
		for _, pid := range chosen.asset.PeopleIDs {
			personCounts[pid]++
		}
		decisions = append(decisions, CurationDecision{
			chosen.asset.AssetID, "diversity_rank", "selected", "selected_for_recap",
			fmt.Sprintf("rank_score=%.3f,event=%s", bestScore, chosen.asset.EventID),
		})
	}

	for _, item := range remaining {
		reason := "below_cutoff"
		if eventCounts[item.asset.EventID] >= cfg.MaxPerEvent {
			reason = "event_cap_reached"
		}
		decisions = append(decisions, CurationDecision{item.asset.AssetID, "diversity_rank", "skipped", reason, ""})
	}

	sort.Slice(selected, func(i, j int) bool {
		if !selected[i].ts.Equal(selected[j].ts) {
			return selected[i].ts.Before(selected[j].ts)
		}
		return selected[i].asset.AssetID < selected[j].asset.AssetID
	})
	return selected, decisions
}

var collageTemplates = []struct {
	col, row, colSpan, rowSpan int
	aspect                     float64
}{
	{0, 0, 2, 2, 1.0},
	{2, 0, 2, 1, 2.0},
	{2, 1, 1, 1, 1.0},
	{3, 1, 1, 1, 1.0},
	{0, 2, 1, 1, 1.0},
	{1, 2, 2, 1, 2.0},
	{3, 2, 1, 1, 1.0},
	{0, 3, 4, 1, 3.0},
}

// CompileRecipe builds a compact declarative collage + Ken Burns storyboard JSON recipe.
func CompileRecipe(userID string, selected []PhotoAsset, cfg CampaignConfig, generatedAtUTC string) RecapRecipe {
	manifest := make(map[string]string, len(selected))
	keys := make([]string, 0, len(selected))
	for _, a := range selected {
		manifest[a.AssetID] = a.VersionETag
		keys = append(keys, a.AssetID)
	}
	sort.Strings(keys)

	var sb strings.Builder
	sb.WriteString(userID)
	sb.WriteByte('|')
	sb.WriteString(cfg.CampaignID)
	for _, k := range keys {
		sb.WriteByte('|')
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(manifest[k])
	}
	sum := sha256.Sum256([]byte(sb.String()))
	recipeID := "rcp_" + hex.EncodeToString(sum[:6])

	collageOrder := append([]PhotoAsset(nil), selected...)
	sort.Slice(collageOrder, func(i, j int) bool {
		qi := collageOrder[i].CompositeQuality(cfg.FavoriteBoost)
		qj := collageOrder[j].CompositeQuality(cfg.FavoriteBoost)
		if math.Abs(qi-qj) > 1e-12 {
			return qi > qj
		}
		return collageOrder[i].AssetID < collageOrder[j].AssetID
	})

	maxSlots := len(collageOrder)
	if maxSlots > len(collageTemplates) {
		maxSlots = len(collageTemplates)
	}
	collage := make([]CollageSlot, 0, maxSlots)
	for idx := 0; idx < maxSlots; idx++ {
		tpl := collageTemplates[idx]
		a := collageOrder[idx]
		crop, _ := ComputeFaceSafeCrop(a.Width, a.Height, tpl.aspect, a.FaceBoxes, 1.0)
		collage = append(collage, CollageSlot{
			Slot:        idx,
			AssetID:     a.AssetID,
			Grid:        GridPlacement{Col: tpl.col, Row: tpl.row, ColSpan: tpl.colSpan, RowSpan: tpl.rowSpan},
			AspectRatio: round3(tpl.aspect),
			Crop:        crop,
		})
	}

	scenes := make([]SlideshowScene, 0, len(selected))
	cursorMs := 0
	totalMs := 0
	for idx, a := range selected {
		wide, _ := ComputeFaceSafeCrop(a.Width, a.Height, 16.0/9.0, a.FaceBoxes, 1.0)
		zoomed, _ := ComputeFaceSafeCrop(a.Width, a.Height, 16.0/9.0, a.FaceBoxes, 1.14)
		startCrop, endCrop := wide, zoomed
		if idx%2 == 1 {
			startCrop, endCrop = zoomed, wide
		}
		transition := "crossfade"
		if idx == 0 {
			transition = "fade_in"
		}
		scenes = append(scenes, SlideshowScene{
			Index:      idx,
			AssetID:    a.AssetID,
			StartMs:    cursorMs,
			DurationMs: cfg.SceneDurationMs,
			Transition: transition,
			KenBurns:   KenBurnsMotion{Start: startCrop, End: endCrop},
		})
		totalMs += cfg.SceneDurationMs
		cursorMs += cfg.SceneDurationMs - cfg.TransitionMs
	}

	return RecapRecipe{
		SchemaVersion:  "1.0",
		RecipeID:       recipeID,
		CampaignID:     cfg.CampaignID,
		UserID:         userID,
		Locale:         cfg.Locale,
		ThemeID:        cfg.ThemeID,
		AudioTrackID:   cfg.AudioTrackID,
		GeneratedAtUTC: generatedAtUTC,
		FallbackMode:   "static_collage",
		AssetManifest:  manifest,
		Collage:        collage,
		Slideshow:      SlideshowTrack{TotalDurationMs: totalMs, Scenes: scenes},
	}
}

// GenerateHolidayRecap runs the complete pre-holiday curation and recipe pipeline.
func GenerateHolidayRecap(userID string, assets []PhotoAsset, policy UserSafetyPolicy, cfg CampaignConfig, generatedAtUTC string) CurationResult {
	if policy.OptOutRecaps {
		return CurationResult{Eligible: false, IneligibleReason: "user_opted_out"}
	}
	safe, safetyDecisions := evaluateSafetyAndQuality(assets, policy, cfg)
	deduped, burstDecisions := deduplicateBursts(safe, cfg)
	selectedPairs, rankDecisions := selectDiverseCandidates(deduped, cfg)

	allDecisions := make([]CurationDecision, 0, len(safetyDecisions)+len(burstDecisions)+len(rankDecisions))
	allDecisions = append(allDecisions, safetyDecisions...)
	allDecisions = append(allDecisions, burstDecisions...)
	allDecisions = append(allDecisions, rankDecisions...)

	selected := make([]PhotoAsset, len(selectedPairs))
	for i, p := range selectedPairs {
		selected[i] = p.asset
	}

	if len(selected) < cfg.MinEligibilityCount {
		return CurationResult{
			Eligible:         false,
			IneligibleReason: "below_eligibility_floor",
			SelectedAssets:   selected,
			Decisions:        allDecisions,
		}
	}

	recipe := CompileRecipe(userID, selected, cfg, generatedAtUTC)
	return CurationResult{
		Eligible:       true,
		SelectedAssets: selected,
		Decisions:      allDecisions,
		Recipe:         &recipe,
	}
}

// ValidateRecipeAgainstLiveLibrary checks cached recipe assets against live deletions
// and updated user safety policies at card-open time.
func ValidateRecipeAgainstLiveLibrary(recipe RecapRecipe, liveAssets []PhotoAsset, livePolicy UserSafetyPolicy, cfg CampaignConfig) RecipeValidationResult {
	if livePolicy.OptOutRecaps {
		removed := make([]string, 0, len(recipe.AssetManifest))
		for id := range recipe.AssetManifest {
			removed = append(removed, id)
		}
		sort.Strings(removed)
		return RecipeValidationResult{
			Valid:             false,
			NeedsRegeneration: false,
			RemovedAssetIDs:   removed,
			Reason:            "user_opted_out",
		}
	}

	excluded := livePolicy.excludedClassesOrDefault()
	liveByID := make(map[string]PhotoAsset, len(liveAssets))
	for _, a := range liveAssets {
		liveByID[a.AssetID] = a
	}

	manifestIDs := make([]string, 0, len(recipe.AssetManifest))
	for id := range recipe.AssetManifest {
		manifestIDs = append(manifestIDs, id)
	}
	sort.Strings(manifestIDs)

	var removed, stale []string
	var survivors []timedAsset

	for _, id := range manifestIDs {
		expectedETag := recipe.AssetManifest[id]
		live, ok := liveByID[id]
		if !ok || live.IsDeleted {
			removed = append(removed, id)
			continue
		}
		dt, tsOK := parseUTCTimestamp(live.CapturedAt)
		cls := live.ContentClass
		if cls == "" {
			cls = "photo"
		}
		hiddenPerson := false
		for _, pid := range live.PeopleIDs {
			if livePolicy.HiddenPersonIDs[pid] {
				hiddenPerson = true
				break
			}
		}
		hiddenDate := false
		if tsOK {
			dayStr := dt.Format("2006-01-02")
			for _, dr := range livePolicy.HiddenDateRanges {
				if dr.ContainsDate(dayStr) {
					hiddenDate = true
					break
				}
			}
		}
		if !tsOK || excluded[cls] || hiddenPerson || hiddenDate {
			removed = append(removed, id)
			continue
		}
		if live.VersionETag != expectedETag {
			stale = append(stale, id)
		}
		survivors = append(survivors, timedAsset{asset: live, ts: dt})
	}

	if len(removed) == 0 && len(stale) == 0 {
		copyRecipe := recipe
		return RecipeValidationResult{Valid: true, PrunedRecipe: &copyRecipe, Reason: "ok"}
	}

	if len(survivors) < cfg.MinEligibilityCount {
		return RecipeValidationResult{
			Valid:             false,
			NeedsRegeneration: true,
			RemovedAssetIDs:   removed,
			StaleETagAssetIDs: stale,
			Reason:            "below_eligibility_after_prune",
		}
	}

	sort.Slice(survivors, func(i, j int) bool {
		if !survivors[i].ts.Equal(survivors[j].ts) {
			return survivors[i].ts.Before(survivors[j].ts)
		}
		return survivors[i].asset.AssetID < survivors[j].asset.AssetID
	})
	keptAssets := make([]PhotoAsset, len(survivors))
	for i, s := range survivors {
		keptAssets[i] = s.asset
	}
	pruned := CompileRecipe(recipe.UserID, keptAssets, cfg, recipe.GeneratedAtUTC)
	return RecipeValidationResult{
		Valid:             true,
		NeedsRegeneration: false,
		RemovedAssetIDs:   removed,
		StaleETagAssetIDs: stale,
		PrunedRecipe:      &pruned,
		Reason:            "pruned_or_refreshed",
	}
}

// RolloutSlot assigns a user to a multi-day timezone-aligned notification cohort.
type RolloutSlot struct {
	UserID          string
	UTCOffsetHours  int
	WaveDay         int
	UTCDeliveryHour float64
}

// AssignRolloutSlot deterministically hashes userID into a rollout day and aligns to local morning.
func AssignRolloutSlot(userID string, utcOffsetHours, rolloutDays, localDeliveryHour int) (RolloutSlot, error) {
	if rolloutDays < 1 {
		return RolloutSlot{}, errors.New("rolloutDays must be >= 1")
	}
	if utcOffsetHours < -12 || utcOffsetHours > 14 {
		return RolloutSlot{}, errors.New("utcOffsetHours must be in [-12, 14]")
	}
	sum := sha256.Sum256([]byte(userID))
	waveDay := int(binary.BigEndian.Uint32(sum[:4]) % uint32(rolloutDays))
	utcHour := float64(waveDay*24) + float64(localDeliveryHour-utcOffsetHours)
	return RolloutSlot{
		UserID:          userID,
		UTCOffsetHours:  utcOffsetHours,
		WaveDay:         waveDay,
		UTCDeliveryHour: utcHour,
	}, nil
}

// ScaleCostInput parameterizes the eager MP4 vs. declarative recipe capacity model.
type ScaleCostInput struct {
	EligibleUsers          int64
	OpenRate               float64
	ExportRate             float64
	RolloutWindowHours     float64
	MP4TranscodeCPUSeconds float64
	RecipeGenerationCPUMs  float64
	MP4SizeMB              float64
	RecipeSizeKB           float64
	ClientOpenMediaKB      float64
}

// DefaultScaleCostInput returns a 1B-user holiday recap baseline.
func DefaultScaleCostInput() ScaleCostInput {
	return ScaleCostInput{
		EligibleUsers:          1_000_000_000,
		OpenRate:               0.35,
		ExportRate:             0.06,
		RolloutWindowHours:     96.0,
		MP4TranscodeCPUSeconds: 18.0,
		RecipeGenerationCPUMs:  12.0,
		MP4SizeMB:              18.0,
		RecipeSizeKB:           3.0,
		ClientOpenMediaKB:      640.0,
	}
}

// ScaleCostComparison reports compute, storage, and egress savings.
type ScaleCostComparison struct {
	EagerCPUCoreHours        float64
	DeclarativeCPUCoreHours  float64
	CPUReductionFactor       float64
	EagerAvgCoresInWindow    float64
	DeclarativeAvgCoresInWin float64
	EagerStorageTB           float64
	DeclarativeStorageTB     float64
	StorageReductionFactor   float64
	EagerEgressTB            float64
	DeclarativeEgressTB      float64
	EgressReductionFactor    float64
}

// EstimateScaleCosts compares Eager Server MP4 Rendering vs. Declarative Recipe + Lazy Export.
func EstimateScaleCosts(in ScaleCostInput) (ScaleCostComparison, error) {
	if in.EligibleUsers <= 0 || in.RolloutWindowHours <= 0 {
		return ScaleCostComparison{}, errors.New("eligibleUsers and rolloutWindowHours must be > 0")
	}
	if in.ExportRate < 0 || in.ExportRate > in.OpenRate || in.OpenRate > 1 {
		return ScaleCostComparison{}, errors.New("expected 0 <= exportRate <= openRate <= 1")
	}

	users := float64(in.EligibleUsers)
	opened := users * in.OpenRate
	exported := users * in.ExportRate

	eagerCPU := (users * in.MP4TranscodeCPUSeconds) / 3600.0
	declCPU := (users*(in.RecipeGenerationCPUMs/1000.0) + exported*in.MP4TranscodeCPUSeconds) / 3600.0

	eagerStorageTB := (users * in.MP4SizeMB * 1e6) / 1e12
	declStorageTB := (users*in.RecipeSizeKB*1e3 + exported*in.MP4SizeMB*1e6) / 1e12

	eagerEgressTB := (opened * in.MP4SizeMB * 1e6) / 1e12
	declEgressTB := (opened*(in.RecipeSizeKB+in.ClientOpenMediaKB)*1e3 + exported*in.MP4SizeMB*1e6) / 1e12

	return ScaleCostComparison{
		EagerCPUCoreHours:        eagerCPU,
		DeclarativeCPUCoreHours:  declCPU,
		CPUReductionFactor:       eagerCPU / math.Max(declCPU, 1e-9),
		EagerAvgCoresInWindow:    eagerCPU / in.RolloutWindowHours,
		DeclarativeAvgCoresInWin: declCPU / in.RolloutWindowHours,
		EagerStorageTB:           eagerStorageTB,
		DeclarativeStorageTB:     declStorageTB,
		StorageReductionFactor:   eagerStorageTB / math.Max(declStorageTB, 1e-9),
		EagerEgressTB:            eagerEgressTB,
		DeclarativeEgressTB:      declEgressTB,
		EgressReductionFactor:    eagerEgressTB / math.Max(declEgressTB, 1e-9),
	}, nil
}

// BuildSampleLibrary returns the same 12-asset fixture as the Python reference.
func BuildSampleLibrary() []PhotoAsset {
	return []PhotoAsset{
		{AssetID: "p01", VersionETag: "v1", CapturedAt: "2026-01-18T11:05:00Z", Width: 4000, Height: 3000, PHash: 0xAAAA000100010001, EventID: "snow-cabin", PeopleIDs: []string{"alice", "bob"}, FaceBoxes: []FaceBox{{0.28, 0.20, 0.16, 0.22}, {0.52, 0.22, 0.16, 0.22}}, TechnicalScore: 0.88, AestheticScore: 0.90, ContentClass: "photo", IsFavorite: true},
		{AssetID: "p02", VersionETag: "v1", CapturedAt: "2026-01-18T11:05:12Z", Width: 4000, Height: 3000, PHash: 0xAAAA000100010003, EventID: "snow-cabin", PeopleIDs: []string{"alice", "bob"}, FaceBoxes: []FaceBox{{0.29, 0.21, 0.16, 0.22}}, TechnicalScore: 0.72, AestheticScore: 0.74, ContentClass: "photo"},
		{AssetID: "p03", VersionETag: "v1", CapturedAt: "2026-03-04T09:12:00Z", Width: 1170, Height: 2532, PHash: 0xBBBB000200020002, EventID: "errands", TechnicalScore: 0.95, AestheticScore: 0.80, ContentClass: "receipt"},
		{AssetID: "p04", VersionETag: "v1", CapturedAt: "2026-04-12T17:40:00Z", Width: 4000, Height: 3000, PHash: 0xCCCC000300030003, EventID: "spring-park", PeopleIDs: []string{"alice", "claire"}, FaceBoxes: []FaceBox{{0.62, 0.18, 0.18, 0.25}}, TechnicalScore: 0.84, AestheticScore: 0.86, ContentClass: "photo"},
		{AssetID: "p05", VersionETag: "v1", CapturedAt: "2026-05-19T14:00:00Z", Width: 4000, Height: 3000, PHash: 0xDDDD000400040004, EventID: "hospital-week", PeopleIDs: []string{"alice"}, FaceBoxes: []FaceBox{{0.40, 0.25, 0.20, 0.25}}, TechnicalScore: 0.85, AestheticScore: 0.82, ContentClass: "photo"},
		{AssetID: "p06", VersionETag: "v1", CapturedAt: "2026-06-22T19:15:00Z", Width: 4000, Height: 2667, PHash: 0xEEEE000500050005, EventID: "kyoto-trip", PeopleIDs: []string{"alice", "dan"}, FaceBoxes: []FaceBox{{0.36, 0.22, 0.16, 0.22}}, TechnicalScore: 0.91, AestheticScore: 0.93, ContentClass: "photo"},
		{AssetID: "p07", VersionETag: "v1", CapturedAt: "2026-06-23T08:30:00Z", Width: 4000, Height: 2667, PHash: 0x1111000600060006, EventID: "kyoto-trip", TechnicalScore: 0.86, AestheticScore: 0.89, ContentClass: "photo"},
		{AssetID: "p08", VersionETag: "v1", CapturedAt: "2026-06-24T16:10:00Z", Width: 4000, Height: 2667, PHash: 0x2222000700070007, EventID: "kyoto-trip", PeopleIDs: []string{"alice"}, FaceBoxes: []FaceBox{{0.44, 0.24, 0.15, 0.22}}, TechnicalScore: 0.80, AestheticScore: 0.81, ContentClass: "photo"},
		{AssetID: "p09", VersionETag: "v1", CapturedAt: "2026-08-09T18:45:00Z", Width: 4000, Height: 3000, PHash: 0x3333000800080008, EventID: "beach-sunset", PeopleIDs: []string{"ex_partner", "alice"}, FaceBoxes: []FaceBox{{0.30, 0.22, 0.15, 0.22}}, TechnicalScore: 0.94, AestheticScore: 0.95, ContentClass: "photo"},
		{AssetID: "p10", VersionETag: "v1", CapturedAt: "2026-10-31T20:15:00Z", Width: 3000, Height: 4000, PHash: 0x4444000900090009, EventID: "diwali-lights", PeopleIDs: []string{"alice", "bob", "claire"}, FaceBoxes: []FaceBox{{0.35, 0.16, 0.28, 0.24}}, TechnicalScore: 0.89, AestheticScore: 0.92, ContentClass: "photo", IsFavorite: true},
		{AssetID: "p11", VersionETag: "v1", CapturedAt: "2026-11-26T15:00:00Z", Width: 4000, Height: 3000, PHash: 0x5555000A000A000A, EventID: "autumn-hike", PeopleIDs: []string{"dan"}, FaceBoxes: []FaceBox{{0.45, 0.25, 0.14, 0.20}}, TechnicalScore: 0.82, AestheticScore: 0.85, ContentClass: "photo"},
		{AssetID: "p12", VersionETag: "v1", CapturedAt: "1970-01-01T00:00:00Z", Width: 4000, Height: 3000, PHash: 0x6666000B000B000B, EventID: "corrupt-import", TechnicalScore: 0.90, AestheticScore: 0.90, ContentClass: "photo"},
	}
}
