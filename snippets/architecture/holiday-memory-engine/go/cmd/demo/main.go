package main

import (
	"fmt"
	"log"

	memoryengine "github.com/pKalaga/tinkerbox/snippets/architecture/holiday-memory-engine/go"
)

func main() {
	policy := memoryengine.UserSafetyPolicy{
		HiddenPersonIDs:  map[string]bool{"ex_partner": true},
		HiddenDateRanges: []memoryengine.DateRange{{StartDate: "2026-05-15", EndDate: "2026-05-25"}},
	}
	cfg := memoryengine.DefaultCampaignConfig()
	cfg.TargetCount = 6

	res := memoryengine.GenerateHolidayRecap("user_42", memoryengine.BuildSampleLibrary(), policy, cfg, "2026-12-20T06:00:00Z")
	ids := make([]string, len(res.SelectedAssets))
	for i, a := range res.SelectedAssets {
		ids[i] = a.AssetID
	}
	fmt.Printf("Eligible: %v | Selected: %v\n", res.Eligible, ids)
	if res.Recipe != nil {
		raw, err := res.Recipe.MarshalCompactJSON()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Recipe ID: %s | Payload: %d bytes\n", res.Recipe.RecipeID, len(raw))
	}

	costs, err := memoryengine.EstimateScaleCosts(memoryengine.DefaultScaleCostInput())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf(
		"1B-user comparison -> Compute: %.1fx less | Storage: %.1fx less | Egress: %.1fx less\n",
		costs.CPUReductionFactor, costs.StorageReductionFactor, costs.EgressReductionFactor,
	)
}
