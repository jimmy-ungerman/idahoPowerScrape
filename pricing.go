package main

import (
	"math"
	"time"
)

// Idaho Power residential tiered prices (Schedule 1), from
// https://idahopower.com/accounts-service/understand-your-bill/pricing/idaho-pricing/for-your-home/
// Prices are in cents per kWh and apply to the month-to-date total. Update
// these when the annual rate change takes effect.
var (
	tierLimitsKWh = [2]float64{800, 2000} // tier 1 ends at 800 kWh, tier 2 at 2,000 kWh
	summerCents   = [3]float64{12.1195, 13.2995, 14.6185}
	nonSummerCent = [3]float64{9.9332, 10.4305, 11.0052}

	// Annual cost adjustments, charged on every kWh in every tier.
	adjustmentCents = 0.5392 + 0.0330 // power cost + fixed cost

	// monthlyServiceCharge is billed once per billing month, in dollars.
	monthlyServiceCharge = 15.00
)

// isSummer reports whether m is in the June-September summer season.
func isSummer(m time.Month) bool { return m >= time.June && m <= time.September }

// energyCost returns the dollars for kwh used in a month after before kWh had
// already been used that month. Usage that crosses a tier boundary is split.
// It covers the tiered energy charge and the per-kWh adjustments, not the
// service charge, taxes or other riders.
func energyCost(m time.Month, before, kwh float64) float64 {
	if kwh <= 0 {
		return 0
	}
	if before < 0 {
		before = 0
	}
	cents := nonSummerCent
	if isSummer(m) {
		cents = summerCents
	}
	bounds := [3]float64{tierLimitsKWh[0], tierLimitsKWh[1], math.Inf(1)}
	var total float64
	lo, hi := before, before+kwh
	floor := 0.0
	for i, top := range bounds {
		a, b := math.Max(lo, floor), math.Min(hi, top)
		if b > a {
			total += (b - a) * (cents[i] + adjustmentCents)
		}
		floor = top
	}
	return total / 100
}
