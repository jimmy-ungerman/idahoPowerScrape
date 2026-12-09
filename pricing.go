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

	// Per-kWh charges on every kWh in every tier, in cents: the power cost
	// adjustment (0.5392) and fixed cost adjustment (0.0330) from the pricing
	// page, the Idaho kWh tax (0.0922) and the BPA credit (-0.0308). The last
	// two are not on the page; they were fitted from the Nov 3 and Dec 3 2026 bills
	// and reproduce every line to the cent.
	adjustmentCents = 0.5392 + 0.0330 + 0.0922 - 0.0308

	// energyEfficiencyRate is the Energy Efficiency Services rider, a share of
	// the service charge plus the tiered energy charge (not of the adjustments).
	// Also fitted from the two bills.
	energyEfficiencyRate = 0.0235

	// monthlyServiceCharge is billed once per billing month, in dollars,
	// before the energy efficiency rider.
	monthlyServiceCharge = 15.00
)

// isSummer reports whether m is in the June-September summer season.
func isSummer(m time.Month) bool { return m >= time.June && m <= time.September }

// energyCost returns the dollars for kwh used in a month after before kWh had
// already been used that month. Usage that crosses a tier boundary is split.
// It covers the tiered energy charge with its energy efficiency rider and the
// per-kWh adjustments, tax and credit, but not the service charge.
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
	var tiered float64
	lo, hi := before, before+kwh
	floor := 0.0
	for i, top := range bounds {
		a, b := math.Max(lo, floor), math.Min(hi, top)
		if b > a {
			tiered += (b - a) * cents[i]
		}
		floor = top
	}
	return (tiered*(1+energyEfficiencyRate) + kwh*adjustmentCents) / 100
}

// serviceCharge is the monthly service charge with its energy efficiency rider.
func serviceCharge() float64 { return monthlyServiceCharge * (1 + energyEfficiencyRate) }
