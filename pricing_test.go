package main

import (
	"context"
	"math"
	"net/http/httptest"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

func TestEnergyCostMatchesPublishedExamples(t *testing.T) {
	adj := func(kwh float64) float64 { return kwh * adjustmentCents / 100 }
	ee := 1 + energyEfficiencyRate
	// Idaho Power's March example: 1,050 kWh = 800 @ 9.9332c + 250 @ 10.4305c.
	want := (800*9.9332/100+250*10.4305/100)*ee + adj(1050)
	if got := energyCost(time.March, 0, 1050); !near(got, want) {
		t.Errorf("1050 kWh = %v, want %v", got, want)
	}
	// 2,225 kWh spans all three tiers.
	want = (800*9.9332/100+1200*10.4305/100+225*11.0052/100)*ee + adj(2225)
	if got := energyCost(time.March, 0, 2225); !near(got, want) {
		t.Errorf("2225 kWh = %v, want %v", got, want)
	}
}

func TestEnergyCostIsAdditiveAcrossHours(t *testing.T) {
	// Pricing in pieces must equal pricing the whole month at once.
	var mtd, sum float64
	for _, k := range []float64{300, 450, 100, 900, 600} {
		sum += energyCost(time.July, mtd, k)
		mtd += k
	}
	if want := energyCost(time.July, 0, mtd); !near(sum, want) {
		t.Errorf("piecewise %v != whole %v", sum, want)
	}
}

func TestEnergyCostSeasonsAndEdges(t *testing.T) {
	if got, want := energyCost(time.June, 0, 100), (100*12.1195*(1+energyEfficiencyRate)+100*adjustmentCents)/100; !near(got, want) {
		t.Errorf("June = %v, want %v", got, want)
	}
	if got, want := energyCost(time.October, 0, 100), (100*9.9332*(1+energyEfficiencyRate)+100*adjustmentCents)/100; !near(got, want) {
		t.Errorf("October = %v, want %v", got, want)
	}
	if energyCost(time.May, 0, 0) != 0 || energyCost(time.May, 10, -5) != 0 {
		t.Error("zero or negative use must cost nothing")
	}
}

// TestMatchesRealBills prices two whole non-summer billing periods and expects
// the bill totals (Nov 3 bill: 1,368 kWh = $166.00; Dec 3 bill: 1,526 kWh = $183.87).
func TestMatchesRealBills(t *testing.T) {
	for _, b := range []struct{ kwh, total float64 }{{1368, 166.00}, {1526, 183.87}} {
		got := serviceCharge() + energyCost(time.November, 0, b.kwh)
		if math.Abs(got-b.total) > 0.02 {
			t.Errorf("%v kWh = $%.2f, bill says $%.2f", b.kwh, got, b.total)
		}
	}
}

func TestImportCostTiersAndServiceCharge(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	// Dec 1 00:00 in Boise (MST) is 07:00 UTC.
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	u := &Usage{Readings: hours(t0, 500, 500, 500), Timezone: "America/Boise"}
	if _, err := h.Import(ctx, u); err != nil {
		t.Fatal(err)
	}
	cost := fake.stats["idaho_power:grid_cost"]
	if len(cost) != 3 {
		t.Fatalf("cost rows = %v", cost)
	}
	h1 := serviceCharge() + energyCost(time.December, 0, 500)
	h2 := energyCost(time.December, 500, 500) // crosses the 800 kWh boundary
	h3 := energyCost(time.December, 1000, 500)
	if got := cost[t0.UnixMilli()]; !near(got, h1) {
		t.Errorf("hour 1 = %v, want %v", got, h1)
	}
	if got := cost[t0.Add(2*time.Hour).UnixMilli()]; !near(got, h1+h2+h3) {
		t.Errorf("total = %v, want %v", got, h1+h2+h3)
	}
	md := fake.metadata[len(fake.metadata)-1]
	if md["unit_of_measurement"] != "USD" || md["statistic_id"] != "idaho_power:grid_cost" || md["has_sum"] != true {
		t.Errorf("cost metadata = %v", md)
	}

	// A later window continues the tier position and the running total.
	u.Readings = hours(t0, 500, 500, 500, 1200)
	if _, err := h.Import(ctx, u); err != nil {
		t.Fatal(err)
	}
	h4 := energyCost(time.December, 1500, 1200) // crosses 2,000 kWh
	if got := fake.stats["idaho_power:grid_cost"][t0.Add(3*time.Hour).UnixMilli()]; !near(got, h1+h2+h3+h4) {
		t.Errorf("after increment = %v, want %v", got, h1+h2+h3+h4)
	}
}

func TestImportCostNoServiceChargeForPartMonth(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	t0 := time.Date(2026, 12, 5, 7, 0, 0, 0, time.UTC) // Dec 5, mid-month
	if _, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 10), Timezone: "America/Boise"}); err != nil {
		t.Fatal(err)
	}
	if got, want := fake.stats["idaho_power:grid_cost"][t0.UnixMilli()], energyCost(time.December, 0, 10); !near(got, want) {
		t.Errorf("cost = %v, want %v", got, want)
	}
}

func TestWithCostValidation(t *testing.T) {
	h := &haImporter{statisticID: "idaho_power:grid_consumption", source: "idaho_power"}
	for _, id := range []string{"bad id", "other:grid_cost", "idaho_power:grid_consumption"} {
		if h.withCost(id) == nil {
			t.Errorf("withCost(%q) accepted", id)
		}
	}
	if err := h.withCost(""); err != nil || h.costID != "" {
		t.Errorf("empty must disable: %v %q", err, h.costID)
	}
}

func TestMonthToDate(t *testing.T) {
	_, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	// Hours straddling Dec 1 00:00 in Boise (07:00 UTC): the last two November
	// hours must not count towards December.
	t0 := time.Date(2026, 12, 1, 5, 0, 0, 0, time.UTC)
	u := &Usage{Readings: hours(t0, 10, 10, 3, 4), Timezone: "America/Boise"}
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	kwh, month, err := h.MonthToDate(context.Background(), u, now)
	if err != nil {
		t.Fatal(err)
	}
	if month != "2026-12" || !near(kwh, 7) {
		t.Errorf("month-to-date = %v kWh for %s, want 7 for 2026-12", kwh, month)
	}
	// A month with no data yet is zero, so a consumer starts in tier 1.
	kwh, month, err = h.MonthToDate(context.Background(), u, time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC))
	if err != nil || month != "2027-01" || kwh != 0 {
		t.Errorf("empty month = %v %s %v", kwh, month, err)
	}
}

func newDeviceImporter(t *testing.T, srv *httptest.Server, spec string) *haImporter {
	t.Helper()
	h := newCostImporter(t, srv)
	devs, err := parseDeviceCosts(spec, h.source)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.withDevices(devs); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestDeviceCostFollowsTheHousesTier(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC) // Dec 1 00:00 Boise
	// The rack uses 1 kWh every hour; the house uses 500 kWh every hour, so it
	// moves from tier 1 into tier 2 during the second hour.
	for i := 0; i < 3; i++ {
		fake.set("sensor.rack_energy", t0.Add(time.Duration(i)*time.Hour), float64(i+1))
	}
	u := &Usage{Readings: hours(t0, 500, 500, 500), Timezone: "America/Boise"}
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	rate := func(before float64) float64 { return energyCost(time.December, before, 500) / 500 }
	got := fake.stats["idaho_power:homelab_rack_cost"]
	if len(got) != 3 {
		t.Fatalf("device cost rows = %v", got)
	}
	r1, r2, r3 := rate(0), rate(500), rate(1000)
	if !(r1 < r2 && r2 < r3) {
		t.Fatalf("rates should rise with the tier: %v %v %v", r1, r2, r3)
	}
	if v := got[t0.UnixMilli()]; !near(v, r1) {
		t.Errorf("hour 1 = %v, want %v", v, r1)
	}
	if v := got[t0.Add(2*time.Hour).UnixMilli()]; !near(v, r1+r2+r3) {
		t.Errorf("total = %v, want %v", v, r1+r2+r3)
	}
	// No service charge on a device: it is a fixed cost of the house.
	if md := fake.metadata[len(fake.metadata)-1]; md["name"] != "Homelab rack cost" || md["unit_of_measurement"] != "USD" {
		t.Errorf("device metadata = %v", md)
	}

	// A later import continues from the stored total.
	fake.set("sensor.rack_energy", t0.Add(3*time.Hour), 4)
	u.Readings = hours(t0, 500, 500, 500, 1200)
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	r4 := energyCost(time.December, 1500, 1200) / 1200
	if v := fake.stats["idaho_power:homelab_rack_cost"][t0.Add(3*time.Hour).UnixMilli()]; !near(v, r1+r2+r3+r4) {
		t.Errorf("after increment = %v, want %v", v, r1+r2+r3+r4)
	}
}

func TestDeviceWithoutStatisticsIsSkipped(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.not_yet=wall_connector")
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	if _, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 5), Timezone: "America/Boise"}); err != nil {
		t.Fatalf("a missing device sensor must not fail the import: %v", err)
	}
	if len(fake.stats["idaho_power:wall_connector_cost"]) != 0 || len(fake.stats["idaho_power:grid_cost"]) != 1 {
		t.Errorf("stats = %v", fake.stats)
	}
}

func TestParseDeviceCosts(t *testing.T) {
	devs, err := parseDeviceCosts(" sensor.rack_energy=homelab_rack , sensor.wc_energy=tesla_charger,", "idaho_power")
	if err != nil || len(devs) != 2 || devs[1].costID != "idaho_power:tesla_charger_cost" || devs[0].title != "Homelab rack" {
		t.Fatalf("devs = %+v, err = %v", devs, err)
	}
	for _, bad := range []string{"sensor.rack", "Sensor.Rack=x", "sensor.a=b c", "sensor.a=x,sensor.b=x"} {
		if _, err := parseDeviceCosts(bad, "idaho_power"); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	h := &haImporter{statisticID: "idaho_power:grid_consumption", source: "idaho_power"}
	if h.withDevices(devs) == nil {
		t.Error("devices without the house cost statistic accepted")
	}
}

func TestEnergyCostNegativeBefore(t *testing.T) {
	// A negative month-to-date is clamped to zero, so it prices like a fresh month.
	if got, want := energyCost(time.March, -100, 100), energyCost(time.March, 0, 100); !near(got, want) {
		t.Errorf("negative before = %v, want %v", got, want)
	}
}
