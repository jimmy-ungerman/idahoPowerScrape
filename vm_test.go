package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeVM answers query_range with kWh[hourStartUnix] at each hour end it is
// asked about, like avg_over_time(...)/1000 would.
type fakeVM struct {
	mu      sync.Mutex
	kwh     map[int64]float64 // hour start (unix s) -> kWh; missing hours get no sample
	queries []string
	series  int // number of series to return (default 1)
}

func newFakeVM() (*fakeVM, *httptest.Server) {
	f := &fakeVM{kwh: map[int64]float64{}, series: 1}
	return f, httptest.NewServer(http.HandlerFunc(f.serve))
}

func (f *fakeVM) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path != "/api/v1/query_range" {
		http.NotFound(w, r)
		return
	}
	f.queries = append(f.queries, r.URL.Query().Get("query"))
	start, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
	end, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
	var vals [][]any
	for t := start; t <= end; t += 3600 {
		if k, ok := f.kwh[t-3600]; ok {
			vals = append(vals, []any{t, strconv.FormatFloat(k, 'f', -1, 64)})
		}
	}
	var res []map[string]any
	for i := 0; i < f.series; i++ {
		res = append(res, map[string]any{"metric": map[string]string{}, "values": vals})
	}
	json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": res}})
}

func TestVMDeviceImportsEnergyAndPricesPublishedHours(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()

	h := newCostImporter(t, srv)
	devs, err := parseVMDevices("homelab_rack=sum(rack_watts{ups=\"ups\"})", h.source)
	if err != nil || len(devs) != 1 || devs[0].promql != `sum(rack_watts{ups="ups"})` {
		t.Fatalf("parse: %+v %v", devs, err)
	}
	if err := h.withDevices(devs); err != nil {
		t.Fatal(err)
	}
	if err := h.withVM(vmSrv.URL); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC) // Dec 1 00:00 Boise
	h.now = func() time.Time { return t0.Add(5*time.Hour + 20*time.Minute) }
	// The rack uses 1 kWh each hour, including two hours after Idaho Power's
	// published data ends. Its metrics are live, the house's are not.
	for i := 0; i < 5; i++ {
		vm.kwh[t0.Add(time.Duration(i)*time.Hour).Unix()] = 1
	}

	u := &Usage{Readings: hours(t0, 500, 500, 500), Timezone: "America/Boise"}
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}

	energy := fake.stats["idaho_power:homelab_rack_energy"]
	if len(energy) != 5 || !near(energy[t0.Add(4*time.Hour).UnixMilli()], 5) {
		t.Fatalf("energy statistic = %v, want 5 hourly rows summing to 5 kWh", energy)
	}
	// Cost only for the hours Idaho Power has published, at the house's tier then.
	cost := fake.stats["idaho_power:homelab_rack_cost"]
	if len(cost) != 3 {
		t.Fatalf("cost rows = %v, want only the 3 published hours", cost)
	}
	rate := func(before float64) float64 { return energyCost(time.December, before, 500) / 500 }
	if got, want := cost[t0.Add(2*time.Hour).UnixMilli()], rate(0)+rate(500)+rate(1000); !near(got, want) {
		t.Errorf("cost total = %v, want %v", got, want)
	}
	if q := vm.queries[0]; !strings.Contains(q, "avg_over_time((sum(rack_watts") || !strings.Contains(q, "/ 1000") {
		t.Errorf("query = %q", q)
	}

	// Two more hours get published: they are priced, and energy isn't duplicated.
	u.Readings = hours(t0, 500, 500, 500, 500, 500)
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	cost = fake.stats["idaho_power:homelab_rack_cost"]
	if len(cost) != 5 {
		t.Fatalf("cost rows after catching up = %d, want 5", len(cost))
	}
	if got, want := cost[t0.Add(4*time.Hour).UnixMilli()], rate(0)+rate(500)+rate(1000)+rate(1500)+rate(2000); !near(got, want) {
		t.Errorf("cost after catching up = %v, want %v", got, want)
	}
	if len(fake.stats["idaho_power:homelab_rack_energy"]) != 5 {
		t.Errorf("energy rows = %d, want 5", len(fake.stats["idaho_power:homelab_rack_energy"]))
	}
}

// TestImportVMEnergyBackfillsLateHour proves a device's energy statistic picks
// up a VictoriaMetrics hour that was missing when the statistic last ran (a
// scrape outage, say) and has since appeared. The late hour is inserted and the
// stored rows after it are shifted, so the running total stays continuous.
func TestImportVMEnergyBackfillsLateHour(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)

	// The energy statistic has 00:00 and 02:00; 01:00 was missing from
	// VictoriaMetrics on the last run, so the total jumped 1 -> 2. VictoriaMetrics
	// now has all three hours.
	fake.set(d.energyID, t0, 1)
	fake.set(d.energyID, t2, 2)
	vm.kwh[t0.Unix()] = 1
	vm.kwh[t1.Unix()] = 1
	vm.kwh[t2.Unix()] = 1
	h.now = func() time.Time { return t0.Add(3 * time.Hour) } // last complete hour is 02:00

	hc, err := h.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(ctx, hc, d, t0, t0); err != nil {
		t.Fatal(err)
	}

	// 01:00 is backfilled and 02:00 shifted by +1: the total is 1, 2, 3.
	energy := fake.stats[d.energyID]
	if len(energy) != 3 {
		t.Fatalf("energy rows = %d, want 3: %v", len(energy), energy)
	}
	if energy[t0.UnixMilli()] != 1 || energy[t1.UnixMilli()] != 2 || energy[t2.UnixMilli()] != 3 {
		t.Errorf("energy = %v, want 1/2/3", energy)
	}
}

// TestImportVMEnergyBackfillsMultipleLateHours proves a scrape outage that
// drops several consecutive hours is backfilled in order. The missing hours are
// collected from a map, so without the sort the earliest is not reliably first
// and the anchor is wrong: hours before the randomly chosen first missing hour
// would be skipped. (Go randomizes map iteration, so a run with the sort removed
// fails only when the first missing hour drawn is not the earliest; with four
// missing hours that is a 3-in-4 chance per run.)
//
// The energy statistic has 00:00 (1 kWh) and 05:00 (5 kWh); 01:00-04:00 were
// missing from VictoriaMetrics on the last run, so the total jumped 1 -> 5.
// VictoriaMetrics now has all six hours. After the backfill the running total is
// 1, 2, 3, 4, 5, 9: 01:00-04:00 are inserted in order and 05:00 is shifted by
// +4.
func TestImportVMEnergyBackfillsMultipleLateHours(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	fake.set(d.energyID, t0, 1)
	fake.set(d.energyID, t0.Add(5*time.Hour), 5)
	for i := 0; i <= 5; i++ {
		vm.kwh[t0.Add(time.Duration(i)*time.Hour).Unix()] = 1
	}
	h.now = func() time.Time { return t0.Add(6 * time.Hour) } // last complete hour is 05:00

	hc, err := h.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(ctx, hc, d, t0, t0); err != nil {
		t.Fatal(err)
	}

	energy := fake.stats[d.energyID]
	if len(energy) != 6 {
		t.Fatalf("energy rows = %d, want 6: %v", len(energy), energy)
	}
	want := []float64{1, 2, 3, 4, 5, 9}
	for i, w := range want {
		if got := energy[t0.Add(time.Duration(i)*time.Hour).UnixMilli()]; got != w {
			t.Errorf("energy at +%dh = %v, want %v (all: %v)", i, got, w, energy)
		}
	}
}

// TestImportVMEnergyBackfillImportsNewerHours proves a VM energy backfill and
// newer hours are imported in the same pass: when a late hour arrives and
// VictoriaMetrics also has hours newer than the statistic's last row, the
// rewrite extends to the newest hour, so the new hours are not skipped until the
// next run.
//
// The energy statistic has 00:00 (1 kWh) and 02:00 (2 kWh); 01:00 was missing
// on the last run, so the total jumped 1 -> 2. VictoriaMetrics now has 00:00
// through 04:00. After the backfill the running total is 1, 2, 3, 4, 5: 01:00 is
// inserted (1+1), 02:00 shifted by +1 (2+1), 03:00 and 04:00 appended.
func TestImportVMEnergyBackfillImportsNewerHours(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	fake.set(d.energyID, t0, 1)
	fake.set(d.energyID, t0.Add(2*time.Hour), 2)
	for i := 0; i <= 4; i++ {
		vm.kwh[t0.Add(time.Duration(i)*time.Hour).Unix()] = 1
	}
	h.now = func() time.Time { return t0.Add(5 * time.Hour) } // last complete hour is 04:00

	hc, err := h.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(ctx, hc, d, t0, t0); err != nil {
		t.Fatal(err)
	}

	energy := fake.stats[d.energyID]
	if len(energy) != 5 {
		t.Fatalf("energy rows = %d, want 5: %v", len(energy), energy)
	}
	want := []float64{1, 2, 3, 4, 5}
	for i, w := range want {
		if got := energy[t0.Add(time.Duration(i)*time.Hour).UnixMilli()]; got != w {
			t.Errorf("energy at +%dh = %v, want %v (all: %v)", i, got, w, energy)
		}
	}
}

// TestImportDeviceCostRepricesHourVMNoLongerSamples proves the device-cost
// rewrite prices an hour from the committed Home Assistant energy statistic
// even when VictoriaMetrics has since dropped that hour's sample. The rack's
// cost statistic has 10:00, 11:00 and 12:00; the house backfills 11:00, so the
// rack's cost is re-priced from 11:00. VictoriaMetrics no longer returns 11:00,
// but the HA energy statistic still has it, so 11:00 must be re-priced from the
// stored energy -- not skipped, which would leave its old cost row unreconciled
// and drop its charge from every later total.
//
// Rates and dollars match TestImportDeviceCostBackfillReprices: the rack draws
// 1 kWh each hour, so 11:00 = 0.108002302+0.11054723475 = 0.21854953675 and
// 12:00 = 0.21854953675+0.1130921675 = 0.33164170425. The seeded 11:00/12:00
// cost rows are 999 so a skipped hour is obvious.
func TestImportDeviceCostRepricesHourVMNoLongerSamples(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)

	// The house has 10:00 and 12:00; 11:00 was unpublished and is backfilled.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t2, 800)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t2, 86.4018416)
	fake.units["idaho_power:grid_cost"] = "USD"

	// The rack's HA energy statistic has all three hours (1 kWh each), but
	// VictoriaMetrics only still returns 10:00 and 12:00.
	fake.set(d.energyID, t0, 1)
	fake.set(d.energyID, t1, 2)
	fake.set(d.energyID, t2, 3)
	vm.kwh[t0.Unix()] = 1
	vm.kwh[t2.Unix()] = 1                                 // 11:00 deliberately absent
	h.now = func() time.Time { return t2.Add(time.Hour) } // last complete hour is 12:00

	// The rack's cost statistic has all three hours; 11:00 and 12:00 are seeded
	// with 999 so a skipped hour cannot pass.
	fake.set(d.costID, t0, 0.108002302)
	fake.set(d.costID, t1, 999)
	fake.set(d.costID, t2, 999)
	fake.units[d.costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	if _, err := h.Import(ctx, u); err != nil {
		t.Fatal(err)
	}

	cost := fake.stats[d.costID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.21854953675) {
		t.Errorf("11:00 device cost = %v, want 0.21854953675 (priced from the stored HA energy, not skipped)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("12:00 device cost = %v, want 0.33164170425", cost[t2.UnixMilli()])
	}
}

// TestImportDeviceCostReconcilesRecoveredEnergyHour proves a device cost
// statistic is repaired when VictoriaMetrics recovers an energy hour the cost
// statistic has already passed (P1-5). The rack's energy has 10:00, 11:00 and
// 12:00 (VM recovered 11:00 after the cost passed it), but the rack's cost has
// only 10:00 and a stale 12:00 priced as if 11:00 were zero. Consumption and
// the house cost are complete and in sync, so nothing else revisits the rack.
// Reconciliation compares the stored growth (0.216004604-0.108002302 =
// 0.108002302) against the energy at the stored house rates (0.11054723475 +
// 0.1130921675 = 0.22363940225), finds the mismatch, and re-prices from 11:00:
// 0.108002302+0.11054723475 = 0.21854953675, then +0.1130921675 =
// 0.33164170425.
func TestImportDeviceCostReconcilesRecoveredEnergyHour(t *testing.T) {
	// The energy hour may already be stored, or be recovered by this very run.
	t.Run("energy already imported", func(t *testing.T) { testRecoveredEnergyHour(t, true) })
	t.Run("recovered by this run", func(t *testing.T) { testRecoveredEnergyHour(t, false) })
}

func testRecoveredEnergyHour(t *testing.T, stored bool) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)

	// Consumption and the house cost are complete and in sync.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t1, 97.71105835)
	fake.set("idaho_power:grid_cost", t2, 109.0202751)
	fake.units["idaho_power:grid_cost"] = "USD"

	// The rack's energy has all three hours (VM recovered 11:00); the cost has
	// only 10:00 and a stale 12:00 priced as if 11:00 were zero.
	fake.set(d.energyID, t0, 1)
	if stored {
		fake.set(d.energyID, t1, 2)
		fake.set(d.energyID, t2, 3)
	} else {
		fake.set(d.energyID, t2, 2)
	}
	vm.kwh[t0.Unix()] = 1
	vm.kwh[t1.Unix()] = 1
	vm.kwh[t2.Unix()] = 1
	h.now = func() time.Time { return t2.Add(time.Hour) } // last complete hour is 12:00
	fake.set(d.costID, t0, 0.108002302)
	fake.set(d.costID, t2, 0.216004604) // stale: 11:00 missing, priced at tier 1
	fake.units[d.costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0 (consumption already committed)", n)
	}

	checkSums(t, fake, d.energyID, map[time.Time]float64{t0: 1, t1: 2, t2: 3})
	cost := fake.stats[d.costID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.21854953675) {
		t.Errorf("11:00 device cost = %v, want 0.21854953675 (recovered hour now priced)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("12:00 device cost = %v, want 0.33164170425", cost[t2.UnixMilli()])
	}
}

func TestVMHourlyKWh(t *testing.T) {
	vm, srv := newFakeVM()
	defer srv.Close()
	c, err := newVMClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	vm.kwh[t0.Unix()] = 0.43
	vm.kwh[t0.Add(2*time.Hour).Unix()] = 0.5 // the middle hour has no samples
	got, err := c.hourlyKWh(context.Background(), "x", t0, t0.Add(2*time.Hour))
	if err != nil || len(got) != 2 || !near(got[t0.UnixMilli()], 0.43) {
		t.Fatalf("got %v, %v", got, err)
	}
	vm.series = 2
	if _, err := c.hourlyKWh(context.Background(), "x", t0, t0); err == nil {
		t.Error("an expression returning two series must be rejected")
	}
}

func TestVMErrorsDoNotLeakTheQuery(t *testing.T) {
	_, srv := newFakeVM()
	url := srv.URL
	srv.Close() // connection refused
	c, _ := newVMClient(url)
	_, err := c.hourlyKWh(context.Background(), "secret_metric_name", time.Now(), time.Now())
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, leak := range []string{"secret_metric_name", url, "avg_over_time"} {
		if strings.Contains(err.Error(), leak) {
			t.Errorf("error %q leaks %q", err, leak)
		}
	}
}

func TestParseVMDevicesAndConfig(t *testing.T) {
	devs, err := parseVMDevices("\n a_b = x{l=\"v\"} * 2 \n\nc=sum(y)\n", "idaho_power")
	if err != nil || len(devs) != 2 || devs[0].promql != `x{l="v"} * 2` || devs[1].energyID != "idaho_power:c_energy" {
		t.Fatalf("%+v %v", devs, err)
	}
	for _, bad := range []string{"noequals", "A=x", "a=", "a=x\na=y"} {
		if _, err := parseVMDevices(bad, "idaho_power"); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	for _, bad := range []string{"ftp://x", "http://u:p@x", "http://x?a=b", "nothing"} {
		if _, err := newVMClient(bad); err == nil {
			t.Errorf("VM_URL %q accepted", bad)
		}
	}
	h := newDeviceImporterNoCost(t)
	if err := h.withVM(""); err != nil || h.vm != nil {
		t.Errorf("empty VM_URL must leave it disabled: %v", err)
	}
}

func newDeviceImporterNoCost(t *testing.T) *haImporter {
	t.Helper()
	return &haImporter{statisticID: "idaho_power:grid_consumption", source: "idaho_power"}
}

func TestHourlyKWhErrorPaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)

	t.Run("last before first is empty", func(t *testing.T) {
		// Points at a dead port; no request should be made at all.
		c, err := newVMClient("http://127.0.0.1:1")
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.hourlyKWh(ctx, "x", t0.Add(time.Hour), t0)
		if err != nil || len(got) != 0 {
			t.Errorf("got %v, %v", got, err)
		}
	})

	t.Run("redirect is not followed", func(t *testing.T) {
		var targetHit bool
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetHit = true }))
		defer target.Close()
		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/api/v1/query_range", http.StatusFound)
		}))
		defer redirector.Close()
		c, err := newVMClient(redirector.URL)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil {
			t.Error("expected an error for the 302 response")
		}
		if targetHit {
			t.Error("followed the redirect")
		}
	})

	t.Run("non-200 status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("decode error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "not json")
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil || !strings.Contains(err.Error(), "decode VictoriaMetrics response") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("query rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"error","error":"bad query"}`)
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil || !strings.Contains(err.Error(), "rejected the query") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("empty result", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"success","data":{"result":[]}}`)
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		got, err := c.hourlyKWh(ctx, "x", t0, t0)
		if err != nil || len(got) != 0 {
			t.Errorf("got %v, %v", got, err)
		}
	})

	t.Run("NaN and negative samples are skipped", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Timestamps are arbitrary; the client maps (ts-3600)*1000 to the hour.
			fmt.Fprint(w, `{"status":"success","data":{"result":[{"values":[
				[1000000000,"NaN"],[1000003600,"-1"],[1000007200,"2.5"]]}]}}`)
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		got, err := c.hourlyKWh(ctx, "x", t0, t0)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("got %v, want only the 2.5 sample", got)
		}
		if v, ok := got[(1000007200-3600)*1000]; !ok || v != 2.5 {
			t.Errorf("got %v", got)
		}
	})

	t.Run("malformed sample", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"success","data":{"result":[{"values":[["abc","1"]]}]}}`)
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil || !strings.Contains(err.Error(), "unexpected VictoriaMetrics sample format") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("truncated response is a read error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.Write([]byte("short"))
		}))
		defer srv.Close()
		c, _ := newVMClient(srv.URL)
		if _, err := c.hourlyKWh(ctx, "x", t0, t0); err == nil || !strings.Contains(err.Error(), "read VictoriaMetrics response") {
			t.Errorf("err = %v", err)
		}
	})
}

// A VM energy series that fell behind before the window's month catches up.
func TestImportVMEnergyCatchesUpFromEarlierMonth(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	n0 := time.Date(2026, 11, 30, 22, 0, 0, 0, time.UTC)
	n1, d0 := n0.Add(time.Hour), n0.Add(2*time.Hour)
	seed(fake, d.energyID, "kWh", map[time.Time]float64{n0: 1})
	vm.kwh[n1.Unix()], vm.kwh[d0.Unix()] = 1, 1
	h.now = func() time.Time { return d0.Add(time.Hour) }

	hc, err := h.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(context.Background(), hc, d, n0.AddDate(0, -1, 0), d0); err != nil {
		t.Fatal(err)
	}
	checkSums(t, fake, d.energyID, map[time.Time]float64{n0: 1, n1: 2, d0: 3})
}

// The hour still in progress has only part of its samples, and a stored hour is
// never corrected, so it must not be imported.
func TestImportVMEnergySkipsTheCurrentHour(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	t0 := time.Date(2026, 12, 11, 11, 0, 0, 0, time.UTC)
	vm.kwh[t0.Unix()], vm.kwh[t0.Add(time.Hour).Unix()] = 1, 1
	h.now = func() time.Time { return t0.Add(90 * time.Minute) }
	hc, err := h.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(context.Background(), hc, d, t0, t0); err != nil {
		t.Fatal(err)
	}
	checkSums(t, fake, d.energyID, map[time.Time]float64{t0: 1})
}

// A hole in the previous month is filled even though newer rows exist.
func TestImportVMEnergyFillsPreviousMonthHole(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	vm, vmSrv := newFakeVM()
	defer vmSrv.Close()
	h := newCostImporter(t, srv)
	setupVMDevice(t, h, vmSrv.URL)
	d := h.devices[0]
	n0 := time.Date(2026, 11, 30, 22, 0, 0, 0, time.UTC)
	n1, d0 := n0.Add(time.Hour), n0.Add(2*time.Hour)
	seed(fake, d.energyID, "kWh", map[time.Time]float64{n0: 1, d0: 2})
	vm.kwh[n1.Unix()] = 1
	h.now = func() time.Time { return d0.Add(time.Hour) }
	hc, err := h.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := h.importVMEnergy(context.Background(), hc, d, n0.AddDate(0, -1, 0), d0); err != nil {
		t.Fatal(err)
	}
	checkSums(t, fake, d.energyID, map[time.Time]float64{n0: 1, n1: 2, d0: 3})
}
