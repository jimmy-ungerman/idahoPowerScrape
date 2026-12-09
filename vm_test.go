package main

import (
	"context"
	"encoding/json"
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
	if err := h.Import(context.Background(), u); err != nil {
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
	if err := h.Import(context.Background(), u); err != nil {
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
