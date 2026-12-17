package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// fakeHA is an in-memory Home Assistant: websocket auth, statistics_during_period
// and import_statistics, storing rows by hour start in epoch ms.
type fakeHA struct {
	mu           sync.Mutex
	token        string
	stats        map[string]map[int64]float64 // statistic_id -> start ms -> sum
	metadata     []map[string]any             // metadata of each import call
	imports      int
	starts       [][]string        // start of each row, per import call
	units        map[string]string // registered statistic_id -> unit
	noCommit     bool              // accept imports but never store them
	holdReadback func()            // if set, called instead of answering a statistics query made after an import
	failBefore   time.Time         // if set, statistics queries starting before it reply with an error
}

func newFakeHA(token string) (*fakeHA, *httptest.Server) {
	f := &fakeHA{token: token, stats: map[string]map[int64]float64{}, units: map[string]string{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	return f, srv
}

func (f *fakeHA) set(id string, start time.Time, sum float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stats[id] == nil {
		f.stats[id] = map[int64]float64{}
	}
	f.stats[id][start.UnixMilli()] = sum
	if f.units[id] == "" {
		f.units[id] = "kWh"
	}
}

func (f *fakeHA) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api/websocket" {
		http.NotFound(w, r)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	ctx := r.Context()
	wsjson.Write(ctx, c, map[string]string{"type": "auth_required"})
	var auth map[string]string
	if wsjson.Read(ctx, c, &auth) != nil {
		return
	}
	if auth["access_token"] != f.token {
		wsjson.Write(ctx, c, map[string]string{"type": "auth_invalid", "message": "Invalid access token"})
		return
	}
	wsjson.Write(ctx, c, map[string]string{"type": "auth_ok"})

	for {
		var msg map[string]any
		if wsjson.Read(ctx, c, &msg) != nil {
			return
		}
		id := msg["id"]
		reply := func(result any) {
			wsjson.Write(ctx, c, map[string]any{"id": id, "type": "result", "success": true, "result": result})
		}
		f.mu.Lock()
		switch msg["type"] {
		case "recorder/statistics_during_period":
			if !f.failBefore.IsZero() {
				from, _ := time.Parse(time.RFC3339, msg["start_time"].(string))
				if from.Before(f.failBefore) {
					// Simulate a transient failure of a statistics query, like
					// a websocket error mid-import.
					f.mu.Unlock()
					wsjson.Write(ctx, c, map[string]any{"id": id, "type": "result", "success": false,
						"error": map[string]any{"code": "home_assistant_error", "message": "simulated query failure"}})
					continue
				}
			}
			if f.imports > 0 && f.holdReadback != nil {
				// Never reply: the client is left blocked reading the readback.
				f.holdReadback()
				f.mu.Unlock()
				continue
			}
			sid := msg["statistic_ids"].([]any)[0].(string)
			from, _ := time.Parse(time.RFC3339, msg["start_time"].(string))
			period := msg["period"].(string)
			// Rows come back oldest first. A month query returns any stored row
			// from the requested range, like HA would for monthly aggregates.
			var starts []int64
			for s := range f.stats[sid] {
				if s >= from.UnixMilli() {
					starts = append(starts, s)
				}
			}
			for i := range starts {
				for j := i + 1; j < len(starts); j++ {
					if starts[j] < starts[i] {
						starts[i], starts[j] = starts[j], starts[i]
					}
				}
			}
			rows := []map[string]any{}
			for _, s := range starts {
				row := map[string]any{"start": s, "end": s + 3600000, "sum": f.stats[sid][s]}
				// change is the sum minus the previous hour's, like HA's.
				if prev, ok := f.stats[sid][s-3600000]; ok {
					row["change"] = f.stats[sid][s] - prev
				} else {
					row["change"] = f.stats[sid][s]
				}
				rows = append(rows, row)
			}
			_ = period
			reply(map[string]any{sid: rows})
		case "recorder/get_statistics_metadata":
			res := []map[string]any{}
			for _, sid := range msg["statistic_ids"].([]any) {
				if u, ok := f.units[sid.(string)]; ok {
					res = append(res, map[string]any{"statistic_id": sid, "statistics_unit_of_measurement": u, "has_sum": true})
				}
			}
			reply(res)
		case "recorder/import_statistics":
			md := msg["metadata"].(map[string]any)
			f.metadata = append(f.metadata, md)
			f.imports++
			sid := md["statistic_id"].(string)
			var callStarts []string
			for _, it := range msg["stats"].([]any) {
				row := it.(map[string]any)
				callStarts = append(callStarts, row["start"].(string))
				if f.noCommit {
					continue
				}
				f.units[sid] = md["unit_of_measurement"].(string)
				start, _ := time.Parse(time.RFC3339, row["start"].(string))
				if f.stats[sid] == nil {
					f.stats[sid] = map[int64]float64{}
				}
				f.stats[sid][start.UnixMilli()] = row["sum"].(float64)
			}
			f.starts = append(f.starts, callStarts)
			reply(nil)
		default:
			wsjson.Write(ctx, c, map[string]any{"id": id, "type": "result", "success": false,
				"error": map[string]string{"code": "unknown_command", "message": "Unknown command."}})
		}
		f.mu.Unlock()
	}
}

func hours(start time.Time, kwh ...float64) []Reading {
	var rs []Reading
	for i, k := range kwh {
		rs = append(rs, Reading{Start: start.Add(time.Duration(i) * time.Hour), KWh: k})
	}
	return rs
}

func newTestImporter(t *testing.T, srv *httptest.Server, token string) *haImporter {
	t.Helper()
	h, err := newHAImporter(srv.URL, token, "", false)
	if err != nil || h == nil {
		t.Fatalf("newHAImporter: %v %v", h, err)
	}
	h.readbackWait = time.Millisecond
	h.readbackAttempts = 3
	return h
}

func newCostImporter(t *testing.T, srv *httptest.Server) *haImporter {
	t.Helper()
	h := newTestImporter(t, srv, "tok")
	if err := h.withCost("idaho_power:grid_cost"); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestImportFirstThenIncremental(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	// First import starts the running total at the first reading.
	if _, err := h.Import(ctx, &Usage{Readings: hours(t0, 1, 2, 3)}); err != nil {
		t.Fatal(err)
	}
	got := fake.stats[defaultStatisticID]
	if len(got) != 3 || got[t0.UnixMilli()] != 1 || got[t0.Add(2*time.Hour).UnixMilli()] != 6 {
		t.Fatalf("after first import: %v", got)
	}
	md := fake.metadata[0]
	if md["mean_type"] != 0.0 || md["has_sum"] != true || md["unit_class"] != "energy" ||
		md["unit_of_measurement"] != "kWh" || md["source"] != "idaho_power" || md["statistic_id"] != defaultStatisticID {
		t.Errorf("metadata = %v", md)
	}

	// Next window overlaps the first and adds two hours: only those are
	// imported, continuing from the stored total (6) rather than restarting.
	if _, err := h.Import(ctx, &Usage{Readings: hours(t0.Add(time.Hour), 2, 3, 4, 5)}); err != nil {
		t.Fatal(err)
	}
	got = fake.stats[defaultStatisticID]
	if len(got) != 5 || got[t0.Add(3*time.Hour).UnixMilli()] != 10 || got[t0.Add(4*time.Hour).UnixMilli()] != 15 {
		t.Fatalf("after second import: %v", got)
	}
	if got[t0.Add(2*time.Hour).UnixMilli()] != 6 {
		t.Errorf("existing hour was rewritten: %v", got)
	}
	wantStarts := []string{t0.Add(3 * time.Hour).Format(time.RFC3339), t0.Add(4 * time.Hour).Format(time.RFC3339)}
	if gs := fake.starts[1]; len(gs) != 2 || gs[0] != wantStarts[0] || gs[1] != wantStarts[1] {
		t.Errorf("second import sent %v, want only %v", gs, wantStarts)
	}

	// Same data again: nothing to import.
	n := fake.imports
	if _, err := h.Import(ctx, &Usage{Readings: hours(t0.Add(time.Hour), 2, 3, 4, 5)}); err != nil {
		t.Fatal(err)
	}
	if fake.imports != n {
		t.Errorf("re-import made %d extra import calls", fake.imports-n)
	}
}

func TestImportRefusesToRestartOverOldStatistics(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	// HA already has a statistic from 30 days before the window.
	fake.set(defaultStatisticID, t0.AddDate(0, 0, -30), 500)

	_, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1, 2)})
	if err == nil || !strings.Contains(err.Error(), "LOOKBACK_DAYS") {
		t.Fatalf("err = %v, want gap error mentioning LOOKBACK_DAYS", err)
	}
	if fake.imports != 0 {
		t.Error("imported despite the gap")
	}
}

func TestImportSmallGapContinues(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	// Last stored hour is 10 hours before the window: inside the slack, so the
	// total continues (the missing hours stay missing).
	fake.set(defaultStatisticID, t0.Add(-10*time.Hour), 100)
	if _, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1, 2)}); err != nil {
		t.Fatal(err)
	}
	if got := fake.stats[defaultStatisticID][t0.Add(time.Hour).UnixMilli()]; got != 103 {
		t.Errorf("sum = %v, want 103", got)
	}
}

func TestImportBadToken(t *testing.T) {
	_, srv := newFakeHA("right")
	defer srv.Close()
	h := newTestImporter(t, srv, "wrong")
	_, err := h.Import(context.Background(), &Usage{Readings: hours(time.Now().UTC().Truncate(time.Hour), 1)})
	if err == nil || !strings.Contains(err.Error(), "rejected HA_TOKEN") {
		t.Fatalf("err = %v", err)
	}
}

func TestNewHAImporterConfig(t *testing.T) {
	if h, err := newHAImporter("", "", "", false); h != nil || err != nil {
		t.Errorf("empty URL should disable import: %v %v", h, err)
	}
	for name, args := range map[string][3]string{
		"missing token":    {"https://ha:8123", "", ""},
		"bad scheme":       {"ha:8123", "t", ""},
		"entity-style":     {"https://ha:8123", "t", "sensor.idaho"},
		"uppercase id":     {"https://ha:8123", "t", "Idaho:Power"},
		"no source part":   {"https://ha:8123", "t", "idaho"},
		"leading unders.":  {"https://ha:8123", "t", "_idaho:power"},
		"trailing unders.": {"https://ha:8123", "t", "idaho:power_"},
		"double unders.":   {"https://ha:8123", "t", "idaho:po__wer"},
		"plain http":       {"http://homeassistant.local:8123", "t", ""},
		"userinfo":         {"https://user:s3cret@ha:8123", "t", ""},
		"query credential": {"https://ha:8123/?auth=s3cret", "t", ""},
		"malformed":        {"https://user:s3cret@ha:8123/%zz", "t", ""},
	} {
		_, err := newHAImporter(args[0], args[1], args[2], false)
		if err == nil {
			t.Errorf("%s: expected error", name)
		} else if strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: error leaks the credential: %v", name, err)
		}
	}
	if _, err := newHAImporter("http://homeassistant.local:8123", "t", "", true); err != nil {
		t.Errorf("explicit opt-in should allow http: %v", err)
	}
	if _, err := newHAImporter("http://127.0.0.1:8123", "t", "", false); err != nil {
		t.Errorf("loopback http should be allowed: %v", err)
	}
	h, err := newHAImporter("https://ha.example.com/", "t", "my_src:usage", false)
	if err != nil || h.wsURL != "wss://ha.example.com/api/websocket" || h.source != "my_src" {
		t.Errorf("got %+v, %v", h, err)
	}
}

func TestConnectDoesNotFollowRedirects(t *testing.T) {
	var hit bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hit = true }))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/api/websocket", http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()
	h := newTestImporter(t, redirector, "tok")
	if _, err := h.Import(context.Background(), &Usage{Readings: hours(time.Now().UTC().Truncate(time.Hour), 1)}); err == nil {
		t.Fatal("expected the redirected connect to fail")
	}
	if hit {
		t.Error("followed the redirect")
	}
}

func TestImportNormalizesReadings(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	// Shuffled, with one hour repeated: counted once, in order.
	rs := hours(t0, 1, 2, 3)
	shuffled := []Reading{rs[2], rs[0], rs[1], rs[1]}
	if _, err := h.Import(context.Background(), &Usage{Readings: shuffled}); err != nil {
		t.Fatal(err)
	}
	got := fake.stats[defaultStatisticID]
	if len(got) != 3 || got[t0.UnixMilli()] != 1 || got[t0.Add(time.Hour).UnixMilli()] != 3 || got[t0.Add(2*time.Hour).UnixMilli()] != 6 {
		t.Fatalf("stats = %v", got)
	}
	if shuffled[0].KWh != 3 {
		t.Error("caller's slice was reordered")
	}

	// The same hour with a different value is refused.
	bad := []Reading{{Start: t0.Add(5 * time.Hour), KWh: 1}, {Start: t0.Add(5 * time.Hour), KWh: 2}}
	if _, err := h.Import(context.Background(), &Usage{Readings: bad}); err == nil {
		t.Error("conflicting duplicate should fail")
	}
}

func TestImportWaitsForLateMiddleHour(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)
	rs := hours(t0, 1, 2, 3)

	// First poll: the middle hour is still null, so only the hour before it goes in.
	if _, err := h.Import(context.Background(), &Usage{Readings: []Reading{rs[0], rs[2]}}); err != nil {
		t.Fatal(err)
	}
	if got := fake.stats[defaultStatisticID]; len(got) != 1 {
		t.Fatalf("after first poll: %v", got)
	}
	// Second poll: the hour arrives and all three count exactly once.
	if _, err := h.Import(context.Background(), &Usage{Readings: rs}); err != nil {
		t.Fatal(err)
	}
	got := fake.stats[defaultStatisticID]
	if len(got) != 3 || got[t0.Add(2*time.Hour).UnixMilli()] != 6 {
		t.Fatalf("after second poll: %v", got)
	}
}

func TestImportRefusesWrongUnit(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)
	fake.set(defaultStatisticID, t0.Add(-time.Hour), 5000)
	fake.units[defaultStatisticID] = "Wh"
	_, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1)})
	if err == nil || !strings.Contains(err.Error(), "Wh") || fake.imports != 0 {
		t.Fatalf("err = %v, imports = %d", err, fake.imports)
	}
}

func TestImportRefusesRegisteredButOldStatistic(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)
	// A row from over five years ago.
	fake.set(defaultStatisticID, t0.AddDate(-6, 0, 0), 500)
	_, err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1)})
	if err == nil || !strings.Contains(err.Error(), "HA_STATISTIC_ID") || fake.imports != 0 {
		t.Fatalf("err = %v, imports = %d", err, fake.imports)
	}
}

func TestImportFailsWhenNotCommitted(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	fake.noCommit = true
	_, err := h.Import(context.Background(), &Usage{Readings: hours(time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC), 1)})
	if err == nil || !strings.Contains(err.Error(), "did not show up") {
		t.Fatalf("err = %v", err)
	}
}

func TestCycleReportsImportFailure(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	_, srv := newFakeHA("right")
	defer srv.Close()
	h := newTestImporter(t, srv, "wrong")
	okScrape := func() (*Usage, error) {
		return &Usage{Readings: hours(time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC), 1), Timezone: "America/Denver"}, nil
	}

	if cycle(context.Background(), okScrape, h) {
		t.Fatal("cycle should fail when the import fails")
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/usage", nil)
	req.Header.Set("Authorization", "Bearer secret")
	usageHandler(rec, req)
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if rec.Code != http.StatusOK || !strings.Contains(body["ha_import_error"].(string), "rejected HA_TOKEN") {
		t.Errorf("usage should still be served with the import error: %d %v", rec.Code, body)
	}
	healthCode := func() int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/health/scrape", nil)
		req.Header.Set("Authorization", "Bearer secret")
		scrapeHealthHandler(rec, req)
		return rec.Code
	}
	if code := healthCode(); code != http.StatusServiceUnavailable {
		t.Errorf("/health/scrape = %d after import failure, want 503", code)
	}

	// The retry reuses the scraped data rather than hitting the portal again.
	scrapes := 0
	countingScrape := func() (*Usage, error) { scrapes++; return okScrape() }
	cycle(context.Background(), countingScrape, h)
	if scrapes != 0 {
		t.Errorf("import retry re-scraped %d times", scrapes)
	}

	// With the right token the next cycle clears the error.
	h2 := newTestImporter(t, srv, "right")
	if !cycle(context.Background(), okScrape, h2) {
		t.Fatal("cycle should succeed")
	}
	if code := healthCode(); code != http.StatusOK {
		t.Errorf("/health/scrape = %d after recovery, want 200", code)
	}
	cache.RLock()
	defer cache.RUnlock()
	if cache.importErr != "" || cache.importedAt.IsZero() {
		t.Errorf("import state not cleared: %q %v", cache.importErr, cache.importedAt)
	}
}

func TestCyclePublishesMonthToDate(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	_, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	now := time.Now()
	// Two hours already this month, in the zone the usage is reported in.
	loc, _ := time.LoadLocation("America/Denver")
	monthStart := time.Date(now.In(loc).Year(), now.In(loc).Month(), 1, 0, 0, 0, 0, loc)
	scrape := func() (*Usage, error) {
		return &Usage{Readings: hours(monthStart.UTC(), 2, 3), Timezone: "America/Denver"}, nil
	}
	if !cycle(context.Background(), scrape, h) {
		t.Fatal("cycle failed")
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/usage", nil)
	req.Header.Set("Authorization", "Bearer secret")
	usageHandler(rec, req)
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if body["month_to_date_kwh"] != 5.0 || body["month_to_date_month"] != monthStart.Format("2006-01") {
		t.Errorf("month-to-date in /usage = %v for %v", body["month_to_date_kwh"], body["month_to_date_month"])
	}
	// A first import backfills nothing, but the field is still reported.
	if v, ok := body["ha_backfilled_hours"]; !ok || v != 0.0 {
		t.Errorf("ha_backfilled_hours in /usage = %v (present=%v), want 0", v, ok)
	}
}

// TestCyclePublishesBackfilledHours proves a non-zero backfill count flows from
// Import through cycle into the /usage field operators alert on. The scrape
// includes the 01:00 hour Home Assistant never got, so the import backfills one
// hour and ha_backfilled_hours is 1.
func TestCyclePublishesBackfilledHours(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)

	// Home Assistant has 00:00 (1 kWh) and 02:00 (3 kWh); 01:00 was never
	// published, so the total jumped 1 -> 3.
	fake.set(defaultStatisticID, t0, 1)
	fake.set(defaultStatisticID, t2, 3)
	scrape := func() (*Usage, error) {
		return &Usage{Readings: []Reading{{Start: t0, KWh: 1}, {Start: t1, KWh: 2}, {Start: t2, KWh: 1}}, Timezone: "UTC"}, nil
	}
	if !cycle(ctx, scrape, h) {
		t.Fatal("cycle failed")
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/usage", nil)
	req.Header.Set("Authorization", "Bearer secret")
	usageHandler(rec, req)
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if v, ok := body["ha_backfilled_hours"]; !ok || v != 1.0 {
		t.Errorf("ha_backfilled_hours in /usage = %v (present=%v), want 1", v, ok)
	}
}

// TestCyclePublishesBackfillWhenMonthToDateFails proves a month-to-date read
// failure does not hide the import result. The import backfills one hour, then
// MonthToDate's query fails; the cycle must still succeed, publish the
// backfill count (the alert operators watch), and keep the previous
// month-to-date rather than failing the whole cycle and losing the count.
func TestCyclePublishesBackfillWhenMonthToDateFails(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	// Derived from the real clock so the test holds in any month: the 10th is
	// always at least 48h after the month start, so the import's first-48h
	// queries stay healthy while the month-to-date query (from the 1st) fails.
	now := time.Now()
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	t0 := monthStart.AddDate(0, 0, 9) // the 10th, 00:00 UTC
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)

	// Home Assistant has the 10th 00:00 and 02:00; 01:00 was never published.
	fake.set(defaultStatisticID, t0, 1)
	fake.set(defaultStatisticID, t2, 3)
	// MonthToDate queries from the month start; the import's queries start at
	// first-48h (the 8th). Failing queries before the 2nd fails only mtd.
	fake.failBefore = monthStart.Add(2 * time.Hour)

	// Seed a previous month-to-date so "kept" is distinguishable from "cleared".
	cache.Lock()
	cache.mtdKWh = 123.4
	cache.mtdMonth = monthStart.Format("2006-01")
	cache.mtdAt = now.Add(-time.Hour)
	cache.Unlock()

	scrape := func() (*Usage, error) {
		return &Usage{Readings: []Reading{{Start: t0, KWh: 1}, {Start: t1, KWh: 2}, {Start: t2, KWh: 1}}, Timezone: "UTC"}, nil
	}
	if !cycle(ctx, scrape, h) {
		t.Fatal("cycle failed; a month-to-date read failure must not fail the cycle")
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/usage", nil)
	req.Header.Set("Authorization", "Bearer secret")
	usageHandler(rec, req)
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if v, ok := body["ha_backfilled_hours"]; !ok || v != 1.0 {
		t.Errorf("ha_backfilled_hours in /usage = %v (present=%v), want 1 (the backfill must survive the mtd failure)", v, ok)
	}
	cache.RLock()
	defer cache.RUnlock()
	if cache.importErr != "" {
		t.Errorf("importErr = %q, want empty (the import succeeded)", cache.importErr)
	}
	if cache.mtdKWh != 123.4 || cache.mtdMonth != monthStart.Format("2006-01") || !cache.mtdAt.Equal(now.Add(-time.Hour)) {
		t.Errorf("month-to-date = %v %q at %v, want the previous value kept (123.4 %q at %v)",
			cache.mtdKWh, cache.mtdMonth, cache.mtdAt, monthStart.Format("2006-01"), now.Add(-time.Hour))
	}
}

// rawWAServer starts a websocket server that accepts a connection and runs fn on
// it. Unlike fakeHA it performs no authentication, so tests can drive connect()'s
// greeting and auth-reply error paths and call()'s failure modes.
func rawWAServer(t *testing.T, fn func(ctx context.Context, c *websocket.Conn)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		fn(r.Context(), c)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// haAuthHandshake performs the Home Assistant auth handshake on an accepted
// connection, so a test can then exercise post-auth behavior.
func haAuthHandshake(ctx context.Context, c *websocket.Conn, token string) {
	wsjson.Write(ctx, c, map[string]string{"type": "auth_required"})
	var auth map[string]string
	if wsjson.Read(ctx, c, &auth) != nil {
		return
	}
	if auth["access_token"] != token {
		wsjson.Write(ctx, c, map[string]string{"type": "auth_invalid", "message": "Invalid access token"})
		return
	}
	wsjson.Write(ctx, c, map[string]string{"type": "auth_ok"})
}

func TestIsLoopbackHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"LOCALHOST", true},
		{"127.0.0.1", true},
		{"127.9.9.9", true},
		{"::1", true},
		{"example.com", false},
		{"192.168.1.1", false},
		{"0.0.0.0", false},
		{"", false},
	}
	for _, c := range cases {
		if got := isLoopbackHost(c.host); got != c.want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v", c.host, got, c.want)
		}
	}
}

func TestNewHAImporterRejectsOtherSchemes(t *testing.T) {
	if _, err := newHAImporter("ftp://ha:8123", "t", "", false); err == nil || !strings.Contains(err.Error(), "must start with http:// or https://") {
		t.Errorf("err = %v", err)
	}
}

func TestConnectErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("unexpected greeting", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			wsjson.Write(ctx, c, map[string]string{"type": "hello"})
		})
		h := newTestImporter(t, srv, "tok")
		if _, err := h.connect(ctx); err == nil || !strings.Contains(err.Error(), "unexpected Home Assistant greeting") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("greeting read error", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			// Close without sending a greeting.
		})
		h := newTestImporter(t, srv, "tok")
		if _, err := h.connect(ctx); err == nil || !strings.Contains(err.Error(), "read Home Assistant greeting") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("auth reply read error", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			wsjson.Write(ctx, c, map[string]string{"type": "auth_required"})
			var auth map[string]string
			wsjson.Read(ctx, c, &auth)
			// Close without sending the auth reply.
		})
		h := newTestImporter(t, srv, "tok")
		if _, err := h.connect(ctx); err == nil || !strings.Contains(err.Error(), "read Home Assistant auth reply") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("unexpected auth reply", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			wsjson.Write(ctx, c, map[string]string{"type": "auth_required"})
			var auth map[string]string
			wsjson.Read(ctx, c, &auth)
			wsjson.Write(ctx, c, map[string]string{"type": "auth_expired"})
		})
		h := newTestImporter(t, srv, "tok")
		if _, err := h.connect(ctx); err == nil || !strings.Contains(err.Error(), "unexpected Home Assistant auth reply") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestCallSkipsForeignAndReportsFailures(t *testing.T) {
	ctx := context.Background()
	// A result for a different id is skipped; a failed result without an error
	// object reports "<type> failed".
	srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
		haAuthHandshake(ctx, c, "tok")
		var msg map[string]any
		if wsjson.Read(ctx, c, &msg) != nil {
			return
		}
		id := msg["id"]
		wsjson.Write(ctx, c, map[string]any{"id": 999, "type": "result", "success": true, "result": nil})
		wsjson.Write(ctx, c, map[string]any{"id": id, "type": "result", "success": false})
	})
	h := newTestImporter(t, srv, "tok")
	hc, err := h.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	err = hc.call(ctx, map[string]any{"type": "test/command"}, nil)
	if err == nil || !strings.Contains(err.Error(), "test/command failed") {
		t.Errorf("err = %v, want 'test/command failed'", err)
	}
}

func TestCallReportsServerError(t *testing.T) {
	_, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	hc, err := h.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	// fakeHA answers an unknown command with an error object.
	err = hc.call(context.Background(), map[string]any{"type": "bogus/command"}, nil)
	if err == nil || !strings.Contains(err.Error(), "unknown_command") {
		t.Errorf("err = %v, want the server error code", err)
	}
}

func TestCallReadError(t *testing.T) {
	srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
		haAuthHandshake(ctx, c, "tok")
		var msg map[string]any
		wsjson.Read(ctx, c, &msg) // consume the command, then close without replying
	})
	h := newTestImporter(t, srv, "tok")
	hc, err := h.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	err = hc.call(context.Background(), map[string]any{"type": "test/command"}, nil)
	if err == nil {
		t.Fatal("expected a read error when the server closes without replying")
	}
	// A transport failure, not a reported command failure.
	if strings.Contains(err.Error(), "test/command") {
		t.Errorf("err = %v, want a websocket read error", err)
	}
}

func TestImportConsumptionCallErrors(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	t.Run("metadata read error", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			haAuthHandshake(ctx, c, "tok")
			var msg map[string]any
			wsjson.Read(ctx, c, &msg) // consume the metadata command, then close
		})
		h := newTestImporter(t, srv, "tok")
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 1)})
		if err == nil || !strings.Contains(err.Error(), "read statistic metadata") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("lastStat read error", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			haAuthHandshake(ctx, c, "tok")
			var msg map[string]any
			if wsjson.Read(ctx, c, &msg) == nil {
				// Answer the metadata command with an empty list, then close.
				wsjson.Write(ctx, c, map[string]any{"id": msg["id"], "type": "result", "success": true, "result": []any{}})
			}
			var msg2 map[string]any
			wsjson.Read(ctx, c, &msg2) // consume the lastStat command, then close
		})
		h := newTestImporter(t, srv, "tok")
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 1)})
		if err == nil || !strings.Contains(err.Error(), "read existing statistics") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestCostBaseErrors(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	t.Run("wrong unit", func(t *testing.T) {
		fake, srv := newFakeHA("tok")
		defer srv.Close()
		h := newCostImporter(t, srv)
		fake.units["idaho_power:grid_cost"] = "kWh" // the cost statistic must be USD
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "America/Denver"})
		if err == nil || !strings.Contains(err.Error(), "must be a USD sum statistic") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("older than window", func(t *testing.T) {
		fake, srv := newFakeHA("tok")
		defer srv.Close()
		h := newCostImporter(t, srv)
		fake.set("idaho_power:grid_cost", t0.AddDate(-6, 0, 0), 500)
		fake.units["idaho_power:grid_cost"] = "USD"
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "America/Denver"})
		if err == nil || !strings.Contains(err.Error(), "statistics older than the fetched window") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestWithDevicesCollisions(t *testing.T) {
	base := func() *haImporter {
		return &haImporter{
			statisticID: "idaho_power:grid_consumption",
			source:      "idaho_power",
			costID:      "idaho_power:grid_cost",
		}
	}
	cases := []struct {
		name string
		dev  deviceCost
	}{
		{"cost id collides", deviceCost{name: "grid_cost", costID: "idaho_power:grid_cost", source: "sensor.a"}},
		{"statistic id collides", deviceCost{name: "x", costID: "idaho_power:grid_consumption", source: "sensor.a"}},
		{"source collides", deviceCost{name: "x", costID: "idaho_power:other_cost", source: "idaho_power:grid_consumption"}},
		{"energy id collides with statistic", deviceCost{name: "x", costID: "idaho_power:x_cost", source: "sensor.a", energyID: "idaho_power:grid_consumption"}},
		{"energy id collides with cost", deviceCost{name: "x", costID: "idaho_power:x_cost", source: "sensor.a", energyID: "idaho_power:grid_cost"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := base()
			if err := h.withDevices([]deviceCost{c.dev}); err == nil {
				t.Error("expected a collision error")
			}
		})
	}
	// A device name used twice across calls.
	h := base()
	if err := h.withDevices([]deviceCost{{name: "rack", costID: "idaho_power:rack_cost", source: "sensor.a"}}); err != nil {
		t.Fatal(err)
	}
	if err := h.withDevices([]deviceCost{{name: "rack", costID: "idaho_power:rack_cost", source: "sensor.b"}}); err == nil {
		t.Error("expected a duplicate device error")
	}
}

func TestWithVMInvalidURL(t *testing.T) {
	h := &haImporter{statisticID: "idaho_power:grid_consumption", source: "idaho_power"}
	if err := h.withVM("ftp://x"); err == nil {
		t.Error("expected an error for a non-http VM_URL")
	}
	if h.vm != nil {
		t.Error("vm should not be set after a failed withVM")
	}
}

func TestImportEdgeCases(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	t.Run("no readings is a no-op", func(t *testing.T) {
		fake, srv := newFakeHA("tok")
		defer srv.Close()
		h := newTestImporter(t, srv, "tok")
		if _, err := h.Import(ctx, &Usage{}); err != nil {
			t.Errorf("empty usage: %v", err)
		}
		if fake.imports != 0 {
			t.Error("imported with no readings")
		}
	})

	t.Run("bad timezone with cost", func(t *testing.T) {
		_, srv := newFakeHA("tok")
		defer srv.Close()
		h := newCostImporter(t, srv)
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "Mars/Olympus_Monastery"})
		if err == nil || !strings.Contains(err.Error(), "timezone") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestMonthToDateErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("bad timezone", func(t *testing.T) {
		_, srv := newFakeHA("tok")
		defer srv.Close()
		h := newTestImporter(t, srv, "tok")
		u := &Usage{Timezone: "Mars/Olympus_Monastery"}
		if _, _, err := h.MonthToDate(ctx, u, time.Now()); err == nil || !strings.Contains(err.Error(), "timezone") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("connect error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		url := srv.URL
		srv.Close()
		h, err := newHAImporter(url, "tok", "", false)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := h.MonthToDate(ctx, &Usage{Timezone: "UTC"}, time.Now()); err == nil || !strings.Contains(err.Error(), "connect to Home Assistant") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("hourlyChanges read error", func(t *testing.T) {
		srv := rawWAServer(t, func(ctx context.Context, c *websocket.Conn) {
			haAuthHandshake(ctx, c, "tok")
			var msg map[string]any
			wsjson.Read(ctx, c, &msg) // consume the statistics command, then close
		})
		h := newTestImporter(t, srv, "tok")
		if _, _, err := h.MonthToDate(ctx, &Usage{Timezone: "UTC"}, time.Now()); err == nil || !strings.Contains(err.Error(), "read month-to-date") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestReadyPrefixEmpty(t *testing.T) {
	if got := readyPrefix(nil); got != nil {
		t.Errorf("readyPrefix(nil) = %v, want nil", got)
	}
	if got := readyPrefix([]Reading{}); len(got) != 0 {
		t.Errorf("readyPrefix(empty) = %v, want empty", got)
	}
}

func TestDeviceCostZeroAndMissingHours(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	// The house uses 500 kWh each hour for 3 hours. The rack: 0 kWh in the first
	// hour (a row is still recorded, adding nothing), 3 kWh in the second, and no
	// reading at all in the third (that hour is skipped).
	fake.set("sensor.rack_energy", t0, 0)
	fake.set("sensor.rack_energy", t0.Add(time.Hour), 3)
	u := &Usage{Readings: hours(t0, 500, 500, 500), Timezone: "America/Boise"}
	if _, err := h.Import(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	cost := fake.stats["idaho_power:homelab_rack_cost"]
	if len(cost) != 2 {
		t.Fatalf("device cost rows = %v, want 2 (zero-kWh hour kept, missing hour skipped)", cost)
	}
	if got := cost[t0.UnixMilli()]; !near(got, 0) {
		t.Errorf("zero-kWh hour cost = %v, want 0", got)
	}
	// Hour 2 starts with 500 kWh used: 300 kWh finish tier 1 (9.9332c) and 200
	// are tier 2 (10.4305c), averaging 10.13212c. With the 2.35% rider and the
	// 0.6336c per-kWh adjustments that is 11.00382482c, so 3 kWh cost $0.33011474.
	if got, want := cost[t0.Add(time.Hour).UnixMilli()], 0.33011474; !near(got, want) {
		t.Errorf("device cost total = %v, want %v", got, want)
	}
}

func TestImportDeviceErrorJoins(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	// Two devices: one has a cost statistic registered with the wrong unit, so
	// its import fails; the other is fine. The errors are joined.
	devs, err := parseDeviceCosts("sensor.a_cost=dev_a,sensor.b_cost=dev_b", h.source)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.withDevices(devs); err != nil {
		t.Fatal(err)
	}
	fake.units["idaho_power:dev_a_cost"] = "kWh" // wrong unit for a cost statistic
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)
	// Devices without source statistics are skipped, so give both some.
	fake.set("sensor.a_cost", t0, 1)
	fake.set("sensor.b_cost", t0, 1)
	_, err = h.Import(context.Background(), &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
	if err == nil || !strings.Contains(err.Error(), "dev_a") {
		t.Errorf("err = %v, want the dev_a failure", err)
	}
	if err != nil && strings.Contains(err.Error(), "dev_b") {
		t.Errorf("err = %v, dev_b should not have failed", err)
	}
	if len(fake.stats["idaho_power:dev_a_cost"]) != 0 {
		t.Errorf("dev_a imported despite the wrong unit: %v", fake.stats["idaho_power:dev_a_cost"])
	}
	// The failing device must not stop the other one from importing.
	if len(fake.stats["idaho_power:dev_b_cost"]) == 0 {
		t.Error("dev_b was not imported after dev_a failed")
	}
}

// setupVMDevice registers one VM-backed device and points the importer at vmURL,
// failing the test if either step is rejected.
func setupVMDevice(t *testing.T, h *haImporter, vmURL string) {
	t.Helper()
	devs, err := parseVMDevices("rack=sum(rack_watts)", h.source)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.withDevices(devs); err != nil {
		t.Fatal(err)
	}
	if err := h.withVM(vmURL); err != nil {
		t.Fatal(err)
	}
}

func TestImportVMEnergyErrors(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 7, 0, 0, 0, time.UTC)

	t.Run("VM_URL not set", func(t *testing.T) {
		_, srv := newFakeHA("tok")
		defer srv.Close()
		h := newCostImporter(t, srv)
		devs, err := parseVMDevices("rack=sum(rack_watts)", h.source)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.withDevices(devs); err != nil {
			t.Fatal(err)
		}
		// No withVM: h.vm is nil.
		_, err = h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
		if err == nil || !strings.Contains(err.Error(), "VM_URL is not set") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("wrong energy unit", func(t *testing.T) {
		fake, srv := newFakeHA("tok")
		defer srv.Close()
		_, vmSrv := newFakeVM()
		defer vmSrv.Close()
		h := newCostImporter(t, srv)
		setupVMDevice(t, h, vmSrv.URL)
		fake.units["idaho_power:rack_energy"] = "Wh" // wrong unit for an energy statistic
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
		if err == nil || !strings.Contains(err.Error(), "must be a kWh sum statistic") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("energy older than window", func(t *testing.T) {
		fake, srv := newFakeHA("tok")
		defer srv.Close()
		_, vmSrv := newFakeVM()
		defer vmSrv.Close()
		h := newCostImporter(t, srv)
		setupVMDevice(t, h, vmSrv.URL)
		fake.set("idaho_power:rack_energy", t0.AddDate(-6, 0, 0), 5)
		fake.units["idaho_power:rack_energy"] = "kWh"
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
		if err == nil || !strings.Contains(err.Error(), "statistics older than the fetched window") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("VM query error", func(t *testing.T) {
		_, srv := newFakeHA("tok")
		defer srv.Close()
		badVM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer badVM.Close()
		h := newCostImporter(t, srv)
		setupVMDevice(t, h, badVM.URL)
		h.now = func() time.Time { return t0.Add(5 * time.Hour) }
		_, err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
		if err == nil || !strings.Contains(err.Error(), "query VictoriaMetrics") {
			t.Errorf("err = %v", err)
		}
	})
}

// TestCommitContextCanceled cancels the context while Import is blocked reading
// the readback reply that confirms the newest hour. The fake never answers that
// query, so the cancel can only land in the verify step (not the import call),
// which must report it and stop instead of retrying.
func TestCommitContextCanceled(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fake.noCommit = true // accept the import but never store it
	fake.holdReadback = cancel
	h.readbackWait = time.Hour // would hang the test if the loop ignored ctx
	_, err := h.Import(ctx, &Usage{Readings: hours(time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC), 1)})
	if err == nil || !strings.Contains(err.Error(), "verify import") {
		t.Errorf("err = %v, want a verify import error", err)
	}
	if ctx.Err() == nil {
		t.Error("context was never canceled")
	}
	if fake.imports != 1 {
		t.Errorf("imports = %d, want 1", fake.imports)
	}
}

// ms is the epoch-millisecond key a statistic row is stored under.
func ms(t time.Time) int64 { return t.UnixMilli() }

func TestSumAtOrBefore(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		sums map[int64]float64
		t    time.Time
		want float64
	}{
		{"newest row at or before t", map[int64]float64{ms(t0): 1, ms(t0.Add(time.Hour)): 3, ms(t0.Add(2 * time.Hour)): 6}, t0.Add(time.Hour), 3},
		{"t between rows uses the earlier row", map[int64]float64{ms(t0): 1, ms(t0.Add(2 * time.Hour)): 6}, t0.Add(time.Hour), 1},
		{"no row at or before t", map[int64]float64{ms(t0.Add(2 * time.Hour)): 6}, t0, 0},
		{"empty", map[int64]float64{}, t0, 0},
	}
	for _, c := range cases {
		if got := sumAtOrBefore(c.sums, c.t); got != c.want {
			t.Errorf("%s: sumAtOrBefore = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestBuildStats(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	rs := hours(t0, 1, 2, 3) // t0, t0+1h, t0+2h
	cases := []struct {
		name      string
		readings  []Reading
		lastStart time.Time
		baseSum   float64
		want      [][2]any // {start, sum}
	}{
		{
			"appends hours after lastStart, continuing the total",
			rs, t0, 10,
			[][2]any{{t0.Add(time.Hour).Format(time.RFC3339), 12.0}, {t0.Add(2 * time.Hour).Format(time.RFC3339), 15.0}},
		},
		{
			"skips hours at or before lastStart",
			rs, t0.Add(2 * time.Hour), 20,
			[][2]any{},
		},
	}
	for _, c := range cases {
		got := buildStats(c.readings, c.lastStart, c.baseSum)
		if len(got) != len(c.want) {
			t.Errorf("%s: got %d rows %v, want %d", c.name, len(got), got, len(c.want))
			continue
		}
		for i, w := range c.want {
			if got[i].Start != w[0].(string) || got[i].Sum != w[1].(float64) {
				t.Errorf("%s: row %d = %v, want %v", c.name, i, got[i], w)
			}
		}
	}
}

func TestBackfillStats(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	t1, t2, t3 := t0.Add(time.Hour), t0.Add(2*time.Hour), t0.Add(3*time.Hour)
	cases := []struct {
		name         string
		anchor       float64
		firstMissing time.Time
		end          time.Time
		sums         map[int64]float64 // stored running totals
		inserted     map[int64]float64 // kWh of hours being added
		want         [][2]any          // {start, sum}
	}{
		{
			"contiguous backfill shifts the stored rows after it",
			3, t2, t3,
			map[int64]float64{ms(t0): 1, ms(t1): 3, ms(t3): 10},
			map[int64]float64{ms(t2): 4},
			[][2]any{{t2.Format(time.RFC3339), 7.0}, {t3.Format(time.RFC3339), 14.0}},
		},
		{
			"backfill of the first hour of the window",
			0, t0, t2,
			map[int64]float64{ms(t1): 5, ms(t2): 9},
			map[int64]float64{ms(t0): 2},
			[][2]any{{t0.Format(time.RFC3339), 2.0}, {t1.Format(time.RFC3339), 7.0}, {t2.Format(time.RFC3339), 11.0}},
		},
		{
			"several non-contiguous missing hours",
			0, t0, t3,
			map[int64]float64{ms(t1): 5, ms(t3): 12},
			map[int64]float64{ms(t0): 2, ms(t2): 3},
			[][2]any{{t0.Format(time.RFC3339), 2.0}, {t1.Format(time.RFC3339), 7.0}, {t2.Format(time.RFC3339), 10.0}, {t3.Format(time.RFC3339), 17.0}},
		},
		{
			"backfilled hour with zero kWh adds a row but shifts nothing",
			0, t0, t2,
			map[int64]float64{ms(t1): 5, ms(t2): 9},
			map[int64]float64{ms(t0): 0},
			[][2]any{{t0.Format(time.RFC3339), 0.0}, {t1.Format(time.RFC3339), 5.0}, {t2.Format(time.RFC3339), 9.0}},
		},
		{
			"hours in neither map are skipped and the total jumps over them",
			0, t0, t3,
			map[int64]float64{ms(t3): 12},
			map[int64]float64{ms(t0): 2},
			[][2]any{{t0.Format(time.RFC3339), 2.0}, {t3.Format(time.RFC3339), 14.0}},
		},
		{
			"backfill before the last stored row plus new hours after it",
			1, t1, t3,
			map[int64]float64{ms(t0): 1, ms(t2): 6},
			map[int64]float64{ms(t1): 2, ms(t3): 5},
			[][2]any{{t1.Format(time.RFC3339), 3.0}, {t2.Format(time.RFC3339), 8.0}, {t3.Format(time.RFC3339), 13.0}},
		},
	}
	for _, c := range cases {
		got := backfillStats(c.anchor, c.firstMissing, c.end, c.sums, c.inserted)
		if len(got) != len(c.want) {
			t.Errorf("%s: got %d rows %v, want %d", c.name, len(got), got, len(c.want))
			continue
		}
		for i, w := range c.want {
			if got[i].Start != w[0].(string) || got[i].Sum != w[1].(float64) {
				t.Errorf("%s: row %d = %v, want %v", c.name, i, got[i], w)
			}
		}
	}
}

// TestImportBackfillsLateHour is the regression scenario: Dec 11 and Dec 13 are
// already in Home Assistant with Dec 12 unpublished, so the stored total jumps
// over the gap. When Idaho Power fills in Dec 12, the late hours must be
// imported and the stored Dec 13 rows shifted, leaving a continuous running
// total. A repeat run must change nothing.
func TestImportBackfillsLateHour(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	d12, d13 := t0.Add(24*time.Hour), t0.Add(48*time.Hour)

	// Home Assistant already has Dec 11 and Dec 13, 1 kWh each hour. Dec 12 was
	// never published, so the total continued from Dec 11 (ending at 24) straight
	// on to Dec 13 (25..48).
	var readings []Reading
	var sum float64
	for i := 0; i < 24; i++ {
		sum++
		fake.set(defaultStatisticID, t0.Add(time.Duration(i)*time.Hour), sum)
	}
	for i := 0; i < 24; i++ {
		sum++
		fake.set(defaultStatisticID, d13.Add(time.Duration(i)*time.Hour), sum)
	}
	// The window now includes Dec 12 (1 kWh each), so all three days are
	// contiguous and readyPrefix holds nothing back.
	readings = append(readings, hours(t0, ones(24)...)...)
	readings = append(readings, hours(d12, ones(24)...)...)
	readings = append(readings, hours(d13, ones(24)...)...)

	n, err := h.Import(ctx, &Usage{Readings: readings})
	if err != nil {
		t.Fatal(err)
	}
	if n != 24 {
		t.Errorf("backfilled = %d, want 24", n)
	}

	// The running total is now the cumulative kWh of all 72 hours in order:
	// 1..72. Dec 11 is untouched, Dec 12 is inserted (25..48), Dec 13 is shifted
	// by +24 (49..72).
	got := fake.stats[defaultStatisticID]
	if len(got) != 72 {
		t.Fatalf("stored rows = %d, want 72", len(got))
	}
	for i := 0; i < 72; i++ {
		start := t0.Add(time.Duration(i) * time.Hour)
		if v, ok := got[start.UnixMilli()]; !ok || v != float64(i+1) {
			t.Fatalf("sum at %s = %v (present=%v), want %d", start.Format(time.RFC3339), v, ok, i+1)
		}
	}

	// A repeat run finds nothing missing and changes nothing.
	before := len(fake.starts)
	n, err = h.Import(ctx, &Usage{Readings: readings})
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("repeat backfilled = %d, want 0", n)
	}
	if len(fake.starts) != before {
		t.Errorf("repeat run made %d extra import calls", len(fake.starts)-before)
	}
	for i := 0; i < 72; i++ {
		start := t0.Add(time.Duration(i) * time.Hour)
		if v := fake.stats[defaultStatisticID][start.UnixMilli()]; v != float64(i+1) {
			t.Fatalf("repeat run changed sum at %s to %v, want %d", start.Format(time.RFC3339), v, i+1)
		}
	}
}

// TestImportBackfillsLateHourAndImportsNewerHours proves a backfill and newer
// hours are imported in the same pass. When a late hour arrives in a window
// that also contains hours newer than the statistic's last row, the rewrite
// extends to the newest reading, so the new hours are not skipped until the
// next poll.
//
// Home Assistant has 00:00 (1 kWh) and 02:00 (3 kWh); 01:00 was never
// published, so the total jumped 1 -> 3. The window also carries 03:00 (5 kWh),
// newer than the last stored hour. After the backfill the running total is
// 1, 3, 5, 10: 01:00 is inserted (1+2), 02:00 is shifted by +2 (3+2), and 03:00
// continues from 02:00 (5+5).
func TestImportBackfillsLateHourAndImportsNewerHours(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	t1, t2, t3 := t0.Add(time.Hour), t0.Add(2*time.Hour), t0.Add(3*time.Hour)

	fake.set(defaultStatisticID, t0, 1)
	fake.set(defaultStatisticID, t2, 3)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 1}, {Start: t1, KWh: 2}, {Start: t2, KWh: 1}, {Start: t3, KWh: 5}}}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("backfilled = %d, want 1", n)
	}

	got := fake.stats[defaultStatisticID]
	if len(got) != 4 {
		t.Fatalf("stored rows = %d, want 4: %v", len(got), got)
	}
	if got[t0.UnixMilli()] != 1 || got[t1.UnixMilli()] != 3 || got[t2.UnixMilli()] != 5 || got[t3.UnixMilli()] != 10 {
		t.Errorf("sums = %v, want 1/3/5/10", got)
	}
}

// TestImportBackfillAnchorsOnPredecessorOutsideLookback proves a backfill is
// anchored on the true predecessor even when that predecessor is older than the
// 48-hour lookback window, and that the history search picks the *newest*
// stored hour at or before the gap. Two stored hours (500 at Dec 1 00:00, 512
// at Dec 1 12:00) precede the gap and both fall outside the window, but the
// fetched window starts at Dec 5 (the late hour) with a newer stored row at
// Dec 5 01:00, so the bounded sums map has no hour before the gap. Anchoring on
// zero would write the backfilled hour as 1 and show a negative bar plus a
// compensating spike; anchoring on the oldest candidate would drop the 12 kWh
// between them. The importer must search back and anchor on 512.
func TestImportBackfillAnchorsOnPredecessorOutsideLookback(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	pre := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) // older predecessor, 96h before the late hour
	pre2 := pre.Add(12 * time.Hour)                     // Dec 1 12:00, the newest predecessor
	first := pre.Add(96 * time.Hour)                    // Dec 5 00:00, the late hour
	newer := first.Add(time.Hour)                       // Dec 5 01:00, already stored

	// Both predecessors are outside the 48h window; Dec 5 01:00 (513) is inside
	// it. The late Dec 5 00:00 hour has no row.
	fake.set(defaultStatisticID, pre, 500)
	fake.set(defaultStatisticID, pre2, 512)
	fake.set(defaultStatisticID, newer, 513)

	u := &Usage{Readings: []Reading{{Start: first, KWh: 1}, {Start: newer, KWh: 1}}}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("backfilled = %d, want 1", n)
	}

	// The backfilled hour anchors on 512, the newest predecessor, not 0 and not
	// the older 500: Dec 5 00:00 = 513 and the stored Dec 5 01:00 shifts by +1
	// to 514. Both predecessors are untouched.
	got := fake.stats[defaultStatisticID]
	if got[pre.UnixMilli()] != 500 {
		t.Errorf("older predecessor sum = %v, want 500 (unchanged)", got[pre.UnixMilli()])
	}
	if got[pre2.UnixMilli()] != 512 {
		t.Errorf("newest predecessor sum = %v, want 512 (unchanged)", got[pre2.UnixMilli()])
	}
	if got[first.UnixMilli()] != 513 {
		t.Errorf("backfilled hour sum = %v, want 513 (anchored on 512, not 0 or 500)", got[first.UnixMilli()])
	}
	if got[newer.UnixMilli()] != 514 {
		t.Errorf("newer hour sum = %v, want 514", got[newer.UnixMilli()])
	}
}

// TestImportFailsWhenAnchorQueryFails proves a failed anchor query fails the
// import instead of anchoring the rewrite at zero. The predecessor is outside
// the lookback window, so the fallback history query fires; when Home
// Assistant answers it with an error, the importer must not commit anything --
// a rewrite anchored on a swallowed error would restart the total at zero.
func TestImportFailsWhenAnchorQueryFails(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx := context.Background()
	pre := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) // predecessor, outside the window
	first := pre.Add(72 * time.Hour)                    // Dec 4 00:00, the late hour
	newer := first.Add(time.Hour)                       // Dec 4 01:00, already stored

	fake.set(defaultStatisticID, pre, 500)
	fake.set(defaultStatisticID, newer, 501)

	// The anchor's fallback history query starts 31 days back (predecessor-
	// Window), far earlier than the lastStat/statSums queries (48h back). Fail
	// only queries starting before mid-November, so the fallback is the one
	// that fails.
	fake.failBefore = time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)

	u := &Usage{Readings: []Reading{{Start: first, KWh: 1}, {Start: newer, KWh: 1}}}
	_, err := h.Import(ctx, u)
	if err == nil {
		t.Fatal("Import succeeded; want a predecessor read error")
	}
	if !strings.Contains(err.Error(), "predecessor") {
		t.Errorf("error = %v, want it to mention the predecessor read", err)
	}
	if fake.imports != 0 {
		t.Errorf("imports = %d, want 0 (nothing may commit when the anchor is unknown)", fake.imports)
	}
	// The stored statistic is untouched.
	got := fake.stats[defaultStatisticID]
	if got[pre.UnixMilli()] != 500 || got[newer.UnixMilli()] != 501 {
		t.Errorf("stored rows = %v, want 500/501 unchanged", got)
	}
	if _, ok := got[first.UnixMilli()]; ok {
		t.Error("the late hour was written despite the failed anchor query")
	}
}

// ones returns n 1.0 values.
func ones(n int) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = 1
	}
	return out
}

// TestImportCostBackfillRepricesTier proves a consumption backfill re-prices
// the cost statistic. Dec 11 10:00 uses 700 kWh and 12:00 uses 100 kWh, but
// 11:00 (200 kWh) was unpublished, so the month jumped from 700 to 800 kWh and
// 12:00 was priced in tier 1. When 11:00 arrives, the month-to-date at 12:00
// becomes 900 kWh, so 12:00 is re-priced in tier 2 and its row rewritten.
//
// Non-summer tier rates: 9.9332c (tier 1, to 800 kWh), 10.4305c (tier 2).
// Every kWh also carries 0.6336c of adjustments, and the tiered charge gets the
// 2.35% rider: cost = (tieredCents*1.0235 + kwh*0.6336)/100.
//
//	c0 = energyCost(0, 700)    = (700*9.9332*1.0235 + 700*0.6336)/100    = 75.6016114
//	c1 = energyCost(700, 200)  = (100*9.9332 + 100*10.4305)*1.0235/100 + 200*0.6336/100
//	                          = (2036.37*1.0235 + 126.72)/100           = 22.10944695
//	c2 = energyCost(900, 100)  = (100*10.4305*1.0235 + 100*0.6336)/100  = 11.30921675
//	seeded 12:00 (tier 1)      = c0 + energyCost(700, 100) = 75.6016114 + 10.8002302 = 86.4018416
//	after backfill: 11:00 = c0+c1 = 97.71105835, 12:00 = c0+c1+c2 = 109.0202751
func TestImportCostBackfillRepricesTier(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const costID = "idaho_power:grid_cost"

	// Home Assistant already has 10:00 (700 kWh) and 12:00 (100 kWh); 11:00 was
	// never published, so the consumption total jumped 700 -> 800 and the cost
	// total continued from the tier-1 price of 12:00.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t2, 800)
	fake.set(costID, t0, 75.6016114)
	fake.set(costID, t2, 86.4018416)
	fake.units[costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("backfilled = %d, want 1", n)
	}

	// Consumption: 11:00 inserted, 12:00 shifted by +200.
	cons := fake.stats[defaultStatisticID]
	if cons[t0.UnixMilli()] != 700 || cons[t1.UnixMilli()] != 900 || cons[t2.UnixMilli()] != 1000 {
		t.Errorf("consumption = %v, want 700/900/1000", cons)
	}
	// Cost: 11:00 priced and inserted, 12:00 re-priced in tier 2 and shifted.
	cost := fake.stats[costID]
	if !near(cost[t0.UnixMilli()], 75.6016114) {
		t.Errorf("10:00 cost = %v, want 75.6016114 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 97.71105835) {
		t.Errorf("11:00 cost = %v, want 97.71105835 (c0+c1)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 109.0202751) {
		t.Errorf("12:00 cost = %v, want 109.0202751 (c0+c1+c2, tier 2)", cost[t2.UnixMilli()])
	}
}

// TestImportCostBackfillAppendsWhenCostLags proves the cost statistic picks up
// the hours between itself and a consumption backfill when it trails the
// backfill. Same shape as TestImportCostBackfillRepricesTier, but the cost
// statistic only has 10:00: its 12:00 import failed, so its last row is before
// the backfilled 11:00. There are no rows to rewrite, so 11:00 and 12:00 are
// priced from the re-priced month and appended on top of the stored 10:00:
// 11:00 = 75.6016114 + 22.10944695 = 97.71105835,
// 12:00 = 97.71105835 + 11.30921675 = 109.0202751 (same hand-worked c1/c2 as
// the tier test above).
func TestImportCostBackfillAppendsWhenCostLags(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const costID = "idaho_power:grid_cost"

	// Home Assistant has 10:00 (700 kWh) and 12:00 (100 kWh) of consumption;
	// 11:00 was never published. The cost statistic only has 10:00.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t2, 800)
	fake.set(costID, t0, 75.6016114)
	fake.units[costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("backfilled = %d, want 1", n)
	}

	// Consumption: 11:00 inserted, 12:00 shifted by +200.
	cons := fake.stats[defaultStatisticID]
	if cons[t0.UnixMilli()] != 700 || cons[t1.UnixMilli()] != 900 || cons[t2.UnixMilli()] != 1000 {
		t.Errorf("consumption = %v, want 700/900/1000", cons)
	}
	// Cost: 11:00 and 12:00 appended at the re-priced cost on the stored 10:00.
	cost := fake.stats[costID]
	if !near(cost[t0.UnixMilli()], 75.6016114) {
		t.Errorf("10:00 cost = %v, want 75.6016114 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 97.71105835) {
		t.Errorf("11:00 cost = %v, want 97.71105835 (c0+c1)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 109.0202751) {
		t.Errorf("12:00 cost = %v, want 109.0202751 (c0+c1+c2, tier 2)", cost[t2.UnixMilli()])
	}
}

// TestImportCostRepairsAfterInterruptedReprice proves a failed cost re-pricing
// is recoverable. A previous run committed the consumption backfill (11:00 is
// present, the total is 700/900/1000) but its cost re-pricing failed, so the
// cost statistic still has only 10:00 and 12:00 and 12:00 carries the stale
// tier-1 total. This run sees no missing consumption row, so it must notice the
// cost statistic is missing the 11:00 row and re-price from there: 11:00 =
// 75.6016114+22.10944695 = 97.71105835, 12:00 = 97.71105835+11.30921675 =
// 109.0202751. Without the repair the append-only branch would skip 11:00 and
// leave the cost statistic permanently wrong.
func TestImportCostRepairsAfterInterruptedReprice(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const costID = "idaho_power:grid_cost"

	// Consumption is already backfilled (11:00 present). The cost statistic is
	// stale: it has 10:00 and 12:00 but not 11:00, and 12:00 is the old total.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set(costID, t0, 75.6016114)
	fake.set(costID, t2, 86.4018416)
	fake.units[costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0 (consumption already committed)", n)
	}

	// The cost statistic is repaired: 11:00 inserted and 12:00 re-priced.
	cost := fake.stats[costID]
	if !near(cost[t0.UnixMilli()], 75.6016114) {
		t.Errorf("10:00 cost = %v, want 75.6016114 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 97.71105835) {
		t.Errorf("11:00 cost = %v, want 97.71105835 (re-priced after the interrupted run)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 109.0202751) {
		t.Errorf("12:00 cost = %v, want 109.0202751 (re-priced, tier 2)", cost[t2.UnixMilli()])
	}
	// The consumption statistic is untouched: the repair must not re-import it.
	cons := fake.stats[defaultStatisticID]
	if cons[t0.UnixMilli()] != 700 || cons[t1.UnixMilli()] != 900 || cons[t2.UnixMilli()] != 1000 {
		t.Errorf("consumption = %v, want 700/900/1000 unchanged", cons)
	}
}

// TestImportCostAnchorsOnPredecessorOutsideLookback proves the cost re-pricing
// anchors on the true predecessor even when it is older than the 48-hour
// window. The cost statistic has 500 at Dec 9 00:00 -- before the window that
// starts at first-48h = Dec 9 10:00 -- then a hole until a stale 12:00 row.
// Consumption is already complete, so the repair path re-prices from the first
// fetched hour (10:00). Anchoring on the bounded map alone would find no
// predecessor and rewrite anchored at zero, dropping the stored 500; the
// importer must search back and anchor on it.
//
// Dollars (c0 = 75.6016114, c1 = 22.10944695, c2 = 11.30921675, as in
// TestImportCostBackfillRepricesTier): 10:00 = 500+c0 = 575.6016114,
// 11:00 = 575.6016114+c1 = 597.71105835, 12:00 = 597.71105835+c2 =
// 609.0202751. The Dec 9 row is untouched.
func TestImportCostAnchorsOnPredecessorOutsideLookback(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	pre := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC) // outside first-48h
	const costID = "idaho_power:grid_cost"

	// Consumption is complete: no backfill, the repair path must fire.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	// The cost statistic: 500 before the window, a stale 12:00 row inside it,
	// and nothing at 10:00 or 11:00.
	fake.set(costID, pre, 500)
	fake.set(costID, t2, 586.4018416)
	fake.units[costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0 (consumption already committed)", n)
	}

	cost := fake.stats[costID]
	if !near(cost[pre.UnixMilli()], 500) {
		t.Errorf("Dec 9 cost = %v, want 500 (unchanged)", cost[pre.UnixMilli()])
	}
	if !near(cost[t0.UnixMilli()], 575.6016114) {
		t.Errorf("10:00 cost = %v, want 575.6016114 (500+c0, anchored on the predecessor)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 597.71105835) {
		t.Errorf("11:00 cost = %v, want 597.71105835", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 609.0202751) {
		t.Errorf("12:00 cost = %v, want 609.0202751 (re-priced, tier 2)", cost[t2.UnixMilli()])
	}
}

// TestImportCostInSyncLeavesRowsUntouched proves the interrupted-repricing
// repair does not fire when the cost statistic is in sync. Consumption is
// complete and every fetched hour has a cost row, so the append-only branch
// must find nothing to price and commit nothing. The stored rows carry a 1000
// offset from history before the fetched window (1075.6016114 = 1000+c0,
// 1097.71105835 = 1000+c0+c1, 1109.0202751 = 1000+c0+c1+c2); a repair that
// fired anyway would re-price from the window start anchored at zero and drop
// the offset, so every row must come back unchanged.
func TestImportCostInSyncLeavesRowsUntouched(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newCostImporter(t, srv)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const costID = "idaho_power:grid_cost"

	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set(costID, t0, 1075.6016114)
	fake.set(costID, t1, 1097.71105835)
	fake.set(costID, t2, 1109.0202751)
	fake.units[costID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0", n)
	}

	cost := fake.stats[costID]
	if !near(cost[t0.UnixMilli()], 1075.6016114) {
		t.Errorf("10:00 cost = %v, want 1075.6016114 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 1097.71105835) {
		t.Errorf("11:00 cost = %v, want 1097.71105835 (unchanged)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 1109.0202751) {
		t.Errorf("12:00 cost = %v, want 1109.0202751 (unchanged)", cost[t2.UnixMilli()])
	}
	// The consumption statistic is untouched too.
	cons := fake.stats[defaultStatisticID]
	if cons[t0.UnixMilli()] != 700 || cons[t1.UnixMilli()] != 900 || cons[t2.UnixMilli()] != 1000 {
		t.Errorf("consumption = %v, want 700/900/1000 unchanged", cons)
	}
}

// TestImportDeviceCostRepairsAfterInterruptedReprice proves the repair of an
// interrupted repricing extends to device cost statistics. A previous run
// committed the consumption backfill but failed before either cost statistic
// committed: the house cost is missing 11:00 and the rack's cost has stale
// 11:00/12:00 rows (999). This run must re-price both from 11:00. The rack
// draws 1 kWh each hour, so with the rates from TestImportDeviceCostBackfill-
// Reprices: 11:00 = 0.108002302+0.11054723475 = 0.21854953675, 12:00 =
// 0.21854953675+0.1130921675 = 0.33164170425. Without the repair boundary
// reaching importDeviceCost, the rack's rows would keep 999 and drop its
// charge from every later total.
func TestImportDeviceCostRepairsAfterInterruptedReprice(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// Consumption is already backfilled (11:00 present). Both cost statistics
	// are stale: the house cost has no 11:00 row, the rack's has 999 rows for
	// 11:00 and 12:00 so a skipped hour cannot pass.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t2, 86.4018416)
	fake.units["idaho_power:grid_cost"] = "USD"
	fake.set(deviceCostID, t0, 0.108002302)
	fake.set(deviceCostID, t1, 999)
	fake.set(deviceCostID, t2, 999)
	fake.units[deviceCostID] = "USD"
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 2)
	fake.set("sensor.rack_energy", t2, 3)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0 (consumption already committed)", n)
	}

	house := fake.stats["idaho_power:grid_cost"]
	if !near(house[t1.UnixMilli()], 97.71105835) {
		t.Errorf("11:00 house cost = %v, want 97.71105835 (re-priced)", house[t1.UnixMilli()])
	}
	if !near(house[t2.UnixMilli()], 109.0202751) {
		t.Errorf("12:00 house cost = %v, want 109.0202751 (re-priced, tier 2)", house[t2.UnixMilli()])
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.21854953675) {
		t.Errorf("11:00 device cost = %v, want 0.21854953675 (re-priced from the repair boundary)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("12:00 device cost = %v, want 0.33164170425", cost[t2.UnixMilli()])
	}
}

// TestImportDeviceCostReconcilesStaleRows proves a device cost statistic is
// repaired even when the house cost is in sync: the retry half of an
// interrupted repricing where the house cost committed but the device commit
// failed, leaving the device's rows past the backfilled hour at the old tier
// prices. Consumption is complete and the house cost has no gap, so nothing
// else would revisit those rows. Reconciliation derives each hour's rate from
// the stored house cost -- (97.71105835-75.6016114)/200 = 0.11054723475 and
// (109.0202751-97.71105835)/100 = 0.1130921675 -- and re-prices the rack from
// 11:00: 0.108002302+0.11054723475 = 0.21854953675, then +0.1130921675 =
// 0.33164170425.
func TestImportDeviceCostReconcilesStaleRows(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// Consumption is complete and the house cost is in sync with it.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t1, 97.71105835)
	fake.set("idaho_power:grid_cost", t2, 109.0202751)
	fake.units["idaho_power:grid_cost"] = "USD"
	// The rack's cost rows from 11:00 are stale (a commit that failed after
	// the house commit landed); the rack's energy has all three hours.
	fake.set(deviceCostID, t0, 0.108002302)
	fake.set(deviceCostID, t1, 999)
	fake.set(deviceCostID, t2, 999)
	fake.units[deviceCostID] = "USD"
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 2)
	fake.set("sensor.rack_energy", t2, 3)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0 (consumption already committed)", n)
	}

	// The house cost is untouched; the rack is re-priced from 11:00.
	house := fake.stats["idaho_power:grid_cost"]
	if !near(house[t1.UnixMilli()], 97.71105835) || !near(house[t2.UnixMilli()], 109.0202751) {
		t.Errorf("house cost = %v, want 97.71105835/109.0202751 (untouched)", house)
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.21854953675) {
		t.Errorf("11:00 device cost = %v, want 0.21854953675 (reconciled from the stored house rates)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("12:00 device cost = %v, want 0.33164170425", cost[t2.UnixMilli()])
	}
}

// TestImportDeviceCostInSyncIsNotRewritten proves reconciliation does not fire
// on a healthy device: with consumption and the house cost complete and the
// rack's cost rows already matching the stored house rates, every span's stored
// growth equals the expected growth, so no boundary is found and the append
// branch has nothing after the rack's last row. The rack's rows must come back
// byte-identical -- a false positive here would rewrite correct history.
func TestImportDeviceCostInSyncIsNotRewritten(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set(defaultStatisticID, t2, 1000)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t1, 97.71105835)
	fake.set("idaho_power:grid_cost", t2, 109.0202751)
	fake.units["idaho_power:grid_cost"] = "USD"
	// The rack's cost rows already match the stored house rates: 11:00 =
	// 0.108002302+0.11054723475, 12:00 = +0.1130921675.
	fake.set(deviceCostID, t0, 0.108002302)
	fake.set(deviceCostID, t1, 0.21854953675)
	fake.set(deviceCostID, t2, 0.33164170425)
	fake.units[deviceCostID] = "USD"
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 2)
	fake.set("sensor.rack_energy", t2, 3)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0", n)
	}
	// Nothing may be committed: consumption, house cost and the rack are all in
	// sync, so a rewrite (even of identical values) would mean reconciliation
	// fired on a healthy device.
	if fake.imports != 0 {
		t.Errorf("imports = %d, want 0 (an in-sync device must not be rewritten)", fake.imports)
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.108002302) || !near(cost[t1.UnixMilli()], 0.21854953675) || !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("device cost = %v, want 0.108002302/0.21854953675/0.33164170425 (unchanged)", cost)
	}
}

// TestImportDeviceCostRateChangeIsNotStale proves reconciliation derives the
// rate from the STORED house cost, not the current pricing table. The stored
// house cost here (80.0 -> 100.0 over 200 kWh) charges (100-80)/200 = 0.10
// $/kWh at 11:00 -- deliberately NOT what the current table charges
// (energyCost(Dec,700,200)/200 = 22.10944695/200 = 0.11054723475), as after a
// rate change the stored rows age at the old rate. The rack draws 2 kWh at
// 11:00 and its cost rows 0.5 -> 0.7 match the stored rate (0.5 + 2*0.10 =
// 0.7), so the device is healthy and must not be re-priced. Deriving the rate
// from the current table would expect 2*0.11054723475 = 0.2210944695 != 0.2 and
// rewrite correct history; dropping the device-energy factor would compare the
// growth against a bare rate (0.10 != 0.2) and also rewrite. Both must leave
// imports at 0.
func TestImportDeviceCostRateChangeIsNotStale(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// Consumption is complete; the house cost is stored at the OLD rate.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 900)
	fake.set("idaho_power:grid_cost", t0, 80.0)
	fake.set("idaho_power:grid_cost", t1, 100.0)
	fake.units["idaho_power:grid_cost"] = "USD"
	// The rack draws 1 kWh by 10:00 and 2 more by 11:00; its cost rows match
	// the stored 0.10 $/kWh rate.
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 3)
	fake.set(deviceCostID, t0, 0.5)
	fake.set(deviceCostID, t1, 0.7)
	fake.units[deviceCostID] = "USD"

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0", n)
	}
	if fake.imports != 0 {
		t.Errorf("imports = %d, want 0 (a rate change must not look like staleness)", fake.imports)
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.5) || !near(cost[t1.UnixMilli()], 0.7) {
		t.Errorf("device cost = %v, want 0.5/0.7 (unchanged)", cost)
	}
}

// TestImportDeviceCostMonthFirstIsNotStale proves reconciliation skips the
// month's first hour, whose stored house charge includes the service charge.
// The house cost goes 10.0 (Nov 30 23:00) -> 36.1527302 (Dec 1 00:00) ->
// 46.9529604 (Dec 1 01:00); the Dec 1 00:00 jump is 10.8002302 of energy plus
// the 15*1.0235 = 15.3525 service charge. Device costs never carry the service
// charge, so the rack's rows (0.5 -> 0.608002302 -> 0.716004604 at 1 kWh/hour)
// are priced at the service-charge-free 10.8002302/100 = 0.108002302 and are
// healthy. Without the month-first skip the span rate would be
// (36.1527302-10.0)/100 = 0.261527302, the rack would look stale, and it would
// be re-priced -- to identical values here, so only imports == 0 catches it.
func TestImportDeviceCostMonthFirstIsNotStale(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	nov := time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)
	dec0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	dec1 := dec0.Add(time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// Consumption is complete for the two December hours; the house cost
	// carries the service charge on Dec 1 00:00.
	fake.set(defaultStatisticID, dec0, 100)
	fake.set(defaultStatisticID, dec1, 200)
	fake.set("idaho_power:grid_cost", nov, 10.0)
	fake.set("idaho_power:grid_cost", dec0, 36.1527302)
	fake.set("idaho_power:grid_cost", dec1, 46.9529604)
	fake.units["idaho_power:grid_cost"] = "USD"
	// The rack draws 1 kWh/hour; its cost rows match the service-charge-free
	// rate 0.108002302.
	fake.set("sensor.rack_energy", nov, 1)
	fake.set("sensor.rack_energy", dec0, 2)
	fake.set("sensor.rack_energy", dec1, 3)
	fake.set(deviceCostID, nov, 0.5)
	fake.set(deviceCostID, dec0, 0.608002302)
	fake.set(deviceCostID, dec1, 0.716004604)
	fake.units[deviceCostID] = "USD"

	u := &Usage{Readings: []Reading{{Start: dec0, KWh: 100}, {Start: dec1, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0", n)
	}
	if fake.imports != 0 {
		t.Errorf("imports = %d, want 0 (the service charge must not look like staleness)", fake.imports)
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[nov.UnixMilli()], 0.5) || !near(cost[dec0.UnixMilli()], 0.608002302) || !near(cost[dec1.UnixMilli()], 0.716004604) {
		t.Errorf("device cost = %v, want 0.5/0.608002302/0.716004604 (unchanged)", cost)
	}
}

// TestImportDeviceCostHouseGapIsNotStale proves reconciliation skips a span
// when the house cost has no row for an hour in it. The rack's cost rows are
// 0.5 (Dec 5 00:00) and 0.7 (Dec 5 03:00); consumption has every hour
// 00:00-03:00, but the house cost has only Nov 30 23:00 (10.0) and Dec 5 03:00
// (60.0) -- a gap at 00:00-02:00. A missing house row must not read as 0: the
// hour after the gap would price at (60-0)/100 = 0.6, the whole stored total
// over one hour, and the rack would look stale (expected 0+0+0.6 = 0.6 vs
// stored 0.2) and be re-priced. The scrape carries only 03:00 so the house
// cost's own gap does not trigger a house re-price first; the consumption
// statistic still has every hour so the span is compared hour by hour and the
// missing-house-row guard is what skips it. imports must stay 0.
func TestImportDeviceCostHouseGapIsNotStale(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	d0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	d1, d2, d3 := d0.Add(time.Hour), d0.Add(2*time.Hour), d0.Add(3*time.Hour)
	prev := time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// Consumption has every hour 00:00-03:00; the house cost has a gap there.
	fake.set(defaultStatisticID, d0, 100)
	fake.set(defaultStatisticID, d1, 200)
	fake.set(defaultStatisticID, d2, 300)
	fake.set(defaultStatisticID, d3, 400)
	fake.set("idaho_power:grid_cost", prev, 10.0)
	fake.set("idaho_power:grid_cost", d3, 60.0)
	fake.units["idaho_power:grid_cost"] = "USD"
	// The rack draws 1 kWh/hour; its cost has rows only at 00:00 and 03:00.
	fake.set("sensor.rack_energy", d0, 1)
	fake.set("sensor.rack_energy", d1, 2)
	fake.set("sensor.rack_energy", d2, 3)
	fake.set("sensor.rack_energy", d3, 4)
	fake.set(deviceCostID, d0, 0.5)
	fake.set(deviceCostID, d3, 0.7)
	fake.units[deviceCostID] = "USD"

	// Only 03:00 is fetched, so the house cost's gap is not repaired this run.
	u := &Usage{Readings: []Reading{{Start: d3, KWh: 100}}, Timezone: "UTC"}
	n, err := h.Import(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("backfilled = %d, want 0", n)
	}
	if fake.imports != 0 {
		t.Errorf("imports = %d, want 0 (a house-cost gap must skip the span, not re-price)", fake.imports)
	}
	cost := fake.stats[deviceCostID]
	if !near(cost[d0.UnixMilli()], 0.5) || !near(cost[d3.UnixMilli()], 0.7) {
		t.Errorf("device cost = %v, want 0.5/0.7 (unchanged)", cost)
	}
}

// TestImportDeviceCostBackfillReprices proves a consumption backfill re-prices
// a device's cost statistic too. The rack draws 1 kWh each hour; the house's
// blended rate for an hour is that hour's tiered cost per kWh, so when the
// backfilled 11:00 moves 12:00 into tier 2, the rack's 12:00 cost rises and its
// stored row is rewritten.
//
// Rates (house cost per kWh, from the tier math above):
//
//	rate(10:00) = c0/700 = 75.6016114/700               = 0.108002302
//	rate(11:00) = c1/200 = 22.10944695/200             = 0.11054723475
//	rate(12:00) = c2/100 = 11.30921675/100             = 0.1130921675
//
// Seeded (11:00 missing) the rack's 12:00 was priced at the tier-1 rate, the
// same as 10:00: 0.108002302 + 0.108002302 = 0.216004604. After the backfill:
// 11:00 = 0.21854953675, 12:00 = 0.33164170425.
func TestImportDeviceCostBackfillReprices(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// The house and the rack's cost statistics already have 10:00 and 12:00;
	// 11:00 was unpublished. The rack's own energy (1 kWh each hour) is metered
	// independently and already has all three hours.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t2, 800)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t2, 86.4018416)
	fake.units["idaho_power:grid_cost"] = "USD"
	fake.set(deviceCostID, t0, 0.108002302)
	fake.set(deviceCostID, t2, 0.216004604)
	fake.units[deviceCostID] = "USD"
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 2)
	fake.set("sensor.rack_energy", t2, 3)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 200}, {Start: t2, KWh: 100}}, Timezone: "UTC"}
	if _, err := h.Import(ctx, u); err != nil {
		t.Fatal(err)
	}

	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.21854953675) {
		t.Errorf("11:00 device cost = %v, want 0.21854953675", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.33164170425) {
		t.Errorf("12:00 device cost = %v, want 0.33164170425 (tier-2 rate)", cost[t2.UnixMilli()])
	}
}

// TestImportDeviceCostBackfillAppendsWhenDeviceLags proves a device whose cost
// statistic trails a consumption backfill gets every hour after its last row
// appended at the re-priced rates, not skipped. The rack's cost statistic only
// has 10:00 (its later imports failed), while the house has already imported
// 13:00. The backfill at 12:00 re-prices 11:00-13:00; because the device's last
// row (10:00) is before the backfill, those hours are appended at the new
// rates. Without the "device lags the backfill" branch the device would take the
// rewrite path, which skips every hour before the backfill, so 11:00 would
// never be written -- a permanent gap in the device's cost.
//
// Rates (house cost per kWh, from the tier math above):
//
//	rate(11:00) = energyCost(Dec,700,100)/100 = 10.8002302/100  = 0.108002302
//	rate(12:00) = energyCost(Dec,800,100)/100 = 11.30921675/100 = 0.1130921675
//	rate(13:00) = energyCost(Dec,900,100)/100 = 11.30921675/100 = 0.1130921675
//
// The rack draws 1 kWh each hour. Seeded (12:00 missing) the house total jumped
// 800 -> 900, so 12:00 and 13:00 price in tier 2. After the backfill the rack's
// cost is 11:00 = 0.108002302+0.108002302 = 0.216004604,
// 12:00 = 0.216004604+0.1130921675 = 0.3290967715,
// 13:00 = 0.3290967715+0.1130921675 = 0.442188939.
func TestImportDeviceCostBackfillAppendsWhenDeviceLags(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newDeviceImporter(t, srv, "sensor.rack_energy=homelab_rack")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t1, t2, t3 := t0.Add(time.Hour), t0.Add(2*time.Hour), t0.Add(3*time.Hour)
	const deviceCostID = "idaho_power:homelab_rack_cost"

	// The house has 10:00, 11:00 and 13:00; 12:00 was never published. The
	// house cost statistic has 10:00 and 13:00. The rack's own cost statistic
	// only has 10:00 -- its later imports failed -- so it trails the backfill.
	// The rack's energy (1 kWh each hour) has all four hours.
	fake.set(defaultStatisticID, t0, 700)
	fake.set(defaultStatisticID, t1, 800)
	fake.set(defaultStatisticID, t3, 900)
	fake.set("idaho_power:grid_cost", t0, 75.6016114)
	fake.set("idaho_power:grid_cost", t3, 86.4018416)
	fake.units["idaho_power:grid_cost"] = "USD"
	fake.set(deviceCostID, t0, 0.108002302)
	fake.units[deviceCostID] = "USD"
	fake.set("sensor.rack_energy", t0, 1)
	fake.set("sensor.rack_energy", t1, 2)
	fake.set("sensor.rack_energy", t2, 3)
	fake.set("sensor.rack_energy", t3, 4)

	u := &Usage{Readings: []Reading{{Start: t0, KWh: 700}, {Start: t1, KWh: 100}, {Start: t2, KWh: 100}, {Start: t3, KWh: 100}}, Timezone: "UTC"}
	if _, err := h.Import(ctx, u); err != nil {
		t.Fatal(err)
	}

	// Consumption: 12:00 inserted, 13:00 shifted by +100.
	cons := fake.stats[defaultStatisticID]
	if cons[t0.UnixMilli()] != 700 || cons[t1.UnixMilli()] != 800 || cons[t2.UnixMilli()] != 900 || cons[t3.UnixMilli()] != 1000 {
		t.Errorf("consumption = %v, want 700/800/900/1000", cons)
	}
	// Device cost: 11:00-13:00 appended at the re-priced rates on the stored
	// 10:00. The lagging branch must not skip 11:00.
	cost := fake.stats[deviceCostID]
	if !near(cost[t0.UnixMilli()], 0.108002302) {
		t.Errorf("10:00 device cost = %v, want 0.108002302 (unchanged)", cost[t0.UnixMilli()])
	}
	if !near(cost[t1.UnixMilli()], 0.216004604) {
		t.Errorf("11:00 device cost = %v, want 0.216004604 (appended at tier-1 rate)", cost[t1.UnixMilli()])
	}
	if !near(cost[t2.UnixMilli()], 0.3290967715) {
		t.Errorf("12:00 device cost = %v, want 0.3290967715", cost[t2.UnixMilli()])
	}
	if !near(cost[t3.UnixMilli()], 0.442188939) {
		t.Errorf("13:00 device cost = %v, want 0.442188939 (tier-2 rate)", cost[t3.UnixMilli()])
	}
}
