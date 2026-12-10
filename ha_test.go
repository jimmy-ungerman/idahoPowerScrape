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
	if err := h.Import(ctx, &Usage{Readings: hours(t0, 1, 2, 3)}); err != nil {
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
	if err := h.Import(ctx, &Usage{Readings: hours(t0.Add(time.Hour), 2, 3, 4, 5)}); err != nil {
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
	if err := h.Import(ctx, &Usage{Readings: hours(t0.Add(time.Hour), 2, 3, 4, 5)}); err != nil {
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

	err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1, 2)})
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
	if err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1, 2)}); err != nil {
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
	err := h.Import(context.Background(), &Usage{Readings: hours(time.Now().UTC().Truncate(time.Hour), 1)})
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
	if err := h.Import(context.Background(), &Usage{Readings: hours(time.Now().UTC().Truncate(time.Hour), 1)}); err == nil {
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
	if err := h.Import(context.Background(), &Usage{Readings: shuffled}); err != nil {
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
	if err := h.Import(context.Background(), &Usage{Readings: bad}); err == nil {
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
	if err := h.Import(context.Background(), &Usage{Readings: []Reading{rs[0], rs[2]}}); err != nil {
		t.Fatal(err)
	}
	if got := fake.stats[defaultStatisticID]; len(got) != 1 {
		t.Fatalf("after first poll: %v", got)
	}
	// Second poll: the hour arrives and all three count exactly once.
	if err := h.Import(context.Background(), &Usage{Readings: rs}); err != nil {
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
	err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1)})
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
	err := h.Import(context.Background(), &Usage{Readings: hours(t0, 1)})
	if err == nil || !strings.Contains(err.Error(), "HA_STATISTIC_ID") || fake.imports != 0 {
		t.Fatalf("err = %v, imports = %d", err, fake.imports)
	}
}

func TestImportFailsWhenNotCommitted(t *testing.T) {
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	fake.noCommit = true
	err := h.Import(context.Background(), &Usage{Readings: hours(time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC), 1)})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 1)})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 1)})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "America/Denver"})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "America/Denver"})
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
		if err := h.Import(ctx, &Usage{}); err != nil {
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 1), Timezone: "Mars/Olympus_Monastery"})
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
	if err := h.Import(context.Background(), u); err != nil {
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
	err = h.Import(context.Background(), &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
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
		err = h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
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
		err := h.Import(ctx, &Usage{Readings: hours(t0, 500), Timezone: "America/Boise"})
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
	err := h.Import(ctx, &Usage{Readings: hours(time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC), 1)})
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
