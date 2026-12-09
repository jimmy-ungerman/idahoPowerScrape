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
	mu       sync.Mutex
	token    string
	stats    map[string]map[int64]float64 // statistic_id -> start ms -> sum
	metadata []map[string]any             // metadata of each import call
	imports  int
}

func newFakeHA(token string) (*fakeHA, *httptest.Server) {
	f := &fakeHA{token: token, stats: map[string]map[int64]float64{}}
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
				rows = append(rows, map[string]any{"start": s, "end": s + 3600000, "sum": f.stats[sid][s]})
			}
			_ = period
			reply(map[string]any{sid: rows})
		case "recorder/import_statistics":
			md := msg["metadata"].(map[string]any)
			f.metadata = append(f.metadata, md)
			f.imports++
			sid := md["statistic_id"].(string)
			for _, it := range msg["stats"].([]any) {
				row := it.(map[string]any)
				start, _ := time.Parse(time.RFC3339, row["start"].(string))
				if f.stats[sid] == nil {
					f.stats[sid] = map[int64]float64{}
				}
				f.stats[sid][start.UnixMilli()] = row["sum"].(float64)
			}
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
	h, err := newHAImporter(srv.URL, token, "")
	if err != nil || h == nil {
		t.Fatalf("newHAImporter: %v %v", h, err)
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
	if h, err := newHAImporter("", "", ""); h != nil || err != nil {
		t.Errorf("empty URL should disable import: %v %v", h, err)
	}
	for name, args := range map[string][3]string{
		"missing token":  {"http://ha:8123", "", ""},
		"bad scheme":     {"ha:8123", "t", ""},
		"entity-style":   {"http://ha:8123", "t", "sensor.idaho"},
		"uppercase id":   {"http://ha:8123", "t", "Idaho:Power"},
		"no source part": {"http://ha:8123", "t", "idaho"},
	} {
		if _, err := newHAImporter(args[0], args[1], args[2]); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	h, err := newHAImporter("https://ha.example.com/", "t", "my_src:usage")
	if err != nil || h.wsURL != "wss://ha.example.com/api/websocket" || h.source != "my_src" {
		t.Errorf("got %+v, %v", h, err)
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

	if cycle(okScrape, h) {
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
	cache.RLock()
	reason := scrapeUnhealthyReason()
	cache.RUnlock()
	if !strings.Contains(reason, "home assistant import") {
		t.Errorf("health reason = %q", reason)
	}

	// With the right token the next cycle clears the error.
	h2 := newTestImporter(t, srv, "right")
	if !cycle(okScrape, h2) {
		t.Fatal("cycle should succeed")
	}
	cache.RLock()
	defer cache.RUnlock()
	if cache.importErr != "" || cache.importedAt.IsZero() {
		t.Errorf("import state not cleared: %q %v", cache.importErr, cache.importedAt)
	}
}
