package main

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func metricsBody(t *testing.T) string {
	t.Helper()
	rec := httptest.NewRecorder()
	newMux().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status %d", rec.Code)
	}
	return rec.Body.String()
}

// metricValue returns the value of an unlabelled gauge in /metrics.
func metricValue(t *testing.T, name string) float64 {
	t.Helper()
	body := metricsBody(t)
	for _, line := range strings.Split(body, "\n") {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	t.Fatalf("no %s in:\n%s", name, body)
	return 0
}

// TestMetricsScrapeAheadOfHomeAssistant drives the two gauges the missing-data
// alert compares through whole cycles: they differ only while the scrape has an
// hour Home Assistant doesn't, whichever step of the import failed.
func TestMetricsScrapeAheadOfHomeAssistant(t *testing.T) {
	const scraped = "idahopowerscrape_data_through_timestamp_seconds"
	const stored = "idahopowerscrape_ha_data_through_timestamp_seconds"
	resetCache(t)
	fake, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	t0 := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	at := func(h int) float64 { return float64(t0.Add(time.Duration(h) * time.Hour).Unix()) }
	check := func(when string, wantScraped, wantStored float64) {
		t.Helper()
		if got := metricValue(t, scraped); got != wantScraped {
			t.Errorf("%s: scraped through = %v, want %v", when, got, wantScraped)
		}
		if got := metricValue(t, stored); got != wantStored {
			t.Errorf("%s: stored through = %v, want %v", when, got, wantStored)
		}
	}
	run := func(rs []Reading) bool {
		// A failed import would otherwise reuse the previous scrape.
		cache.Lock()
		cache.importErr = ""
		cache.Unlock()
		return cycle(context.Background(), func() (*Usage, error) {
			return &Usage{Readings: rs, DataThrough: rs[len(rs)-1].Start.Add(time.Hour), Timezone: "UTC"}, nil
		}, h)
	}
	check("before the first scrape", 0, 0)

	rs := hours(t0, 1, 2, 3, 4, 5)
	// 01:00 is unpublished, so 02:00 is held back.
	if !run([]Reading{rs[0], rs[2]}) {
		t.Fatal("cycle with a gap failed")
	}
	check("with a gap", at(3), at(1))

	if !run(rs[:3]) {
		t.Fatal("cycle after the gap filled failed")
	}
	check("caught up", at(3), at(3))

	// Nothing new to import still reports what is stored.
	if !run(rs[:3]) {
		t.Fatal("cycle with nothing new failed")
	}
	check("nothing new", at(3), at(3))

	// Home Assistant already holds an hour newer than this scrape returned.
	fake.set(defaultStatisticID, t0.Add(4*time.Hour), 20)
	if !run(rs[:3]) {
		t.Fatal("cycle with a newer stored hour failed")
	}
	check("stored ahead of the scrape", at(3), at(5))
	delete(fake.stats[defaultStatisticID], t0.Add(4*time.Hour).UnixMilli())
	if !run(rs[:3]) {
		t.Fatal("cycle after removing the newer hour failed")
	}

	// Accepted but never committed: the hour must not be reported as stored.
	fake.noCommit = true
	if run(rs[:4]) {
		t.Fatal("cycle should fail when Home Assistant doesn't commit")
	}
	check("not committed", at(4), at(3))
	fake.noCommit = false

	// The kWh are stored before the cost step fails, so nothing is missing.
	h.costID = defaultCostStatisticID
	fake.units[defaultCostStatisticID] = "kWh" // must be USD
	if run(rs[:4]) {
		t.Fatal("cycle should fail when the cost statistic has the wrong unit")
	}
	if got := fake.stats[defaultStatisticID][t0.Add(3*time.Hour).UnixMilli()]; got != 10 {
		t.Fatalf("03:00 total = %v, want 10 (1+2+3+4)", got)
	}
	check("cost failed", at(4), at(4))

	srv.Close()
	if run(rs) {
		t.Fatal("cycle should fail with Home Assistant down")
	}
	check("unreachable", at(5), at(4))
}

func TestMetrics(t *testing.T) {
	cache.Lock()
	cache.data, cache.err, cache.importErr = nil, "", ""
	cache.updatedAt, cache.importedAt = time.Time{}, time.Time{}
	cache.backfilledHours = 0
	cache.Unlock()
	body := metricsBody(t)
	if !strings.Contains(body, "idahopowerscrape_scrape_ok 0\n") {
		t.Errorf("before first scrape:\n%s", body)
	}
	if !strings.Contains(body, "idahopowerscrape_backfill_detected 0\n") {
		t.Errorf("backfill flag should default to 0:\n%s", body)
	}

	through := time.Date(2026, 12, 6, 7, 0, 0, 0, time.UTC)
	cache.Lock()
	cache.data = &Usage{Readings: hours(through.Add(-time.Hour), 1), DataThrough: through}
	cache.mtdKWh, cache.mtdMonth = 123.5, "2026-12"
	cache.updatedAt = time.Unix(1000, 0)
	cache.importedAt = time.Unix(2000, 0)
	cache.backfilledHours = 24
	cache.Unlock()
	body = metricsBody(t)
	for _, want := range []string{
		"idahopowerscrape_scrape_ok 1\n",
		"idahopowerscrape_import_ok 1\n",
		"idahopowerscrape_month_to_date_ok 1\n",
		"idahopowerscrape_month_to_date_kwh{month=\"2026-12\"} 123.5\n",
		"idahopowerscrape_last_scrape_success_timestamp_seconds 1000\n",
		"idahopowerscrape_last_import_success_timestamp_seconds 2000\n",
		"idahopowerscrape_backfill_detected 1\n",
		fmt.Sprintf("idahopowerscrape_data_through_timestamp_seconds %g\n", float64(through.Unix())),
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}

	cache.Lock()
	cache.err = "login failed"
	cache.importErr = errors.New("ha down").Error()
	cache.Unlock()
	body = metricsBody(t)
	if !strings.Contains(body, "idahopowerscrape_scrape_ok 0\n") || !strings.Contains(body, "idahopowerscrape_import_ok 0\n") {
		t.Errorf("failures not reported:\n%s", body)
	}
	if strings.Contains(body, "login failed") || strings.Contains(body, "ha down") {
		t.Errorf("error text leaked into metrics:\n%s", body)
	}
	cache.Lock()
	cache.data, cache.err, cache.importErr = nil, "", ""
	cache.mtdKWh, cache.mtdMonth = 0, ""
	cache.backfilledHours = 0
	cache.Unlock()
}
