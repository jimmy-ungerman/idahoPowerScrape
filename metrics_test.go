package main

import (
	"errors"
	"fmt"
	"net/http/httptest"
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
