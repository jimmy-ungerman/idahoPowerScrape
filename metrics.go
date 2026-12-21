package main

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// metricsHandler serves Prometheus text-format metrics about the scrape and
// import. It is unauthenticated like /health: it exposes only success flags, timestamps
// and the month-to-date total, never hourly readings or error text.
func metricsHandler(w http.ResponseWriter, r *http.Request) {
	cache.RLock()
	scrapeOK := cache.err == "" && cache.data != nil && len(cache.data.Readings) > 0
	importOK := cache.importErr == ""
	updatedAt, importedAt := cache.updatedAt, cache.importedAt
	mtd, mtdMonth := cache.mtdKWh, cache.mtdMonth
	backfilled := cache.backfilledHours > 0 || cache.pendingBackfilled > 0
	mtdOK := !cache.mtdStale
	haThrough := cache.haThrough
	var dataThrough time.Time
	if cache.data != nil {
		dataThrough = cache.data.DataThrough
	}
	cache.RUnlock()

	var b strings.Builder
	gauge := func(name, help string, v float64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, help, name, name, v)
	}
	flag := func(ok bool) float64 {
		if ok {
			return 1
		}
		return 0
	}
	ts := func(t time.Time) float64 {
		if t.IsZero() {
			return 0
		}
		return float64(t.Unix())
	}
	gauge("idahopowerscrape_scrape_ok", "1 if the latest scrape of Idaho Power succeeded, 0 if it failed or has not run yet.", flag(scrapeOK))
	gauge("idahopowerscrape_import_ok", "0 if the latest Home Assistant import failed, otherwise 1 (also when the import is disabled).", flag(importOK))
	gauge("idahopowerscrape_last_scrape_success_timestamp_seconds", "Unix time of the last successful scrape, 0 if none yet.", ts(updatedAt))
	gauge("idahopowerscrape_last_import_success_timestamp_seconds", "Unix time of the last successful Home Assistant import, 0 if none yet.", ts(importedAt))
	gauge("idahopowerscrape_data_through_timestamp_seconds", "Unix time the newest published meter hour ends, 0 if none yet.", ts(dataThrough))
	gauge("idahopowerscrape_ha_data_through_timestamp_seconds", "Unix time the newest hour stored in Home Assistant ends, 0 until an import has reached it.", ts(haThrough))
	gauge("idahopowerscrape_backfill_detected", "1 if the last successful Home Assistant import, or one still being retried, filled in hours the utility published late, otherwise 0.", flag(backfilled))
	gauge("idahopowerscrape_month_to_date_ok", "0 if the latest month-to-date read failed and the month total is from an earlier import, otherwise 1.", flag(mtdOK))

	if mtdMonth != "" {
		fmt.Fprintf(&b, "# HELP idahopowerscrape_month_to_date_kwh kWh used so far in the month, as stored in Home Assistant.\n# TYPE idahopowerscrape_month_to_date_kwh gauge\nidahopowerscrape_month_to_date_kwh{month=%q} %g\n", mtdMonth, mtd)
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprint(w, b.String())
}
