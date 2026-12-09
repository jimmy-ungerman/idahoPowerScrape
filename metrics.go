package main

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// metricsHandler serves Prometheus text-format metrics about the scrape and
// import. It is unauthenticated like /health: it exposes only success flags and
// timestamps, never usage or error text.
func metricsHandler(w http.ResponseWriter, r *http.Request) {
	cache.RLock()
	scrapeOK := cache.err == "" && cache.data != nil && len(cache.data.Readings) > 0
	importOK := cache.importErr == ""
	updatedAt, importedAt := cache.updatedAt, cache.importedAt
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

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprint(w, b.String())
}
