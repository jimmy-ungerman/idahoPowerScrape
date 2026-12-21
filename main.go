package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// Idaho Power publishes meter data about once a day, a few days behind, so
	// polling more often than this gains nothing.
	pollInterval    = 6 * time.Hour
	scrapeFreshness = pollInterval + 15*time.Minute

	defaultLookbackDays = 7
	maxLookbackDays     = 31
)

var cache struct {
	sync.RWMutex
	data      *Usage
	err       string
	updatedAt time.Time

	// importErr is the last Home Assistant import failure, "" if the last
	// import succeeded or import is disabled.
	importErr string
	// importedAt is when the last import succeeded.
	importedAt time.Time
	// haThrough is the end of the newest consumption hour confirmed in Home
	// Assistant, even if a later step of that import failed.
	haThrough time.Time

	// backfilledHours is how many hours the last successful import backfilled:
	// hours the utility published late that Home Assistant had no row for.
	backfilledHours int
	// pendingBackfilled holds hours backfilled by cycles that then failed.
	pendingBackfilled int

	// mtdKWh is the kWh stored in Home Assistant for mtdMonth ("2006-01") as of
	// mtdAt. Unset until the first successful import.
	mtdKWh   float64
	mtdMonth string
	mtdAt    time.Time
	// mtdStale is set when the latest month-to-date read failed.
	mtdStale bool
}

func listenPort() string {
	if p := os.Getenv("PORT"); p != "" {
		return p
	}
	return "5124"
}

func lookbackDays() int {
	if v := os.Getenv("LOOKBACK_DAYS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 && n <= maxLookbackDays {
			return n
		}
		log.Printf("ignoring LOOKBACK_DAYS=%q (want 1-%d)", v, maxLookbackDays)
	}
	return defaultLookbackDays
}

// retryDelays are the waits after consecutive failed scrapes, before falling
// back to pollInterval.
var retryDelays = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}

func nextDelay(failures int) time.Duration {
	if failures > 0 && failures <= len(retryDelays) {
		return retryDelays[failures-1]
	}
	return pollInterval
}

// pollDelay is the wait before the next cycle. After a success a retry may have
// reused an older scrape, so the wait shrinks to keep the poll cadence anchored
// to when the portal was last read, but never below the first retry delay.
func pollDelay(failures int, age time.Duration) time.Duration {
	delay := nextDelay(failures)
	if failures == 0 {
		if d := pollInterval - age; d < delay {
			delay = max(d, retryDelays[0])
		}
	}
	return delay
}

// refresh runs one scrape and records the result. It reports success.
func refresh(scrape func() (*Usage, error)) bool {
	u, err := scrape()
	cache.Lock()
	defer cache.Unlock()
	if err != nil {
		cache.err = err.Error()
		log.Printf("scrape failed: %v", err)
		return false
	}
	cache.data = u
	cache.err = ""
	cache.updatedAt = time.Now().UTC()
	log.Printf("cache updated: %d readings through %s", len(u.Readings), u.DataThrough.Format(time.RFC3339))
	return true
}

// cycle runs one scrape and, if configured, imports the result into Home
// Assistant. It reports whether both steps succeeded, so a failed import is
// retried on the short retry schedule rather than after a full poll interval.
// After a failed import the cached scrape is reused instead of hitting the
// portal again, as long as it is still fresh.
func cycle(ctx context.Context, scrape func() (*Usage, error), importer *haImporter) bool {
	cache.RLock()
	reuse := importer != nil && cache.importErr != "" && cache.err == "" &&
		cache.data != nil && time.Since(cache.updatedAt) < pollInterval
	cache.RUnlock()
	if !reuse && !refresh(scrape) {
		return false
	}
	if importer == nil {
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	cache.RLock()
	u := cache.data
	cache.RUnlock()

	ictx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	backfilled, err := importer.Import(ictx, u)
	var mtd float64
	var mtdMonth string
	var mtdErr error
	if err == nil {
		mtd, mtdMonth, mtdErr = importer.MonthToDate(ictx, u, time.Now())
	}

	cache.Lock()
	defer cache.Unlock()
	// Hours backfilled by an import that later failed are already stored, so the
	// retry won't count them again: hold them until a cycle succeeds.
	cache.pendingBackfilled += backfilled
	// Likewise the kWh hours are stored before a cost step can fail.
	cache.haThrough = importer.storedThrough
	if err != nil {
		cache.importErr = err.Error()
		// The import may have stored hours before failing, so the month total
		// can't be trusted until it is read again.
		cache.mtdStale = true
		log.Printf("home assistant import failed: %v", err)
		return false
	}
	cache.importErr = ""
	cache.importedAt = time.Now().UTC()
	cache.backfilledHours, cache.pendingBackfilled = cache.pendingBackfilled, 0
	// A month-to-date read failure doesn't fail the import: keep the previous
	// total and flag it as stale until a later poll refreshes it.
	cache.mtdStale = mtdErr != nil
	if mtdErr != nil {
		log.Printf("home assistant month-to-date read failed: %v", mtdErr)
	} else {
		cache.mtdKWh, cache.mtdMonth, cache.mtdAt = mtd, mtdMonth, cache.importedAt
	}
	return true
}

func poll(ctx context.Context, cycle func() bool) {
	failures := 0
	for {
		if cycle() {
			failures = 0
		} else {
			failures++
		}
		cache.RLock()
		age := time.Since(cache.updatedAt)
		cache.RUnlock()
		delay := pollDelay(failures, age)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// DailyTotal is one local calendar day's use.
type DailyTotal struct {
	Date string  `json:"date"`
	KWh  float64 `json:"kwh"`
}

// dailyTotals sums readings by local calendar day. Days with fewer than 24
// readings (the data is still arriving) are still reported.
func dailyTotals(rs []Reading, loc *time.Location) []DailyTotal {
	var out []DailyTotal
	for _, r := range rs {
		d := r.Start.In(loc).Format("2006-01-02")
		if n := len(out); n > 0 && out[n-1].Date == d {
			out[n-1].KWh += r.KWh
		} else {
			out = append(out, DailyTotal{Date: d, KWh: r.KWh})
		}
	}
	return out
}

func usageHandler(w http.ResponseWriter, r *http.Request) {
	if !authorize(w, r) {
		return
	}
	cache.RLock()
	defer cache.RUnlock()

	if cache.data == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": "data not yet available, please retry shortly"})
		return
	}
	var total float64
	for _, r := range cache.data.Readings {
		total += r.KWh
	}
	loc := time.UTC
	if l, err := time.LoadLocation(cache.data.Timezone); err == nil {
		loc = l
	}
	body := map[string]any{
		"readings":     cache.data.Readings,
		"daily":        dailyTotals(cache.data.Readings, loc),
		"total_kwh":    total,
		"data_through": cache.data.DataThrough,
		"timezone":     cache.data.Timezone,
		"updated_at":   cache.updatedAt,
		"stale":        cache.err != "" || time.Since(cache.updatedAt) > scrapeFreshness,
	}
	if cache.importErr != "" {
		body["ha_import_error"] = cache.importErr
	}
	if !cache.importedAt.IsZero() {
		body["ha_imported_at"] = cache.importedAt
		// Hours the last successful import backfilled: published late by the
		// utility, with no Home Assistant row until now.
		body["ha_backfilled_hours"] = cache.backfilledHours
	}
	if cache.mtdMonth != "" {
		// Where the month's tier stands, as stored in Home Assistant. Consumers
		// must ignore it once month_to_date_month is not the current month.
		body["month_to_date_kwh"] = cache.mtdKWh
		body["month_to_date_month"] = cache.mtdMonth
		// True when the latest read failed and the total is from an earlier one.
		body["month_to_date_stale"] = cache.mtdStale
	}
	json.NewEncoder(w).Encode(body)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func scrapeHealthHandler(w http.ResponseWriter, r *http.Request) {
	if !authorize(w, r) {
		return
	}
	cache.RLock()
	defer cache.RUnlock()

	if reason := scrapeUnhealthyReason(); reason != "" {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]any{"status": "fail", "error": reason, "updated_at": cache.updatedAt})
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"status": "ok", "updated_at": cache.updatedAt})
}

// scrapeUnhealthyReason reports why the latest scrape is not usable. Caller
// must hold cache.RLock.
func scrapeUnhealthyReason() string {
	if cache.err != "" {
		return cache.err
	}
	if cache.importErr != "" {
		return "home assistant import: " + cache.importErr
	}
	if cache.data == nil || len(cache.data.Readings) == 0 {
		return "no successful scrape"
	}
	if time.Since(cache.updatedAt) > scrapeFreshness {
		return "scrape data is stale"
	}
	return ""
}

func authorize(w http.ResponseWriter, r *http.Request) bool {
	w.Header().Set("Content-Type", "application/json")
	configured := os.Getenv("API_TOKEN")
	if configured == "" {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": "api token is not configured"})
		return false
	}
	got, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok || !tokenMatches(got, configured) {
		log.Printf("unauthorized %s %s from %s", r.Method, r.URL.Path, r.RemoteAddr)
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "unauthorized"})
		return false
	}
	return true
}

func bearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	token := header[len(prefix):]
	if token == "" || strings.Contains(token, " ") {
		return "", false
	}
	return token, true
}

func tokenMatches(got, want string) bool {
	sumGot := sha256.Sum256([]byte(got))
	sumWant := sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(sumGot[:], sumWant[:]) == 1
}

func healthcheck(url string) error {
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || body.Status != "ok" {
		return fmt.Errorf("status %d %q", resp.StatusCode, body.Status)
	}
	return nil
}

func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/usage", usageHandler)
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/health/scrape", scrapeHealthHandler)
	mux.HandleFunc("/metrics", metricsHandler)
	return mux
}

// runOnce scrapes once and writes the usage to w as indented JSON.
func runOnce(w io.Writer, username, password string, days int) error {
	u, err := scrape(username, password, days)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(u)
}

// configureImporter builds the Home Assistant importer from the environment. It
// returns a nil importer when HA_URL is unset. days is the scrape lookback; with
// an importer it is raised so readings held back behind a late hour stay in the
// fetched window until the gap fills or expires.
func configureImporter(days int) (*haImporter, int, error) {
	importer, err := newHAImporter(os.Getenv("HA_URL"), os.Getenv("HA_TOKEN"), os.Getenv("HA_STATISTIC_ID"), os.Getenv("HA_ALLOW_INSECURE") == "true")
	if err != nil || importer == nil {
		return nil, days, err
	}
	if min := int(gapGrace/(24*time.Hour)) + 2; days < min {
		days = min
	}
	costID := os.Getenv("HA_COST_STATISTIC_ID")
	switch costID {
	case "":
		costID = importer.source + ":grid_cost"
	case "off":
		costID = ""
	}
	if err := importer.withCost(costID); err != nil {
		return nil, days, err
	}
	devs, err := parseDeviceCosts(os.Getenv("HA_DEVICE_COSTS"), importer.source)
	if err == nil {
		err = importer.withDevices(devs)
	}
	if err == nil {
		err = importer.withVM(os.Getenv("VM_URL"))
	}
	if err == nil {
		var vmDevs []deviceCost
		if vmDevs, err = parseVMDevices(os.Getenv("VM_DEVICES"), importer.source); err == nil {
			if len(vmDevs) > 0 && importer.vm == nil {
				err = errors.New("VM_DEVICES needs VM_URL")
			} else {
				err = importer.withDevices(vmDevs)
			}
		}
	}
	if err != nil {
		return nil, days, err
	}
	return importer, days, nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "health" {
		if err := healthcheck("http://127.0.0.1:" + listenPort() + "/health"); err != nil {
			log.Printf("health check: %v", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	username := os.Getenv("IDAHO_POWER_USERNAME")
	password := os.Getenv("IDAHO_POWER_PASSWORD")
	if len(os.Args) > 1 && os.Args[1] == "once" {
		// One-off scrape printed as JSON, for trying credentials without the server.
		if err := runOnce(os.Stdout, username, password, lookbackDays()); err != nil {
			log.Fatal(err)
		}
		return
	}
	if os.Getenv("API_TOKEN") == "" {
		log.Println("API_TOKEN is unset; usage routes will reject requests")
	}
	if username == "" || password == "" {
		log.Println("IDAHO_POWER_USERNAME or IDAHO_POWER_PASSWORD is unset; scrapes will fail to log in")
	}
	importer, days, err := configureImporter(lookbackDays())
	if err != nil {
		log.Fatal(err)
	}
	if importer == nil {
		log.Println("HA_URL is unset; not importing into Home Assistant")
	} else {
		log.Printf("importing into Home Assistant as %s (cost: %q, %d devices)", importer.statisticID, importer.costID, len(importer.devices))
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go poll(ctx, func() bool {
		return cycle(ctx, func() (*Usage, error) { return scrape(username, password, days) }, importer)
	})

	srv := &http.Server{
		Addr:              ":" + listenPort(),
		Handler:           newMux(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	log.Println("Listening on :" + listenPort())
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-shutdownDone
	log.Println("Shut down")
}
