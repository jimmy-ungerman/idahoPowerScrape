package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	testUser  = "me@example.com"
	testPass  = "hunter2"
	testToken = "tok-en_123"
)

// portalOpts overrides individual usage-API endpoints of the fake portal, so
// tests can drive scrape()'s error paths without touching the login flow.
type portalOpts struct {
	pageParams http.HandlerFunc // /api/Page/GetPageParameters
	init       http.HandlerFunc // /api/ConsumptionV3/Init
	data       http.HandlerFunc // /api/ConsumptionV3/Data
}

// fakeIdahoPower serves the login, OIDC form_post, hand-off redirect and usage
// API on one host, mimicking the shape of the real flow.
func fakeIdahoPower(t *testing.T) *httptest.Server {
	return fakeIdahoPowerOpts(t, portalOpts{})
}

func fakeIdahoPowerOpts(t *testing.T, o portalOpts) *httptest.Server {
	t.Helper()
	loginPage := `<html><body><form method="post" action="/Account/Login?ReturnUrl=x">
		<input type="hidden" name="ReturnUrl" value="x">
		<input name="Username" type="text"><input name="Password" type="password">
		<input type="checkbox" name="RememberLogin" value="true">
		<input type="hidden" name="RememberLogin" value="false">
		<button type="submit" name="button" value="login">Sign in</button>
		<input type="hidden" name="__RequestVerificationToken" value="csrf1">
		</form></body></html>`
	mux := http.NewServeMux()
	mux.HandleFunc("/MyAccount/Usage", func(w http.ResponseWriter, r *http.Request) {
		if _, err := r.Cookie("sess"); err != nil {
			http.Redirect(w, r, "/Account/Login?ReturnUrl=x", http.StatusFound)
			return
		}
		http.Redirect(w, r, "/Page?enc=abc", http.StatusFound)
	})
	mux.HandleFunc("/Account/Login", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			fmt.Fprint(w, loginPage)
			return
		}
		r.ParseForm()
		if r.PostForm.Get("Username") != testUser || r.PostForm.Get("Password") != testPass ||
			r.PostForm.Get("__RequestVerificationToken") != "csrf1" || r.PostForm.Get("button") != "login" ||
			r.PostForm.Get("RememberLogin") != "false" {
			fmt.Fprint(w, loginPage)
			return
		}
		fmt.Fprint(w, `<html><body onload="document.forms[0].submit()"><form method="post" action="/signin-oidc">
			<input type="hidden" name="code" value="c0de"></form></body></html>`)
	})
	mux.HandleFunc("/signin-oidc", func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		if r.PostForm.Get("code") != "c0de" {
			http.Error(w, "bad code", http.StatusBadRequest)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "sess", Value: "1", Path: "/"})
		http.Redirect(w, r, "/MyAccount/", http.StatusFound)
	})
	mux.HandleFunc("/MyAccount/", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<html>home</html>") })
	mux.HandleFunc("/Page", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "<html>app</html>") })
	mux.HandleFunc("/api/Page/GetPageParameters", func(w http.ResponseWriter, r *http.Request) {
		if o.pageParams != nil {
			o.pageParams(w, r)
			return
		}
		if r.URL.Query().Get("enc") != "abc" {
			http.Error(w, "bad enc", http.StatusForbidden)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"Layout": map[string]string{"Parameters": testToken}})
	})
	wantParam := base64.StdEncoding.EncodeToString([]byte(testToken))
	mux.HandleFunc("/api/ConsumptionV3/Init", func(w http.ResponseWriter, r *http.Request) {
		if o.init != nil {
			o.init(w, r)
			return
		}
		if r.URL.Query().Get("parameters") != wantParam {
			http.Error(w, "bad token", http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, `{"IanaTimezone":"America/Denver",
			"Meters":[{"Id":"m","CollectionId":"1234","CommodityKey":"electric"}],
			"CommodityList":[{"Key":"electric","OldestDate":"2025-07-14T23:00:00+00:00","NewestDate":"2026-12-06T06:00:00+00:00",
			"NewestDateByResolution":{"60min":"2026-12-05T23:00:00"}}]}`)
	})
	mux.HandleFunc("/api/ConsumptionV3/Data", func(w http.ResponseWriter, r *http.Request) {
		if o.data != nil {
			o.data(w, r)
			return
		}
		q := r.URL.Query()
		if q.Get("parameters") != wantParam || q.Get("collectionId") != "1234" || q.Get("resolution") != "60min" ||
			q.Get("chartId") != "houravg" || q.Get("clientTimezone") != "MST" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		startMs, _ := strconv.ParseInt(q.Get("drilldownDate"), 10, 64)
		wantStart := time.UnixMilli(startMs).UTC().Format("2006-01-02T15:04:05.000Z")
		if q.Get("startDate") != wantStart {
			http.Error(w, "startDate mismatch", http.StatusBadRequest)
			return
		}
		isNewest := q.Get("startDate") == "2026-12-05T07:00:00.000Z"
		var ivs, vals []string
		for h := 0; h < 24; h++ {
			ivs = append(ivs, fmt.Sprintf(`{"EpochMs":%d}`, startMs+int64(h)*3600000))
			if isNewest && h >= 22 {
				vals = append(vals, "null")
			} else {
				vals = append(vals, "1.5")
			}
		}
		fmt.Fprintf(w, `{"IntervalLayout":{"ChartIntervals":[%s]},"AlignedSeriesData":{"forward/usage":[%s]},"Uom":"kwh"}`,
			strings.Join(ivs, ","), strings.Join(vals, ","))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestScrapeFullFlow(t *testing.T) {
	srv := fakeIdahoPower(t)
	old := usageURL
	usageURL = srv.URL + "/MyAccount/Usage"
	t.Cleanup(func() { usageURL = old })

	u, err := scrape(testUser, testPass, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Dec 4 has 24 readings; Dec 5 has 22 (last two hours not published yet).
	if len(u.Readings) != 46 {
		t.Fatalf("readings = %d, want 46", len(u.Readings))
	}
	if got, want := u.Readings[0].Start, time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("first start = %v, want %v", got, want)
	}
	if got, want := u.DataThrough, time.Date(2026, 12, 6, 5, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("data through = %v, want %v", got, want)
	}
	if u.Timezone != "America/Denver" {
		t.Errorf("timezone = %q", u.Timezone)
	}
	loc, _ := time.LoadLocation(u.Timezone)
	days := dailyTotals(u.Readings, loc)
	if len(days) != 2 || days[0].Date != "2026-12-04" || days[0].KWh != 36 || days[1].KWh != 33 {
		t.Errorf("daily totals = %+v", days)
	}
}

func TestScrapeWrongPassword(t *testing.T) {
	srv := fakeIdahoPower(t)
	old := usageURL
	usageURL = srv.URL + "/MyAccount/Usage"
	t.Cleanup(func() { usageURL = old })

	_, err := scrape(testUser, "wrong", 1)
	if err == nil || !strings.Contains(err.Error(), errLoginRequired.Error()) {
		t.Fatalf("err = %v, want login failure", err)
	}
}

func TestReadingsFromData(t *testing.T) {
	var d dataResponse
	body := `{"IntervalLayout":{"ChartIntervals":[{"EpochMs":0},{"EpochMs":3600000},{"EpochMs":7200000}]},
		"AlignedSeriesData":{"forward/usage":[1.0,null,2.5],"reverse/usage":[0.5,null,null]},"Uom":"kwh"}`
	if err := json.Unmarshal([]byte(body), &d); err != nil {
		t.Fatal(err)
	}
	rs, err := readingsFromData(&d)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 2 || rs[0].KWh != 1 || rs[0].ExportKWh == nil || *rs[0].ExportKWh != 0.5 || rs[1].KWh != 2.5 || rs[1].ExportKWh != nil {
		t.Errorf("readings = %+v", rs)
	}

	// A day Idaho Power has not published returns NoConsumption with no
	// intervals and no series. It must parse to zero readings, not an error:
	// that empty day is the gap a later backfill has to fill.
	var empty dataResponse
	if err := json.Unmarshal([]byte(`{"NoConsumption":true,"IntervalLayout":{"ChartIntervals":[]},"AlignedSeriesData":{},"Uom":"kwh"}`), &empty); err != nil {
		t.Fatal(err)
	}
	if rs, err := readingsFromData(&empty); err != nil || len(rs) != 0 {
		t.Errorf("unpublished day = %+v, %v, want zero readings and no error", rs, err)
	}

	d.Uom = "therms"
	if _, err := readingsFromData(&d); err == nil {
		t.Error("expected error for non-kWh unit")
	}
	d.Uom = "kwh"
	d.AlignedSeriesData["forward/usage"] = d.AlignedSeriesData["forward/usage"][:2]
	if _, err := readingsFromData(&d); err == nil {
		t.Error("expected error for length mismatch")
	}
}

func TestNextDelay(t *testing.T) {
	cases := map[int]time.Duration{0: pollInterval, 1: time.Minute, 2: 5 * time.Minute, 3: 15 * time.Minute, 4: pollInterval}
	for failures, want := range cases {
		if got := nextDelay(failures); got != want {
			t.Errorf("nextDelay(%d) = %v, want %v", failures, got, want)
		}
	}
}

// resetCache clears the package-level cache before and after a test that uses it.
func resetCache(t *testing.T) {
	t.Helper()
	clear := func() {
		cache.Lock()
		defer cache.Unlock()
		cache.data, cache.err, cache.updatedAt = nil, "", time.Time{}
		cache.importErr, cache.importedAt = "", time.Time{}
		cache.haThrough = time.Time{}
		cache.backfilledHours, cache.pendingBackfilled, cache.mtdStale = 0, 0, false
		cache.mtdKWh, cache.mtdMonth, cache.mtdAt = 0, "", time.Time{}
	}
	clear()
	t.Cleanup(clear)
}

func TestUsageEndpoint(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	call := func(path, auth string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string]any
		json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body
	}

	if code, _ := call("/usage", ""); code != http.StatusUnauthorized {
		t.Errorf("no token: %d", code)
	}
	if code, _ := call("/usage", "Bearer secret"); code != http.StatusServiceUnavailable {
		t.Errorf("before first scrape: %d", code)
	}
	if code, _ := call("/health/scrape", "Bearer secret"); code != http.StatusServiceUnavailable {
		t.Errorf("health before first scrape: %d", code)
	}

	refresh(func() (*Usage, error) {
		return &Usage{
			Readings:    []Reading{{Start: time.Date(2026, 12, 5, 7, 0, 0, 0, time.UTC), KWh: 2}, {Start: time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC), KWh: 3}},
			DataThrough: time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC),
			Timezone:    "America/Denver",
		}, nil
	})
	code, body := call("/usage", "Bearer secret")
	if code != http.StatusOK || body["total_kwh"] != 5.0 || body["stale"] != false {
		t.Errorf("after scrape: %d %v", code, body)
	}
	if code, _ := call("/health/scrape", "Bearer secret"); code != http.StatusOK {
		t.Errorf("health after scrape: %d", code)
	}

	refresh(func() (*Usage, error) { return nil, fmt.Errorf("boom") })
	code, body = call("/usage", "Bearer secret")
	if code != http.StatusOK || body["stale"] != true {
		t.Errorf("after failed scrape should serve stale data: %d %v", code, body)
	}
	if code, _ := call("/health/scrape", "Bearer secret"); code != http.StatusServiceUnavailable {
		t.Errorf("health after failure: %d", code)
	}
}

func TestTransportErrorOmitsQuery(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	addr := srv.URL
	srv.Close() // connections now fail at the transport layer

	client := &http.Client{Timeout: time.Second}
	_, _, err := get(client, addr+"/api/Page/GetPageParameters?enc=SECRET-HANDOFF&parameters=SECRET-TOKEN")
	if err == nil {
		t.Fatal("expected a transport error")
	}
	for _, secret := range []string{"SECRET-HANDOFF", "SECRET-TOKEN", "enc=", addr} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q leaks %q", err, secret)
		}
	}
	if !strings.Contains(err.Error(), "/api/Page/GetPageParameters") {
		t.Errorf("error %q lost the request path", err)
	}
}

// TestScrapeProviderErrors drives each failure point after a successful login:
// the usage-provider session, meter info, timezone, newest hour and daily data.
func TestScrapeProviderErrors(t *testing.T) {
	cases := []struct {
		name    string
		opts    portalOpts
		wantErr string
	}{
		{
			"no session parameters",
			portalOpts{pageParams: func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"Layout": map[string]string{"Parameters": ""}})
			}},
			"no session parameters",
		},
		{
			"page params status",
			portalOpts{pageParams: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "boom", http.StatusInternalServerError)
			}},
			"usage provider",
		},
		{
			"init status",
			portalOpts{init: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "boom", http.StatusInternalServerError)
			}},
			"usage provider init",
		},
		{
			"bad timezone",
			portalOpts{init: func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, `{"IanaTimezone":"Mars/Olympus_Monastery",
					"Meters":[{"CollectionId":"1234","CommodityKey":"electric"}],
					"CommodityList":[{"Key":"electric","NewestDateByResolution":{"60min":"2026-12-05T23:00:00"}}]}`)
			}},
			"timezone",
		},
		{
			"no newest date",
			portalOpts{init: func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, `{"IanaTimezone":"America/Denver",
					"Meters":[{"CollectionId":"1234","CommodityKey":"electric"}],
					"CommodityList":[{"Key":"electric","NewestDateByResolution":{}}]}`)
			}},
			"newest 60min date",
		},
		{
			"data status",
			portalOpts{data: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "boom", http.StatusInternalServerError)
			}},
			"hourly usage for",
		},
		{
			"no readings",
			portalOpts{data: func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, `{"IntervalLayout":{"ChartIntervals":[]},"AlignedSeriesData":{},"Uom":"kwh"}`)
			}},
			"no readings found",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := fakeIdahoPowerOpts(t, c.opts)
			withUsageURL(t, srv.URL+"/MyAccount/Usage")
			_, err := scrape(testUser, testPass, 1)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("err = %v, want %q", err, c.wantErr)
			}
		})
	}
}

func TestListenPort(t *testing.T) {
	t.Setenv("PORT", "")
	if got := listenPort(); got != "5124" {
		t.Errorf("default port = %q, want 5124", got)
	}
	t.Setenv("PORT", "8080")
	if got := listenPort(); got != "8080" {
		t.Errorf("PORT = %q, want 8080", got)
	}
}

func TestLookbackDays(t *testing.T) {
	cases := []struct {
		env  string
		want int
	}{
		{"", defaultLookbackDays},
		{"1", 1},
		{"7", 7},
		{"31", maxLookbackDays},
		{"0", defaultLookbackDays},
		{"32", defaultLookbackDays},
		{"-1", defaultLookbackDays},
		{"abc", defaultLookbackDays},
		{"10", 10},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("LOOKBACK_DAYS=%q", c.env), func(t *testing.T) {
			t.Setenv("LOOKBACK_DAYS", c.env)
			if got := lookbackDays(); got != c.want {
				t.Errorf("lookbackDays() = %d, want %d", got, c.want)
			}
		})
	}
}

func TestHealthEndpoint(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("content-type = %q", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ok" {
		t.Errorf("body = %v", body)
	}
}

func TestHealthcheck(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"ok"}`)
	}))
	defer ok.Close()
	if err := healthcheck(ok.URL); err != nil {
		t.Errorf("healthy: %v", err)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"status":"fail"}`)
	}))
	defer bad.Close()
	if err := healthcheck(bad.URL); err == nil {
		t.Error("expected a failure for a non-ok status")
	}

	nonJSON := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "not json")
	}))
	defer nonJSON.Close()
	if err := healthcheck(nonJSON.URL); err == nil {
		t.Error("expected a decode error for non-JSON")
	}

	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := dead.URL
	dead.Close()
	if err := healthcheck(url); err == nil {
		t.Error("expected a connection error")
	}
}

// TestPollRunsCycleAndStops verifies poll runs a cycle and returns once the
// context is done, without waiting out the delay.
func TestPollRunsCycleAndStops(t *testing.T) {
	resetCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, ok := range []bool{true, false} {
		calls := 0
		poll(ctx, func() bool { calls++; return ok })
		if calls != 1 {
			t.Errorf("cycle result %v: ran %d times, want 1", ok, calls)
		}
	}
}

func TestPollDelay(t *testing.T) {
	cases := []struct {
		name     string
		failures int
		age      time.Duration
		want     time.Duration
	}{
		{"fresh scrape waits a full interval", 0, 0, pollInterval},
		{"scrape one second old waits the rest of the interval", 0, time.Second, pollInterval - time.Second},
		{"retry reused a scrape 5h old", 0, 5 * time.Hour, time.Hour},
		{"one minute left", 0, pollInterval - time.Minute, time.Minute},
		{"less than the first retry delay left is raised to it", 0, pollInterval - time.Second, retryDelays[0]},
		{"scrape older than the interval waits the first retry delay", 0, pollInterval + time.Hour, retryDelays[0]},
		{"first failure", 1, 0, time.Minute},
		{"second failure", 2, 0, 5 * time.Minute},
		{"third failure", 3, 0, 15 * time.Minute},
		{"fourth failure falls back to the interval", 4, 0, pollInterval},
		{"failures ignore the age of the data", 1, 5 * time.Hour, time.Minute},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := pollDelay(c.failures, c.age); got != c.want {
				t.Errorf("pollDelay(%d, %v) = %v, want %v", c.failures, c.age, got, c.want)
			}
		})
	}
}

func TestAuthorizeRequiresToken(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/usage", nil)
	req.Header.Set("Authorization", "Bearer anything")
	usageHandler(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 when API_TOKEN is unset", rec.Code)
	}
	var body map[string]string
	json.NewDecoder(rec.Body).Decode(&body)
	if body["error"] != "api token is not configured" {
		t.Errorf("body = %v", body)
	}

	// The scrape health endpoint is gated by the same check.
	rec2 := httptest.NewRecorder()
	scrapeHealthHandler(rec2, httptest.NewRequest(http.MethodGet, "/health/scrape", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Errorf("/health/scrape status = %d, want 503 when API_TOKEN is unset", rec2.Code)
	}
}

func TestBearerToken(t *testing.T) {
	cases := []struct {
		header string
		want   string
		ok     bool
	}{
		{"Bearer tok-en_123", "tok-en_123", true},
		{"bearer tok", "tok", true},
		{"BEARER tok", "tok", true},
		{"Bearer ", "", false},
		{"Bearer a b", "", false},
		{"Basic tok", "", false},
		{"Bearer", "", false},
		{"", "", false},
		{"Bearertok", "", false},
	}
	for _, c := range cases {
		got, ok := bearerToken(c.header)
		if ok != c.ok || got != c.want {
			t.Errorf("bearerToken(%q) = %q, %v; want %q, %v", c.header, got, ok, c.want, c.ok)
		}
	}
}

func TestScrapeHealthStale(t *testing.T) {
	resetCache(t)
	t.Setenv("API_TOKEN", "secret")
	cache.Lock()
	cache.data = &Usage{Readings: hours(time.Now().UTC().Add(-7*time.Hour), 1), Timezone: "UTC"}
	cache.updatedAt = time.Now().Add(-7 * time.Hour) // older than scrapeFreshness (6h15m)
	cache.Unlock()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health/scrape", nil)
	req.Header.Set("Authorization", "Bearer secret")
	scrapeHealthHandler(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503 for stale data", rec.Code)
	}
	var body map[string]any
	json.NewDecoder(rec.Body).Decode(&body)
	if body["error"] != "scrape data is stale" {
		t.Errorf("body = %v", body)
	}
}

func TestCycleScrapeFailure(t *testing.T) {
	resetCache(t)
	// A failed scrape fails the cycle, even without an importer.
	if cycle(context.Background(), func() (*Usage, error) { return nil, errors.New("boom") }, nil) {
		t.Error("cycle should fail when the scrape fails")
	}
	// Without an importer a successful scrape succeeds.
	if !cycle(context.Background(), func() (*Usage, error) {
		return &Usage{Readings: hours(time.Now().UTC(), 1), Timezone: "UTC"}, nil
	}, nil) {
		t.Error("cycle without an importer should succeed")
	}
	// A canceled context fails the cycle after the scrape, before importing.
	_, srv := newFakeHA("tok")
	defer srv.Close()
	h := newTestImporter(t, srv, "tok")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if cycle(ctx, func() (*Usage, error) {
		return &Usage{Readings: hours(time.Now().UTC(), 1), Timezone: "UTC"}, nil
	}, h) {
		t.Error("cycle should fail on a canceled context")
	}
}

// TestRunOncePrintsUsageJSON exercises the "once" CLI path: it logs in to the
// fake portal, scrapes, and writes the usage as JSON.
func TestRunOncePrintsUsageJSON(t *testing.T) {
	srv := fakeIdahoPower(t)
	withUsageURL(t, srv.URL+"/MyAccount/Usage")

	var buf bytes.Buffer
	if err := runOnce(&buf, testUser, testPass, 2); err != nil {
		t.Fatal(err)
	}
	var u Usage
	if err := json.Unmarshal(buf.Bytes(), &u); err != nil {
		t.Fatalf("runOnce wrote %q: %v", buf.String(), err)
	}
	if len(u.Readings) != 46 {
		t.Errorf("readings = %d, want 46", len(u.Readings))
	}
	if u.Timezone != "America/Denver" {
		t.Errorf("timezone = %q", u.Timezone)
	}
}

func TestRunOnceScrapeError(t *testing.T) {
	srv := fakeIdahoPower(t)
	withUsageURL(t, srv.URL+"/MyAccount/Usage")
	var buf bytes.Buffer
	if err := runOnce(&buf, testUser, "wrong-password", 2); err == nil {
		t.Error("expected a login error")
	}
	if buf.Len() != 0 {
		t.Errorf("wrote %q despite the error", buf.String())
	}
}

func TestConfigureImporter(t *testing.T) {
	const ha = "http://127.0.0.1:8123"
	cases := []struct {
		name     string
		env      map[string]string
		days     int
		wantNil  bool
		wantDays int
		wantCost string
		wantDevs int
		wantVM   bool
		wantErr  string
	}{
		{name: "no HA_URL means no importer and days unchanged", days: 1, wantNil: true, wantDays: 1},
		{
			name: "default cost statistic", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t"},
			days: 7, wantDays: 7, wantCost: "idaho_power:grid_cost",
		},
		{
			name: "cost off", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_COST_STATISTIC_ID": "off"},
			days: 7, wantDays: 7, wantCost: "",
		},
		{
			name: "custom cost statistic", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_COST_STATISTIC_ID": "idaho_power:bill"},
			days: 7, wantDays: 7, wantCost: "idaho_power:bill",
		},
		{
			name: "lookback below the gap grace is raised to 5", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t"},
			days: 1, wantDays: 5, wantCost: "idaho_power:grid_cost",
		},
		{
			name: "lookback of exactly 5 is kept", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t"},
			days: 5, wantDays: 5, wantCost: "idaho_power:grid_cost",
		},
		{
			name: "lookback above the gap grace is kept", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t"},
			days: 31, wantDays: 31, wantCost: "idaho_power:grid_cost",
		},
		{
			name: "missing token", env: map[string]string{"HA_URL": ha},
			days: 7, wantErr: "HA_TOKEN",
		},
		{
			name: "cost statistic with another source", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_COST_STATISTIC_ID": "other:cost"},
			days: 7, wantErr: "same source",
		},
		{
			name: "cost statistic equal to the consumption statistic", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_COST_STATISTIC_ID": "idaho_power:grid_consumption"},
			days: 7, wantErr: "must differ",
		},
		{
			name: "device costs", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_DEVICE_COSTS": "sensor.rack_energy=rack"},
			days: 7, wantDays: 7, wantCost: "idaho_power:grid_cost", wantDevs: 1,
		},
		{
			name: "device costs need the house cost statistic", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "HA_COST_STATISTIC_ID": "off", "HA_DEVICE_COSTS": "sensor.rack_energy=rack"},
			days: 7, wantErr: "cost",
		},
		{
			name: "VM devices with VM_URL", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "VM_URL": "http://127.0.0.1:8428", "VM_DEVICES": "rack=sum(rack_watts)"},
			days: 7, wantDays: 7, wantCost: "idaho_power:grid_cost", wantDevs: 1, wantVM: true,
		},
		{
			name: "VM devices without VM_URL", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "VM_DEVICES": "rack=sum(rack_watts)"},
			days: 7, wantErr: "VM_DEVICES needs VM_URL",
		},
		{
			name: "VM_URL without VM devices is allowed", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "VM_URL": "http://127.0.0.1:8428"},
			days: 7, wantDays: 7, wantCost: "idaho_power:grid_cost", wantVM: true,
		},
		{
			name: "bad VM_URL", env: map[string]string{"HA_URL": ha, "HA_TOKEN": "t", "VM_URL": "ftp://x"},
			days: 7, wantErr: "VM_URL",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, k := range []string{"HA_URL", "HA_TOKEN", "HA_STATISTIC_ID", "HA_ALLOW_INSECURE", "HA_COST_STATISTIC_ID", "HA_DEVICE_COSTS", "VM_URL", "VM_DEVICES"} {
				t.Setenv(k, c.env[k])
			}
			h, days, err := configureImporter(c.days)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("err = %v, want %q", err, c.wantErr)
				}
				if h != nil {
					t.Errorf("importer returned alongside error %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.wantNil {
				if h != nil {
					t.Errorf("importer = %+v, want nil", h)
				}
			} else if h == nil {
				t.Fatal("importer is nil")
			} else {
				if h.costID != c.wantCost {
					t.Errorf("costID = %q, want %q", h.costID, c.wantCost)
				}
				if len(h.devices) != c.wantDevs {
					t.Errorf("devices = %d, want %d", len(h.devices), c.wantDevs)
				}
				if (h.vm != nil) != c.wantVM {
					t.Errorf("vm set = %v, want %v", h.vm != nil, c.wantVM)
				}
			}
			if days != c.wantDays {
				t.Errorf("days = %d, want %d", days, c.wantDays)
			}
		})
	}
}
