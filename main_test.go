package main

import (
	"encoding/base64"
	"encoding/json"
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

// fakeIdahoPower serves the login, OIDC form_post, hand-off redirect and usage
// API on one host, mimicking the shape of the real flow.
func fakeIdahoPower(t *testing.T) *httptest.Server {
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
		if r.URL.Query().Get("enc") != "abc" {
			http.Error(w, "bad enc", http.StatusForbidden)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"Layout": map[string]string{"Parameters": testToken}})
	})
	wantParam := base64.StdEncoding.EncodeToString([]byte(testToken))
	mux.HandleFunc("/api/ConsumptionV3/Init", func(w http.ResponseWriter, r *http.Request) {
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
