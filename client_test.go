package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestNewClient(t *testing.T) {
	c, err := newClient()
	if err != nil || c == nil {
		t.Fatalf("newClient: %v %v", c, err)
	}
	if c.Jar == nil {
		t.Error("client has no cookie jar")
	}
	if c.Timeout != 30*time.Second {
		t.Errorf("timeout = %v, want 30s", c.Timeout)
	}
}

func TestGetRejectsBadURL(t *testing.T) {
	client, err := newClient()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := get(client, "://bad"); err == nil {
		t.Error("expected an error for a malformed URL")
	}
}

func TestRedactURLError(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "http://example.com/x?enc=SECRET", nil)
	// A plain error is returned unchanged.
	plain := errors.New("plain failure")
	if got := redactURLError(req, plain); got != plain {
		t.Errorf("redactURLError = %v, want the same error", got)
	}
	// A *url.Error loses its URL, keeping method, path and cause.
	ue := &url.Error{Op: "Get", URL: "http://example.com/x?enc=SECRET", Err: plain}
	got := redactURLError(req, ue)
	if got == nil || !strings.Contains(got.Error(), "GET /x") || !strings.Contains(got.Error(), "plain failure") {
		t.Errorf("redactURLError = %v", got)
	}
	if strings.Contains(got.Error(), "SECRET") {
		t.Errorf("redactURLError leaks the query: %v", got)
	}
}

func TestDoErrorPaths(t *testing.T) {
	client, err := newClient()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("non-200 includes the error page text", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<html><body><div class="text-danger">Access denied</div></body></html>`)
		}))
		defer srv.Close()
		_, _, err := get(client, srv.URL+"/api/x")
		if err == nil || !strings.Contains(err.Error(), "status 403") || !strings.Contains(err.Error(), "Access denied") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("oversized response is refused", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Write(make([]byte, maxBodyBytes+1))
		}))
		defer srv.Close()
		_, _, err := get(client, srv.URL+"/x")
		if err == nil || !strings.Contains(err.Error(), "response exceeds") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("truncated response is a read error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.Write([]byte("short"))
		}))
		defer srv.Close()
		_, _, err := get(client, srv.URL+"/x")
		if err == nil || !strings.Contains(err.Error(), "read /x") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestErrorText(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			"validation summary",
			`<html><body><div class="validation-summary-errors"><ul><li>Invalid user name or password.</li></ul></div></body></html>`,
			": Invalid user name or password.",
		},
		{
			"text-danger",
			`<div class="text-danger">Access denied</div>`,
			": Access denied",
		},
		{
			"role alert",
			`<div role="alert">Session expired</div>`,
			": Session expired",
		},
		{
			"multiple messages joined",
			`<div class="alert alert-danger">Bad credentials</div><div class="alert">Try again</div>`,
			": Bad credentials | Try again",
		},
		{
			"repeated message counted once",
			`<div class="error">Same</div><div class="error">Same</div>`,
			": Same",
		},
		{
			"script and style removed",
			`<script>alert(1)</script><style>.x{}</style><div class="error">Real error</div>`,
			": Real error",
		},
		{
			"falls back to the body text",
			`<html><body><p>Something went wrong</p></body></html>`,
			": Something went wrong",
		},
		{
			"empty body",
			`<html><body></body></html>`,
			"",
		},
		{
			"whitespace only",
			"<html><body>   \n  </body></html>",
			"",
		},
		{
			"long text is truncated",
			`<div class="error">` + strings.Repeat("x", 400) + `</div>`,
			": " + strings.Repeat("x", 300) + "…",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := errorText([]byte(c.body)); got != c.want {
				t.Errorf("errorText = %q, want %q", got, c.want)
			}
		})
	}
}

func TestFormRequestBadAction(t *testing.T) {
	doc, err := parseDoc([]byte(`<form method="post" action="/login%zz"><input name="a" value="1"></form>`))
	if err != nil {
		t.Fatal(err)
	}
	form := doc.Find("form").First()
	page, _ := url.Parse("http://example.com/Account/Login")
	if _, err := formRequest(form, page, nil); err == nil || !strings.Contains(err.Error(), "form action") {
		t.Errorf("err = %v, want a form action error", err)
	}
}

// loginFake serves a minimal My Account login flow. mode selects an error path;
// "" runs the happy flow.
type loginFake struct{ mode string }

func newLoginFake(t *testing.T, mode string) *httptest.Server {
	t.Helper()
	f := &loginFake{mode: mode}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return srv
}

func (f *loginFake) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/MyAccount/Usage":
		if f.mode == "already" {
			http.Redirect(w, r, "/Page?enc=abc", http.StatusFound)
			return
		}
		if _, err := r.Cookie("sess"); err != nil {
			http.Redirect(w, r, "/Account/Login?ReturnUrl=x", http.StatusFound)
			return
		}
		switch f.mode {
		case "noenc":
			http.Redirect(w, r, "/Page", http.StatusFound)
		case "finalfail":
			http.Error(w, "boom", http.StatusInternalServerError)
		default:
			http.Redirect(w, r, "/Page?enc=abc", http.StatusFound)
		}
	case "/Account/Login":
		if r.Method == http.MethodGet {
			action := "/Account/Login?ReturnUrl=x"
			if f.mode == "badaction" {
				action = "/Account%zz"
			}
			fmt.Fprintf(w, `<html><body><form method="post" action="%s">
				<input name="Username" type="text"><input name="Password" type="password">
				<button type="submit" name="button" value="login">Sign in</button></form></body></html>`, action)
			return
		}
		if f.mode == "submitfail" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		hop := "/signin-oidc"
		if f.mode == "hopbadaction" {
			hop = "/signin%zz"
		}
		fmt.Fprintf(w, `<html><body><form method="post" action="%s">
			<input type="hidden" name="code" value="c0de"></form></body></html>`, hop)
	case "/signin-oidc":
		if f.mode == "hopfail" {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "sess", Value: "1", Path: "/"})
		http.Redirect(w, r, "/MyAccount/", http.StatusFound)
	case "/MyAccount/":
		fmt.Fprint(w, "<html>home</html>")
	case "/Page":
		fmt.Fprint(w, "<html>app</html>")
	default:
		http.NotFound(w, r)
	}
}

// withUsageURL points the package-level usageURL at u for the duration of a test.
func withUsageURL(t *testing.T, u string) {
	t.Helper()
	old := usageURL
	usageURL = u
	t.Cleanup(func() { usageURL = old })
}

func TestLoginAlreadySignedIn(t *testing.T) {
	srv := newLoginFake(t, "already")
	withUsageURL(t, srv.URL+"/MyAccount/Usage")
	client, err := newClient()
	if err != nil {
		t.Fatal(err)
	}
	u, err := login(client, testUser, testPass)
	if err != nil {
		t.Fatal(err)
	}
	if u.Query().Get("enc") != "abc" {
		t.Errorf("returned URL = %v, want the provider hand-off", u)
	}
}

func TestLoginErrorPaths(t *testing.T) {
	cases := []struct{ mode, wantErr string }{
		{"badaction", "form action"},
		{"submitfail", "submit login"},
		{"hopfail", "complete sign-in"},
		{"hopbadaction", "form action"},
		{"noenc", "did not hand off"},
		{"finalfail", "open usage page after login"},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			srv := newLoginFake(t, c.mode)
			withUsageURL(t, srv.URL+"/MyAccount/Usage")
			client, err := newClient()
			if err != nil {
				t.Fatal(err)
			}
			_, err = login(client, testUser, testPass)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("err = %v, want %q", err, c.wantErr)
			}
		})
	}
}

func TestLoginConnectionRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	withUsageURL(t, url+"/MyAccount/Usage")
	client, err := newClient()
	if err != nil {
		t.Fatal(err)
	}
	_, err = login(client, testUser, testPass)
	if err == nil || !strings.Contains(err.Error(), "open usage page") {
		t.Fatalf("err = %v, want a connection error", err)
	}
}

func TestProviderGetJSONErrors(t *testing.T) {
	t.Run("decode error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "not json")
		}))
		defer srv.Close()
		u, _ := url.Parse(srv.URL)
		p := &provider{client: srv.Client(), base: u, token: "t"}
		var out map[string]any
		if err := p.getJSON("/api/x", url.Values{}, &out); err == nil || !strings.Contains(err.Error(), "decode") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("status error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()
		u, _ := url.Parse(srv.URL)
		p := &provider{client: srv.Client(), base: u, token: "t"}
		var out map[string]any
		if err := p.getJSON("/api/x", url.Values{}, &out); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestNewProviderErrors(t *testing.T) {
	t.Run("no session parameters", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]any{"Layout": map[string]string{"Parameters": ""}})
		}))
		defer srv.Close()
		handoff, _ := url.Parse(srv.URL + "/Page?enc=abc")
		if _, err := newProvider(srv.Client(), handoff); err == nil || !strings.Contains(err.Error(), "no session parameters") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("status error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()
		handoff, _ := url.Parse(srv.URL + "/Page?enc=abc")
		if _, err := newProvider(srv.Client(), handoff); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestProviderInitError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	p := &provider{client: srv.Client(), base: u, token: "t"}
	if _, err := p.init(); err == nil || !strings.Contains(err.Error(), "status 500") {
		t.Errorf("err = %v", err)
	}
}

func TestHourlyForDayErrors(t *testing.T) {
	loc := time.UTC
	day := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)

	t.Run("no electric meter", func(t *testing.T) {
		// No network call: the meter check happens before any request.
		p := &provider{client: http.DefaultClient, base: &url.URL{Scheme: "http", Host: "127.0.0.1:1"}}
		var in initResponse
		if _, err := p.hourlyForDay(&in, loc, day); err == nil || !strings.Contains(err.Error(), "no electric meter") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("data status error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()
		u, _ := url.Parse(srv.URL)
		p := &provider{client: srv.Client(), base: u, token: "t"}
		var in initResponse
		json.Unmarshal([]byte(`{"Meters":[{"CollectionId":"1234","CommodityKey":"electric"}],
			"CommodityList":[{"Key":"electric","OldestDate":"2025-07-14T23:00:00+00:00","NewestDate":"2026-12-06T06:00:00+00:00"}]}`), &in)
		if _, err := p.hourlyForDay(&in, loc, day); err == nil || !strings.Contains(err.Error(), "status 500") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestNewestHour(t *testing.T) {
	loc := time.UTC
	t.Run("valid", func(t *testing.T) {
		var in initResponse
		json.Unmarshal([]byte(`{"CommodityList":[{"Key":"electric","NewestDateByResolution":{"60min":"2026-12-05T23:00:00"}}]}`), &in)
		got, err := newestHour(&in, loc)
		if err != nil {
			t.Fatal(err)
		}
		if want := time.Date(2026, 12, 5, 23, 0, 0, 0, time.UTC); !got.Equal(want) {
			t.Errorf("newestHour = %v, want %v", got, want)
		}
	})
	t.Run("missing 60min date", func(t *testing.T) {
		var in initResponse
		json.Unmarshal([]byte(`{"CommodityList":[{"Key":"electric","NewestDateByResolution":{}}]}`), &in)
		if _, err := newestHour(&in, loc); err == nil || !strings.Contains(err.Error(), "newest 60min date") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("unparseable date", func(t *testing.T) {
		var in initResponse
		json.Unmarshal([]byte(`{"CommodityList":[{"Key":"electric","NewestDateByResolution":{"60min":"not-a-date"}}]}`), &in)
		if _, err := newestHour(&in, loc); err == nil || !strings.Contains(err.Error(), "newest 60min date") {
			t.Errorf("err = %v", err)
		}
	})
	t.Run("no electric commodity", func(t *testing.T) {
		var in initResponse
		json.Unmarshal([]byte(`{"CommodityList":[{"Key":"gas","NewestDateByResolution":{"60min":"2026-12-05T23:00:00"}}]}`), &in)
		if _, err := newestHour(&in, loc); err == nil || !strings.Contains(err.Error(), "no electric commodity") {
			t.Errorf("err = %v", err)
		}
	})
}
