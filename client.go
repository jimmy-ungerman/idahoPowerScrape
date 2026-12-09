package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"
)

const (
	userAgent = "idahopowerscrape"

	// maxBodyBytes bounds how much of any response is read.
	maxBodyBytes = 5 << 20

	// maxFormHops bounds the OIDC auto-submitted form_post pages followed
	// after login.
	maxFormHops = 5
)

var (
	// usageURL is where My Account hands off to the usage provider. When the
	// session is not signed in it redirects to the login page instead.
	usageURL = "https://tools.idahopower.com/MyAccount/Usage"

	errLoginRequired = errors.New("login failed; check IDAHO_POWER_USERNAME and IDAHO_POWER_PASSWORD")
)

// Reading is one hour of metered use.
type Reading struct {
	Start     time.Time `json:"start"`
	KWh       float64   `json:"kwh"`
	ExportKWh *float64  `json:"export_kwh,omitempty"`
}

func newClient() (*http.Client, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, err
	}
	return &http.Client{Jar: jar, Timeout: 30 * time.Second}, nil
}

func get(client *http.Client, u string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return nil, nil, err
	}
	return do(client, req)
}

// redactURLError drops the request URL from a transport error. net/http wraps
// failures in *url.Error, whose text includes the full URL, and the usage
// provider's URLs carry the one-time handoff value and session token in the
// query string. Errors are logged and served from /usage, so keep only the
// method, path and underlying cause.
func redactURLError(req *http.Request, err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s %s: %w", req.Method, req.URL.Path, ue.Err)
	}
	return err
}

// do sends req and returns the response with its (size-capped) body.
func do(client *http.Client, req *http.Request) (*http.Response, []byte, error) {
	req.Header.Set("User-Agent", userAgent)
	log.Printf("  %s %s", req.Method, req.URL.Host+req.URL.Path)
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, redactURLError(req, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// Include the start of the page's visible text: error pages usually say why.
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
		return nil, nil, fmt.Errorf("%s %s: status %d%s", req.Method, req.URL.Path, resp.StatusCode, errorText(snippet))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, nil, fmt.Errorf("read %s: %w", req.URL.Path, err)
	}
	if len(body) > maxBodyBytes {
		return nil, nil, fmt.Errorf("%s %s: response exceeds %d bytes", req.Method, req.URL.Path, maxBodyBytes)
	}
	return resp, body, nil
}

// errorText summarises an error page for appending to an error message: the
// text of any validation or alert elements if there are some, otherwise the
// first 200 characters of the page body.
func errorText(body []byte) string {
	doc, err := parseDoc(body)
	if err != nil {
		return ""
	}
	doc.Find("script,style,head").Remove()
	var parts []string
	seen := map[string]bool{}
	doc.Find(`.validation-summary-errors, .field-validation-error, .text-danger, .alert, [role="alert"], .error`).Each(func(_ int, s *goquery.Selection) {
		if t := strings.Join(strings.Fields(s.Text()), " "); t != "" && !seen[t] {
			seen[t] = true
			parts = append(parts, t)
		}
	})
	text := strings.Join(parts, " | ")
	if text == "" {
		text = strings.Join(strings.Fields(doc.Find("body").Text()), " ")
	}
	if text == "" {
		return ""
	}
	if len(text) > 300 {
		text = text[:300] + "…"
	}
	return ": " + text
}

func parseDoc(body []byte) (*goquery.Document, error) {
	return goquery.NewDocumentFromReader(strings.NewReader(string(body)))
}

// loginForm finds the sign-in form (the one with a password field).
func loginForm(doc *goquery.Document) *goquery.Selection {
	f := doc.Find(`form:has(input[type="password"])`).First()
	if f.Length() == 0 {
		return nil
	}
	return f
}

// formRequest builds the POST for form, resolving its action against page and
// carrying over every named input, with overrides taking precedence.
func formRequest(form *goquery.Selection, page *url.URL, overrides url.Values) (*http.Request, error) {
	action, _ := form.Attr("action")
	target, err := page.Parse(action)
	if err != nil {
		return nil, fmt.Errorf("form action %q: %w", action, err)
	}
	values := url.Values{}
	form.Find("input[name]").Each(func(_ int, in *goquery.Selection) {
		name, _ := in.Attr("name")
		typ, _ := in.Attr("type")
		if typ == "checkbox" || typ == "submit" {
			return
		}
		val, _ := in.Attr("value")
		values.Set(name, val)
	})
	for k, v := range overrides {
		values[k] = v
	}
	req, err := http.NewRequest(http.MethodPost, target.String(), strings.NewReader(values.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req, nil
}

// login signs in and lands on the usage provider's page. The returned URL
// carries the one-time "enc" value that identifies the session there.
//
// Flow: the usage URL redirects to the identity server's login form; posting
// credentials returns either a redirect chain or an auto-submitting form_post
// page back to My Account, after which the usage URL redirects to the provider.
func login(client *http.Client, username, password string) (*url.URL, error) {
	resp, body, err := get(client, usageURL)
	if err != nil {
		return nil, fmt.Errorf("open usage page: %w", err)
	}
	doc, err := parseDoc(body)
	if err != nil {
		return nil, err
	}
	form := loginForm(doc)
	if form == nil {
		// Already signed in: the redirect went straight to the provider.
		return resp.Request.URL, nil
	}
	req, err := formRequest(form, resp.Request.URL, url.Values{
		"Username": {username},
		"Password": {password},
		"button":   {"login"},
	})
	if err != nil {
		return nil, err
	}
	resp, body, err = do(client, req)
	if err != nil {
		return nil, fmt.Errorf("submit login: %w", err)
	}

	// Follow auto-submitted form_post pages (OIDC response_mode=form_post).
	for hop := 0; hop < maxFormHops; hop++ {
		doc, err = parseDoc(body)
		if err != nil {
			return nil, err
		}
		if loginForm(doc) != nil {
			return nil, errLoginRequired
		}
		form := doc.Find(`form[method="post" i]`).First()
		if form.Length() == 0 {
			break
		}
		req, err := formRequest(form, resp.Request.URL, nil)
		if err != nil {
			return nil, err
		}
		if resp, body, err = do(client, req); err != nil {
			return nil, fmt.Errorf("complete sign-in: %w", err)
		}
	}

	resp, _, err = get(client, usageURL)
	if err != nil {
		return nil, fmt.Errorf("open usage page after login: %w", err)
	}
	if resp.Request.URL.Query().Get("enc") == "" {
		return nil, fmt.Errorf("usage page did not hand off to the usage provider (ended at %s)", resp.Request.URL.Host)
	}
	return resp.Request.URL, nil
}

// provider talks to the usage provider's JSON API. Its calls are authorised
// by a token, not cookies.
type provider struct {
	client *http.Client
	base   *url.URL
	token  string // base64 of Layout.Parameters
}

func (p *provider) getJSON(path string, q url.Values, out any) error {
	u := *p.base
	u.Path = path
	u.RawQuery = q.Encode()
	_, body, err := get(p.client, u.String())
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func newProvider(client *http.Client, handoff *url.URL) (*provider, error) {
	p := &provider{client: client, base: &url.URL{Scheme: handoff.Scheme, Host: handoff.Host}}
	var page struct {
		Layout struct {
			Parameters string
		}
	}
	if err := p.getJSON("/api/Page/GetPageParameters", url.Values{"enc": {handoff.Query().Get("enc")}}, &page); err != nil {
		return nil, err
	}
	if page.Layout.Parameters == "" {
		return nil, errors.New("usage provider returned no session parameters")
	}
	p.token = base64.StdEncoding.EncodeToString([]byte(page.Layout.Parameters))
	return p, nil
}

const tabKey = "tab.myusage"

type initResponse struct {
	IanaTimezone string
	Meters       []struct {
		CollectionID string `json:"CollectionId"`
		CommodityKey string
	}
	CommodityList []struct {
		Key                    string
		OldestDate             string
		NewestDate             string
		NewestDateByResolution map[string]string
	}
}

type dataResponse struct {
	IntervalLayout struct {
		ChartIntervals []struct{ EpochMs int64 }
	}
	AlignedSeriesData map[string][]*float64
	Uom               string
}

func (p *provider) init() (*initResponse, error) {
	var r initResponse
	if err := p.getJSON("/api/ConsumptionV3/Init", url.Values{"tabKey": {tabKey}, "parameters": {p.token}}, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// hourlyForDay fetches the 24 hourly readings of the local calendar day.
func (p *provider) hourlyForDay(in *initResponse, loc *time.Location, day time.Time) ([]Reading, error) {
	var collection string
	for _, m := range in.Meters {
		if m.CommodityKey == "electric" {
			collection = m.CollectionID
			break
		}
	}
	var oldest, newest string
	for _, c := range in.CommodityList {
		if c.Key == "electric" {
			oldest, newest = c.OldestDate, c.NewestDate
		}
	}
	if collection == "" {
		return nil, errors.New("no electric meter on this account")
	}
	start := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc)
	end := start.AddDate(0, 0, 1).Add(-time.Minute)
	zone, _ := start.Zone()
	const ts = "2006-01-02T15:04:05.000Z"
	q := url.Values{
		"tabKey":               {tabKey},
		"parameters":           {p.token},
		"commodity":            {"electric"},
		"resolution":           {"60min"},
		"startDate":            {start.UTC().Format(ts)},
		"endDate":              {end.UTC().Format(ts)},
		"collectionId":         {collection},
		"netBillingStartDate":  {""},
		"collectionType":       {"ServicePointId"},
		"clientTimezone":       {zone},
		"oldestDate":           {oldest},
		"newestDate":           {newest},
		"chartId":              {"houravg"},
		"isBillPeriodSelected": {"false"},
		"paging":               {"false"},
		"meterSelected":        {"false"},
		"drilledFromChartId":   {"dayavg"},
		"returning":            {"false"},
		"monthCount":           {"0"},
		"drilling":             {"true"},
		"drilldownDate":        {fmt.Sprint(start.UnixMilli())},
	}
	var d dataResponse
	if err := p.getJSON("/api/ConsumptionV3/Data", q, &d); err != nil {
		return nil, err
	}
	return readingsFromData(&d)
}

// readingsFromData pairs each interval with its forward (and, for solar
// customers, reverse) usage. Intervals without a value yet are skipped.
func readingsFromData(d *dataResponse) ([]Reading, error) {
	if d.Uom != "" && !strings.EqualFold(d.Uom, "kwh") {
		return nil, fmt.Errorf("unexpected unit %q", d.Uom)
	}
	fwd := d.AlignedSeriesData["forward/usage"]
	rev := d.AlignedSeriesData["reverse/usage"]
	ivs := d.IntervalLayout.ChartIntervals
	if len(fwd) != len(ivs) {
		return nil, fmt.Errorf("got %d readings for %d intervals", len(fwd), len(ivs))
	}
	var out []Reading
	for i, iv := range ivs {
		if fwd[i] == nil {
			continue
		}
		r := Reading{Start: time.UnixMilli(iv.EpochMs).UTC(), KWh: *fwd[i]}
		if i < len(rev) && rev[i] != nil {
			r.ExportKWh = rev[i]
		}
		out = append(out, r)
	}
	return out, nil
}

// Usage is the scraped result.
type Usage struct {
	Readings []Reading `json:"readings"`
	// DataThrough is the end of the newest hour the utility has published.
	DataThrough time.Time `json:"data_through"`
	// Timezone is the IANA zone of the meter, used to group readings by day.
	Timezone string `json:"timezone"`
}

// scrape logs in and fetches the last lookbackDays days of hourly use.
func scrape(username, password string, lookbackDays int) (*Usage, error) {
	client, err := newClient()
	if err != nil {
		return nil, err
	}
	log.Print("step: login")
	handoff, err := login(client, username, password)
	if err != nil {
		return nil, fmt.Errorf("login: %w", err)
	}
	log.Print("step: open usage provider session")
	p, err := newProvider(client, handoff)
	if err != nil {
		return nil, fmt.Errorf("usage provider: %w", err)
	}
	log.Print("step: load meter info")
	in, err := p.init()
	if err != nil {
		return nil, fmt.Errorf("usage provider init: %w", err)
	}
	loc, err := time.LoadLocation(in.IanaTimezone)
	if err != nil {
		return nil, fmt.Errorf("timezone %q: %w", in.IanaTimezone, err)
	}
	newest, err := newestHour(in, loc)
	if err != nil {
		return nil, err
	}
	var all []Reading
	for i := lookbackDays - 1; i >= 0; i-- {
		log.Printf("step: fetch hourly usage for %s", newest.AddDate(0, 0, -i).Format("2006-01-02"))
		rs, err := p.hourlyForDay(in, loc, newest.AddDate(0, 0, -i))
		if err != nil {
			return nil, fmt.Errorf("hourly usage for %s: %w", newest.AddDate(0, 0, -i).Format("2006-01-02"), err)
		}
		all = append(all, rs...)
	}
	if len(all) == 0 {
		return nil, errors.New("no readings found")
	}
	return &Usage{Readings: all, DataThrough: all[len(all)-1].Start.Add(time.Hour), Timezone: in.IanaTimezone}, nil
}

// newestHour returns the start of the newest published hour, in loc.
func newestHour(in *initResponse, loc *time.Location) (time.Time, error) {
	for _, c := range in.CommodityList {
		if c.Key != "electric" {
			continue
		}
		s := c.NewestDateByResolution["60min"]
		t, err := time.ParseInLocation("2006-01-02T15:04:05", s, loc)
		if err != nil {
			return time.Time{}, fmt.Errorf("newest 60min date %q: %w", s, err)
		}
		return t, nil
	}
	return time.Time{}, errors.New("no electric commodity on this account")
}
