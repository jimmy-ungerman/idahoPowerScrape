package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	defaultStatisticID = "idaho_power:grid_consumption"
	statisticName      = "Idaho Power grid consumption"

	defaultCostStatisticID = "idaho_power:grid_cost"
	costStatisticName      = "Idaho Power grid cost"
	costUnit               = "USD"

	// haReadLimit bounds a single websocket message from Home Assistant.
	haReadLimit = 8 << 20

	// How far back to look for the previous import's last hour. The data is
	// days behind and polled every few hours, so the last imported hour is
	// always close to the start of the fetched window.
	baselineSlack = 48 * time.Hour

	// A missing hour inside the fetched window this close to the newest reading
	// may still be published late, so nothing after it is imported yet. Older
	// gaps are treated as permanent so one never-published hour can't block
	// the import forever.
	gapGrace = 72 * time.Hour
)

// externalStatisticRe matches an external statistic id: "<source>:<name>".
// The part before the colon is the statistic's source.
// Each part is lowercase alphanumeric groups joined by single underscores,
// which is what Home Assistant accepts.
var externalStatisticRe = regexp.MustCompile(`^([a-z0-9]+(?:_[a-z0-9]+)*):([a-z0-9]+(?:_[a-z0-9]+)*)$`)

// haImporter pushes hourly usage into Home Assistant's long-term statistics so
// each hour is recorded when it happened, not when it was scraped. That is what
// the energy dashboard needs.
type haImporter struct {
	wsURL       string
	token       string
	statisticID string
	source      string

	// costID, if set, is a second statistic of the cost in USD, priced from the
	// tiered rates in pricing.go. Empty disables it.
	costID string

	// devices are individual meters (HA energy statistics) priced at the
	// house's rate for each hour. They need costID, which supplies the rates.
	devices []deviceCost

	// vm is the metrics API for devices metered there; now is the clock.
	vm  *vmClient
	now func() time.Time

	// readbackAttempts and readbackWait bound how long Import waits for the
	// recorder to commit what it accepted.
	readbackAttempts int
	readbackWait     time.Duration

	// storedThrough is the end of the newest consumption hour Home Assistant
	// held after the last Import that reached it. It is only reported, never
	// used to decide what to import. Only the poll loop touches it.
	storedThrough time.Time
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// newHAImporter returns nil (import disabled) when baseURL is empty. Plain
// http:// is refused for non-loopback hosts unless allowInsecure is set, since
// the admin token would cross the network unencrypted. Errors never quote
// baseURL: it may carry credentials.
func newHAImporter(baseURL, token, statisticID string, allowInsecure bool) (*haImporter, error) {
	if baseURL == "" {
		return nil, nil
	}
	if token == "" {
		return nil, errors.New("HA_URL is set but HA_TOKEN is not")
	}
	if statisticID == "" {
		statisticID = defaultStatisticID
	}
	m := externalStatisticRe.FindStringSubmatch(statisticID)
	if m == nil {
		return nil, fmt.Errorf("HA_STATISTIC_ID %q must look like source:name (lowercase letters, digits, underscores)", statisticID)
	}
	u, err := url.Parse(baseURL)
	if err != nil || u.Host == "" {
		return nil, errors.New("HA_URL is not a valid URL")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("HA_URL must not contain credentials, a query string or a fragment")
	}
	switch u.Scheme {
	case "http":
		if !allowInsecure && !isLoopbackHost(u.Hostname()) {
			return nil, errors.New("HA_URL uses http://, which would send HA_TOKEN unencrypted; use https:// or set HA_ALLOW_INSECURE=true for a trusted network")
		}
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return nil, errors.New("HA_URL must start with http:// or https://")
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/api/websocket"
	return &haImporter{
		wsURL: u.String(), token: token, statisticID: statisticID, source: m[1],
		readbackAttempts: 10, readbackWait: 500 * time.Millisecond, now: time.Now,
	}, nil
}

// withCost enables the cost statistic. An empty id disables it.
func (h *haImporter) withCost(id string) error {
	if id != "" {
		m := externalStatisticRe.FindStringSubmatch(id)
		if m == nil {
			return fmt.Errorf("HA_COST_STATISTIC_ID %q must look like source:name (lowercase letters, digits, underscores)", id)
		}
		if m[1] != h.source {
			return fmt.Errorf("HA_COST_STATISTIC_ID must use the same source %q as HA_STATISTIC_ID", h.source)
		}
		if id == h.statisticID {
			return errors.New("HA_COST_STATISTIC_ID must differ from HA_STATISTIC_ID")
		}
	}
	h.costID = id
	return nil
}

// haConn is one authenticated websocket session.
type haConn struct {
	c      *websocket.Conn
	nextID int
}

type haMessage struct {
	ID      int             `json:"id"`
	Type    string          `json:"type"`
	Success bool            `json:"success"`
	Message string          `json:"message"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (h *haImporter) connect(ctx context.Context) (*haConn, error) {
	// Never follow redirects: the token is sent after the handshake, and a
	// redirect would hand it to a host the operator didn't configure.
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	c, _, err := websocket.Dial(ctx, h.wsURL, &websocket.DialOptions{HTTPClient: noRedirect})
	if err != nil {
		return nil, fmt.Errorf("connect to Home Assistant: %w", err)
	}
	c.SetReadLimit(haReadLimit)
	hc := &haConn{c: c}

	var msg haMessage
	if err := wsjson.Read(ctx, c, &msg); err != nil {
		c.CloseNow()
		return nil, fmt.Errorf("read Home Assistant greeting: %w", err)
	}
	if msg.Type != "auth_required" {
		c.CloseNow()
		return nil, fmt.Errorf("unexpected Home Assistant greeting %q", msg.Type)
	}
	if err := wsjson.Write(ctx, c, map[string]string{"type": "auth", "access_token": h.token}); err != nil {
		c.CloseNow()
		return nil, err
	}
	msg = haMessage{}
	if err := wsjson.Read(ctx, c, &msg); err != nil {
		c.CloseNow()
		return nil, fmt.Errorf("read Home Assistant auth reply: %w", err)
	}
	switch msg.Type {
	case "auth_ok":
		return hc, nil
	case "auth_invalid":
		c.CloseNow()
		return nil, fmt.Errorf("Home Assistant rejected HA_TOKEN: %s", msg.Message)
	default:
		c.CloseNow()
		return nil, fmt.Errorf("unexpected Home Assistant auth reply %q", msg.Type)
	}
}

func (hc *haConn) close() { hc.c.Close(websocket.StatusNormalClosure, "") }

// call sends a command and decodes the matching result into out (if non-nil).
func (hc *haConn) call(ctx context.Context, cmd map[string]any, out any) error {
	hc.nextID++
	cmd["id"] = hc.nextID
	if err := wsjson.Write(ctx, hc.c, cmd); err != nil {
		return err
	}
	for {
		var msg haMessage
		if err := wsjson.Read(ctx, hc.c, &msg); err != nil {
			return err
		}
		if msg.ID != hc.nextID || msg.Type != "result" {
			continue
		}
		if !msg.Success {
			if msg.Error != nil {
				return fmt.Errorf("%s: %s (%s)", cmd["type"], msg.Error.Message, msg.Error.Code)
			}
			return fmt.Errorf("%s failed", cmd["type"])
		}
		if out != nil {
			return json.Unmarshal(msg.Result, out)
		}
		return nil
	}
}

type statRow struct {
	Start  int64    `json:"start"` // epoch milliseconds
	Sum    *float64 `json:"sum"`
	Change *float64 `json:"change"`
}

// point is one stored hour of a sum statistic: its running total and how much
// that hour added to it.
type point struct {
	start    int64 // epoch milliseconds
	sum, inc float64
}

// history returns the stored hours of a statistic from `from` onward, oldest
// first. Home Assistant computes each row's change against the previous stored
// row, however old, so the total before the first row returned is always
// sum - change and a rewrite never has to guess where to continue from.
func (hc *haConn) history(ctx context.Context, id string, from time.Time) ([]point, error) {
	var res map[string][]statRow
	err := hc.call(ctx, map[string]any{
		"type":          "recorder/statistics_during_period",
		"start_time":    from.UTC().Format(time.RFC3339),
		"statistic_ids": []string{id},
		"period":        "hour",
		"types":         []string{"sum", "change"},
	}, &res)
	if err != nil {
		return nil, err
	}
	var out []point
	for _, r := range res[id] {
		if r.Sum == nil {
			continue
		}
		if r.Change == nil {
			return nil, fmt.Errorf("Home Assistant returned no change for %s", id)
		}
		out = append(out, point{start: r.Start, sum: *r.Sum, inc: *r.Change})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].start < out[j].start })
	return out, nil
}

// increments indexes what each stored hour added to its total.
func increments(rows []point) map[int64]float64 {
	out := make(map[int64]float64, len(rows))
	for _, p := range rows {
		out[p.start] = p.inc
	}
	return out
}

type importStat struct {
	Start string  `json:"start"`
	State float64 `json:"state"`
	Sum   float64 `json:"sum"`
}

// statMeta is the part of Home Assistant's statistics metadata we check.
type statMeta struct {
	StatisticID string `json:"statistic_id"`
	Unit        string `json:"statistics_unit_of_measurement"` // the stored unit
	HasSum      bool   `json:"has_sum"`
}

// metadata returns the registered metadata for id, or nil if it isn't registered.
func (hc *haConn) metadata(ctx context.Context, id string) (*statMeta, error) {
	var res []statMeta
	err := hc.call(ctx, map[string]any{
		"type":          "recorder/get_statistics_metadata",
		"statistic_ids": []string{id},
	}, &res)
	if err != nil {
		return nil, err
	}
	for i := range res {
		if res[i].StatisticID == id {
			return &res[i], nil
		}
	}
	return nil, nil
}

// normalizeReadings returns a copy sorted by start with repeated hours
// removed, so the running total counts each hour once and in order. The same
// hour with two different values is an error rather than a guess.
func normalizeReadings(in []Reading) ([]Reading, error) {
	rs := append([]Reading(nil), in...)
	sort.SliceStable(rs, func(i, j int) bool { return rs[i].Start.Before(rs[j].Start) })
	out := rs[:0]
	for _, r := range rs {
		if n := len(out); n > 0 && out[n-1].Start.Equal(r.Start) {
			if math.Abs(out[n-1].KWh-r.KWh) > 1e-9 {
				return nil, fmt.Errorf("conflicting readings for %s: %v and %v kWh", r.Start.UTC().Format(time.RFC3339), out[n-1].KWh, r.KWh)
			}
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// readyPrefix returns the readings up to the first missing hour that might
// still arrive late. Readings after such a gap are held back so the late hour
// isn't skipped for good once the total has moved past it.
func readyPrefix(rs []Reading) []Reading {
	if len(rs) == 0 {
		return rs
	}
	newest := rs[len(rs)-1].Start
	for i := 1; i < len(rs); i++ {
		if rs[i].Start.Sub(rs[i-1].Start) > time.Hour && newest.Sub(rs[i-1].Start) <= gapGrace {
			log.Printf("home assistant: waiting for the missing hour at %s before importing later hours",
				rs[i-1].Start.Add(time.Hour).Format(time.RFC3339))
			return rs[:i]
		}
	}
	return rs
}

// rewrite returns the rows to import so that the hours in set add what set says.
// stored is the statistic's history, oldest first, reaching its newest row. A
// hour in set with no stored row is inserted; a stored hour in set has its
// increment replaced. Every stored hour not in set keeps its own increment, and
// all rows from the earliest hour in set onward are written with the shifted
// running total, so no stored row is left on an old baseline.
func rewrite(stored []point, set map[int64]float64) []importStat {
	if len(set) == 0 {
		return nil
	}
	starts := make([]int64, 0, len(stored)+len(set))
	old := make(map[int64]point, len(stored))
	for _, p := range stored {
		old[p.start] = p
		starts = append(starts, p.start)
	}
	first := int64(math.MaxInt64)
	for s := range set {
		first = min(first, s)
		if _, ok := old[s]; !ok {
			starts = append(starts, s)
		}
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })

	var running, shift float64
	if len(stored) > 0 {
		running = stored[0].sum - stored[0].inc // the total before the history
	}
	var out []importStat
	for _, s := range starts {
		inc, changed := set[s]
		if p, ok := old[s]; ok {
			if changed {
				shift += inc - p.inc
			}
			running = p.sum + shift
		} else {
			running += inc
			shift += inc
		}
		if s >= first {
			out = append(out, importStat{Start: time.UnixMilli(s).UTC().Format(time.RFC3339), State: running, Sum: running})
		}
	}
	return out
}

// Import adds any hours Home Assistant doesn't have yet, including hours the
// utility published late that fall before the newest stored hour. It returns
// how many of those late hours it backfilled. Home Assistant is the source of
// truth for where the running total left off, so the service keeps no state of
// its own and can be restarted or rescheduled freely.
func (h *haImporter) Import(ctx context.Context, u *Usage) (int, error) {
	readings, err := normalizeReadings(u.Readings)
	if err != nil {
		return 0, err
	}
	readings = readyPrefix(readings)
	if len(readings) == 0 {
		return 0, nil
	}
	hc, err := h.connect(ctx)
	if err != nil {
		return 0, err
	}
	defer hc.close()

	backfilled, err := h.importConsumption(ctx, hc, readings)
	if err != nil || h.costID == "" {
		return backfilled, err
	}
	loc, err := time.LoadLocation(u.Timezone)
	if err != nil {
		return backfilled, fmt.Errorf("timezone %q: %w", u.Timezone, err)
	}
	return backfilled, h.importCost(ctx, hc, loc, readings[0].Start)
}

// MonthToDate returns the kWh stored in Home Assistant for the local calendar
// month containing now, and that month as "2006-01". It lets other systems know
// where the month's tier stands without reading statistics themselves.
func (h *haImporter) MonthToDate(ctx context.Context, u *Usage, now time.Time) (float64, string, error) {
	loc, err := time.LoadLocation(u.Timezone)
	if err != nil {
		return 0, "", fmt.Errorf("timezone %q: %w", u.Timezone, err)
	}
	now = now.In(loc)
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, loc)
	hc, err := h.connect(ctx)
	if err != nil {
		return 0, "", err
	}
	defer hc.close()
	changes, err := hc.hourlyChanges(ctx, h.statisticID, monthStart)
	if err != nil {
		return 0, "", fmt.Errorf("read month-to-date: %w", err)
	}
	var total float64
	for start, kwh := range changes {
		if !time.UnixMilli(start).Before(monthStart) {
			total += kwh
		}
	}
	return total, monthStart.Format("2006-01"), nil
}

// importConsumption adds the kWh hours Home Assistant doesn't have yet. Hours
// the utility published late that fall before the newest stored hour are
// inserted and the stored rows after them shifted, so the running total stays
// continuous. It returns how many such late hours it imported.
func (h *haImporter) importConsumption(ctx context.Context, hc *haConn, readings []Reading) (int, error) {
	meta, err := hc.metadata(ctx, h.statisticID)
	if err != nil {
		return 0, fmt.Errorf("read statistic metadata: %w", err)
	}
	if meta != nil && (meta.Unit != "kWh" || !meta.HasSum) {
		return 0, fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a kWh sum statistic. Use a different HA_STATISTIC_ID", h.statisticID, meta.Unit, meta.HasSum)
	}

	first := readings[0].Start
	rows, err := hc.history(ctx, h.statisticID, first.Add(-baselineSlack))
	if err != nil {
		return 0, fmt.Errorf("read existing statistics: %w", err)
	}
	var lastStart time.Time // zero: nothing imported yet
	switch {
	case len(rows) > 0:
		lastStart = time.UnixMilli(rows[len(rows)-1].start).UTC()
		if lastStart.Before(first.Add(-time.Hour)) {
			log.Printf("home assistant: no readings for %s to %s; those hours stay missing",
				lastStart.Add(time.Hour).Format(time.RFC3339), first.Format(time.RFC3339))
		}
	case meta != nil:
		// Registered, but nothing near the window. Importing from zero would
		// make the running total drop and show as negative use.
		return 0, fmt.Errorf("%s has statistics older than the fetched window; raise LOOKBACK_DAYS to cover the gap, or set a new HA_STATISTIC_ID to start a separate series and keep the old one", h.statisticID)
	}

	// Only hours with no stored row are imported: an hour Home Assistant already
	// has is never changed, even if the utility now reports another value.
	have := increments(rows)
	set := map[int64]float64{}
	var late []time.Time
	for _, r := range readings {
		if _, ok := have[r.Start.UnixMilli()]; ok {
			continue
		}
		set[r.Start.UnixMilli()] = r.KWh
		if !r.Start.After(lastStart) {
			late = append(late, r.Start)
		}
	}
	through := lastStart
	if last := readings[len(readings)-1].Start; last.After(through) {
		through = last
	}
	through = through.Add(time.Hour)
	stats := rewrite(rows, set)
	if len(stats) == 0 {
		h.storedThrough = through
		log.Print("home assistant: already up to date")
		return 0, nil
	}
	if err := h.commitConsumption(ctx, hc, stats); err != nil {
		return 0, err
	}
	h.storedThrough = through
	if len(late) > 0 {
		log.Printf("home assistant: backfilled %d missing hours (%s to %s) into %s",
			len(late), late[0].Format(time.RFC3339), late[len(late)-1].Format(time.RFC3339), h.statisticID)
	}
	return len(late), nil
}

// commitConsumption imports consumption rows and confirms the newest landed.
func (h *haImporter) commitConsumption(ctx context.Context, hc *haConn, stats []importStat) error {
	md := map[string]any{
		"mean_type":           0,
		"has_sum":             true,
		"name":                statisticName,
		"source":              h.source,
		"statistic_id":        h.statisticID,
		"unit_class":          "energy",
		"unit_of_measurement": "kWh",
	}
	if err := h.commit(ctx, hc, md, stats); err != nil {
		return err
	}
	want := stats[len(stats)-1]
	log.Printf("home assistant: imported %d hours to %s (running total %.3f kWh)", len(stats), h.statisticID, want.Sum)
	return nil
}

// commit imports stats and waits for the recorder to commit them. Home
// Assistant only queues the write, so confirm every row landed before calling
// the import done. Checking only the newest would miss an inserted zero-use
// hour, which leaves the newest total unchanged.
func (h *haImporter) commit(ctx context.Context, hc *haConn, metadata map[string]any, stats []importStat) error {
	id := metadata["statistic_id"].(string)
	if err := hc.call(ctx, map[string]any{
		"type":     "recorder/import_statistics",
		"metadata": metadata,
		"stats":    stats,
	}, nil); err != nil {
		return fmt.Errorf("import statistics: %w", err)
	}
	from, err := time.Parse(time.RFC3339, stats[0].Start)
	if err != nil {
		return err
	}
	for i := 0; ; i++ {
		rows, err := hc.history(ctx, id, from)
		if err != nil {
			return fmt.Errorf("verify import: %w", err)
		}
		if landed(rows, stats) {
			return nil
		}
		if i+1 >= h.readbackAttempts {
			return fmt.Errorf("Home Assistant accepted the import but %s did not show up; will retry", id)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(h.readbackWait):
		}
	}
}

// landed reports whether every imported row is stored with its total.
func landed(rows []point, stats []importStat) bool {
	sums := make(map[int64]float64, len(rows))
	for _, p := range rows {
		sums[p.start] = p.sum
	}
	for _, st := range stats {
		t, err := time.Parse(time.RFC3339, st.Start)
		if err != nil {
			return false
		}
		got, ok := sums[t.UnixMilli()]
		if !ok || math.Abs(got-st.Sum) >= 1e-6 {
			return false
		}
	}
	return true
}

type changeRow struct {
	Start  int64    `json:"start"`
	Change *float64 `json:"change"`
}

// hourlyChanges returns the kWh used in each stored hour from `from` onward,
// keyed by hour start in epoch milliseconds.
func (hc *haConn) hourlyChanges(ctx context.Context, id string, from time.Time) (map[int64]float64, error) {
	var res map[string][]changeRow
	err := hc.call(ctx, map[string]any{
		"type":          "recorder/statistics_during_period",
		"start_time":    from.UTC().Format(time.RFC3339),
		"statistic_ids": []string{id},
		"period":        "hour",
		"types":         []string{"change"},
	}, &res)
	if err != nil {
		return nil, err
	}
	out := map[int64]float64{}
	for _, r := range res[id] {
		if r.Change != nil {
			out[r.Start] = *r.Change
		}
	}
	return out, nil
}

// houseHour is one stored hour of whole-house use with its price.
type houseHour struct {
	Start      time.Time // UTC
	KWh        float64
	EnergyCost float64 // dollars for this hour's kWh, before the service charge
	Rate       float64 // blended dollars per kWh at the current prices
	MonthFirst bool    // local midnight on the 1st
}

// charge is what the hour costs: its energy, plus the service charge on the
// first hour of the billing month. A first import that starts mid-month gets
// none for that part-month.
func (hr houseHour) charge() float64 {
	if hr.MonthFirst {
		return hr.EnergyCost + serviceCharge()
	}
	return hr.EnergyCost
}

// priceHours prices consumption rows, oldest first and starting at a month
// boundary. Tiers depend on the month's running total, so each hour is priced
// from the stored consumption of its month.
func priceHours(loc *time.Location, rows []point) []houseHour {
	var out []houseHour
	var curMonth time.Time
	var mtd float64
	for _, p := range rows {
		t := time.UnixMilli(p.start).In(loc)
		if m := monthStart(t, loc); !m.Equal(curMonth) {
			curMonth, mtd = m, 0
		}
		cost := energyCost(t.Month(), mtd, p.inc)
		rate := energyCost(t.Month(), mtd, 1) // next kWh's price, for an idle hour
		if p.inc > 0 {
			rate = cost / p.inc
			mtd += p.inc
		}
		out = append(out, houseHour{
			Start: t.UTC(), KWh: p.inc, EnergyCost: cost, Rate: rate,
			MonthFirst: t.Day() == 1 && t.Hour() == 0,
		})
	}
	return out
}

// monthStart is local midnight on the 1st of t's month.
func monthStart(t time.Time, loc *time.Location) time.Time {
	t = t.In(loc)
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, loc)
}

// costSeries returns the history of a cost statistic from `from` onward.
func (h *haImporter) costSeries(ctx context.Context, hc *haConn, id string, from time.Time) ([]point, error) {
	meta, err := hc.metadata(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("read %s metadata: %w", id, err)
	}
	if meta != nil && (meta.Unit != costUnit || !meta.HasSum) {
		return nil, fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a %s sum statistic. Use a different id", id, meta.Unit, meta.HasSum, costUnit)
	}
	rows, err := hc.history(ctx, id, from)
	if err != nil {
		return nil, fmt.Errorf("read existing %s statistics: %w", id, err)
	}
	if len(rows) == 0 && meta != nil {
		return nil, fmt.Errorf("%s has statistics older than the fetched window; set a new id to start a separate series", id)
	}
	return rows, nil
}

func costMetadata(source, id, name string) map[string]any {
	return map[string]any{
		"mean_type":           0,
		"has_sum":             true,
		"name":                name,
		"source":              source,
		"statistic_id":        id,
		"unit_class":          nil,
		"unit_of_measurement": costUnit,
	}
}

// costLookback is how far before the fetched window stored statistics are
// reconciled. It covers a cost write that kept failing after its hours left the
// window, and a device that was idle (an EV charger) for a long time.
const costLookback = 31 * 24 * time.Hour

// priceFloor is the earliest hour a cost statistic should cover: the month its
// stored rows begin in, or the month of the fetched window when it has none.
// Months before that were never priced.
func priceFloor(loc *time.Location, rows []point, first time.Time) time.Time {
	if len(rows) > 0 {
		return monthStart(time.UnixMilli(rows[0].start), loc)
	}
	return monthStart(first, loc)
}

// importCost brings the cost statistics in line with the consumption statistic:
// the whole house first, then each device. It works only from what Home
// Assistant stores, so a run that failed part way is repaired by a later one.
//
// An hour with consumption but no cost row (new, backfilled, or left over from a
// failed write) re-prices its billing month from that hour on, since it moves
// the month's tier position. Other months keep the charges already recorded and
// only have their running total shifted.
func (h *haImporter) importCost(ctx context.Context, hc *haConn, loc *time.Location, first time.Time) error {
	from := monthStart(first.Add(-costLookback), loc)
	rows, err := hc.history(ctx, h.statisticID, from)
	if err != nil {
		return fmt.Errorf("read consumption statistics: %w", err)
	}
	stored, err := h.costSeries(ctx, hc, h.costID, from)
	if err != nil {
		return err
	}
	hours := priceHours(loc, rows)
	have := increments(stored)
	floor := priceFloor(loc, stored, first)
	set := map[int64]float64{}
	var dirty time.Time // the month being re-priced
	for _, hr := range hours {
		if hr.Start.Before(floor) {
			continue
		}
		s, month := hr.Start.UnixMilli(), monthStart(hr.Start, loc)
		old, ok := have[s]
		if !ok {
			dirty = month
		}
		if month.Equal(dirty) && (!ok || math.Abs(old-hr.charge()) > 1e-9) {
			set[s] = hr.charge()
		}
	}
	if stats := rewrite(stored, set); len(stats) > 0 {
		if err := h.commit(ctx, hc, costMetadata(h.source, h.costID, costStatisticName), stats); err != nil {
			return err
		}
		log.Printf("home assistant: imported %d hours to %s (running total $%.2f)", len(stats), h.costID, stats[len(stats)-1].Sum)
	}
	if len(h.devices) == 0 {
		return nil
	}

	charged, err := hc.history(ctx, h.costID, from)
	if err != nil {
		return fmt.Errorf("read existing %s statistics: %w", h.costID, err)
	}
	var errs []error
	for _, d := range h.devices {
		if err := h.importDeviceCost(ctx, hc, loc, d, hours, increments(charged), set, first); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", d.name, err))
		}
	}
	return errors.Join(errs...)
}

// importDeviceCost prices a device's hourly kWh at the blended rate the house
// cost statistic actually charged for the same hour, so a device costs more once
// the house reaches a higher tier. Every stored hour is checked against that
// rate, which repairs a failed device write and prices energy that arrived late.
// The rate comes from stored charges, not today's tables, so a price change
// never rewrites history. repriced holds the house hours changed by this run.
func (h *haImporter) importDeviceCost(ctx context.Context, hc *haConn, loc *time.Location, d deviceCost, hours []houseHour, charged, repriced map[int64]float64, first time.Time) error {
	from := monthStart(first.Add(-costLookback), loc)
	stored, err := h.costSeries(ctx, hc, d.costID, from)
	if err != nil {
		return err
	}
	if len(hours) == 0 {
		return nil
	}
	source := d.source
	if d.promql != "" {
		if err := h.importVMEnergy(ctx, hc, d, from, monthStart(first, loc)); err != nil {
			return err
		}
		// Price from the committed statistic, not the raw VM samples: Home
		// Assistant still has hours VictoriaMetrics has since dropped.
		source = d.energyID
	}
	energy, err := hc.hourlyChanges(ctx, source, from)
	if err != nil {
		return fmt.Errorf("read %s statistics: %w", source, err)
	}
	if len(energy) == 0 {
		log.Printf("home assistant: no energy data for %s yet; skipping %s", d.name, d.costID)
		return nil
	}

	have := increments(stored)
	floor := priceFloor(loc, stored, first)
	set := map[int64]float64{}
	for _, hr := range hours {
		s := hr.Start.UnixMilli()
		kwh, hasEnergy := energy[s]
		charge, hasCharge := charged[s]
		if !hasEnergy || !hasCharge || hr.Start.Before(floor) {
			continue // a stored row for this hour keeps what it added
		}
		old, ok := have[s]
		_, changed := repriced[s]
		// Unless the house was just re-priced here, a stored hour can't be
		// re-derived when the house used nothing or on the month's first hour.
		// A missing first hour is priced only if its recorded charge still
		// matches today's prices: after a price change the service charge in it
		// is unknown, and subtracting today's could even go negative.
		if !changed && (ok && (hr.MonthFirst || hr.KWh <= 0) ||
			hr.MonthFirst && math.Abs(charge-hr.charge()) > 1e-6) {
			continue
		}
		rate := hr.Rate
		if hr.KWh > 0 {
			if hr.MonthFirst {
				charge -= serviceCharge()
			}
			rate = charge / hr.KWh
		}
		want := math.Max(kwh, 0) * rate
		if !ok || math.Abs(old-want) > 1e-6 {
			set[s] = want
		}
	}
	stats := rewrite(stored, set)
	if len(stats) == 0 {
		return nil
	}
	if err := h.commit(ctx, hc, costMetadata(h.source, d.costID, d.title+" cost"), stats); err != nil {
		return err
	}
	log.Printf("home assistant: imported %d hours to %s (running total $%.2f)", len(stats), d.costID, stats[len(stats)-1].Sum)
	return nil
}

// importVMEnergy imports the hours of a device's energy that VictoriaMetrics has
// and Home Assistant doesn't, from `from` (or the oldest stored row read, if that
// is earlier) through the last complete hour. An hour that was
// missing when the statistic last ran is inserted and the rows after it shifted.
// history is how far back the stored statistic is read.
func (h *haImporter) importVMEnergy(ctx context.Context, hc *haConn, d deviceCost, history, from time.Time) error {
	if h.vm == nil {
		return errors.New("VM_URL is not set")
	}
	meta, err := hc.metadata(ctx, d.energyID)
	if err != nil {
		return fmt.Errorf("read %s metadata: %w", d.energyID, err)
	}
	if meta != nil && (meta.Unit != "kWh" || !meta.HasSum) {
		return fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a kWh sum statistic", d.energyID, meta.Unit, meta.HasSum)
	}
	rows, err := hc.history(ctx, d.energyID, history)
	if err != nil {
		return fmt.Errorf("read existing %s statistics: %w", d.energyID, err)
	}
	switch {
	case len(rows) > 0:
		// Look back over everything stored that was read, so a hole in an
		// earlier month, or a series that fell behind, is filled too.
		if oldest := time.UnixMilli(rows[0].start); oldest.Before(from) {
			from = oldest
		}
	case meta != nil:
		return fmt.Errorf("%s has statistics older than the fetched window; set a new id to start a separate series", d.energyID)
	}
	newest := h.now().UTC().Truncate(time.Hour).Add(-time.Hour) // the last complete hour
	kwh, err := h.vm.hourlyKWh(ctx, d.promql, from.UTC(), newest)
	if err != nil {
		return err
	}
	have := increments(rows)
	set := map[int64]float64{}
	for s, v := range kwh {
		if _, ok := have[s]; !ok {
			set[s] = v
		}
	}
	stats := rewrite(rows, set)
	if len(stats) == 0 {
		return nil
	}
	if err := h.commitEnergy(ctx, hc, d, stats); err != nil {
		return err
	}
	log.Printf("home assistant: imported %d hours to %s (running total %.3f kWh)", len(stats), d.energyID, stats[len(stats)-1].Sum)
	return nil
}

// commitEnergy imports a device's energy rows and confirms the newest landed.
func (h *haImporter) commitEnergy(ctx context.Context, hc *haConn, d deviceCost, stats []importStat) error {
	md := map[string]any{
		"mean_type":           0,
		"has_sum":             true,
		"name":                d.title + " energy",
		"source":              h.source,
		"statistic_id":        d.energyID,
		"unit_class":          "energy",
		"unit_of_measurement": "kWh",
	}
	return h.commit(ctx, hc, md, stats)
}

// deviceCost is an individual meter to price: source is its kWh statistic (an
// energy entity such as sensor.rack_energy, or an external source:name id).
type deviceCost struct {
	source string
	name   string // lowercase, underscores
	title  string
	costID string

	// A device metered in VictoriaMetrics has promql, a power expression in
	// watts, instead of a Home Assistant statistic. Its energy is imported too,
	// as energyID, so Home Assistant has a gap-free kWh series to show.
	promql   string
	energyID string
}

var deviceSourceRe = regexp.MustCompile(`^[a-z0-9]+(?:_[a-z0-9]+)*[.:][a-z0-9]+(?:_[a-z0-9]+)*$`)
var deviceNameRe = regexp.MustCompile(`^[a-z0-9]+(?:_[a-z0-9]+)*$`)

// parseDeviceCosts parses "source=name,source=name" into devices whose cost
// statistics are "<statistic source>:<name>_cost".
func parseDeviceCosts(spec, statSource string) ([]deviceCost, error) {
	var out []deviceCost
	seen := map[string]bool{}
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		src, name, ok := strings.Cut(item, "=")
		src, name = strings.TrimSpace(src), strings.TrimSpace(name)
		if !ok || !deviceSourceRe.MatchString(src) || !deviceNameRe.MatchString(name) {
			return nil, fmt.Errorf("HA_DEVICE_COSTS entry %q must look like sensor.energy_entity=device_name (lowercase letters, digits, underscores)", item)
		}
		if seen[name] {
			return nil, fmt.Errorf("HA_DEVICE_COSTS repeats the name %q", name)
		}
		seen[name] = true
		title := strings.ToUpper(name[:1]) + strings.ReplaceAll(name[1:], "_", " ")
		out = append(out, deviceCost{source: src, name: name, title: title, costID: statSource + ":" + name + "_cost"})
	}
	return out, nil
}

// withDevices enables per-device cost statistics. They are priced from the
// house's hours, so the whole-house cost statistic must be enabled.
func (h *haImporter) withDevices(devs []deviceCost) error {
	if len(devs) > 0 && h.costID == "" {
		return errors.New("HA_DEVICE_COSTS needs the house cost statistic; do not set HA_COST_STATISTIC_ID=off")
	}
	for _, d := range devs {
		if d.costID == h.costID || d.costID == h.statisticID || d.source == h.statisticID {
			return fmt.Errorf("HA_DEVICE_COSTS name %q collides with the house statistics", d.name)
		}
	}
	for _, d := range devs {
		if d.energyID != "" && (d.energyID == h.statisticID || d.energyID == h.costID) {
			return fmt.Errorf("device name %q collides with the house statistics", d.name)
		}
		for _, other := range h.devices {
			if other.costID == d.costID {
				return fmt.Errorf("device name %q is used twice", d.name)
			}
		}
	}
	h.devices = append(h.devices, devs...)
	return nil
}

// parseVMDevices parses lines of "name=<PromQL watts expression>" into devices
// metered in VictoriaMetrics. Their statistics are "<statistic source>:<name>_energy"
// and "<statistic source>:<name>_cost". The expression may contain "=" (label
// matchers), so only the first one splits the name.
func parseVMDevices(spec, statSource string) ([]deviceCost, error) {
	var out []deviceCost
	seen := map[string]bool{}
	for _, line := range strings.Split(spec, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		name, expr, ok := strings.Cut(line, "=")
		name, expr = strings.TrimSpace(name), strings.TrimSpace(expr)
		if !ok || !deviceNameRe.MatchString(name) || expr == "" {
			return nil, fmt.Errorf("VM_DEVICES line %q must look like device_name=<PromQL expression in watts> (name: lowercase letters, digits, underscores)", line)
		}
		if seen[name] {
			return nil, fmt.Errorf("VM_DEVICES repeats the name %q", name)
		}
		seen[name] = true
		out = append(out, deviceCost{
			name: name, title: strings.ToUpper(name[:1]) + strings.ReplaceAll(name[1:], "_", " "),
			promql: expr, energyID: statSource + ":" + name + "_energy", costID: statSource + ":" + name + "_cost",
		})
	}
	return out, nil
}

// withVM enables VictoriaMetrics as an energy source for the devices that need it.
func (h *haImporter) withVM(rawURL string) error {
	if rawURL == "" {
		return nil
	}
	c, err := newVMClient(rawURL)
	if err != nil {
		return err
	}
	h.vm = c
	return nil
}
