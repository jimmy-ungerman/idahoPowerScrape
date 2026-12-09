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
	Start int64    `json:"start"` // epoch milliseconds
	Sum   *float64 `json:"sum"`
}

// lastStat returns the newest stored hour at or after from, if any.
func (hc *haConn) lastStat(ctx context.Context, id, period string, from time.Time) (*statRow, error) {
	var res map[string][]statRow
	err := hc.call(ctx, map[string]any{
		"type":          "recorder/statistics_during_period",
		"start_time":    from.UTC().Format(time.RFC3339),
		"statistic_ids": []string{id},
		"period":        period,
		"types":         []string{"sum"},
	}, &res)
	if err != nil {
		return nil, err
	}
	rows := res[id]
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i].Sum != nil {
			return &rows[i], nil
		}
	}
	return nil, nil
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

// buildStats turns readings newer than lastStart into cumulative statistics
// continuing from baseSum. Readings must be in ascending order.
func buildStats(readings []Reading, lastStart time.Time, baseSum float64) []importStat {
	var out []importStat
	sum := baseSum
	for _, r := range readings {
		if !r.Start.After(lastStart) {
			continue
		}
		sum += r.KWh
		out = append(out, importStat{Start: r.Start.UTC().Format(time.RFC3339), State: sum, Sum: sum})
	}
	return out
}

// Import adds any hours Home Assistant doesn't have yet. Home Assistant is the
// source of truth for where the running total left off, so the service keeps no
// state of its own and can be restarted or rescheduled freely.
func (h *haImporter) Import(ctx context.Context, u *Usage) error {
	readings, err := normalizeReadings(u.Readings)
	if err != nil {
		return err
	}
	readings = readyPrefix(readings)
	if len(readings) == 0 {
		return nil
	}
	hc, err := h.connect(ctx)
	if err != nil {
		return err
	}
	defer hc.close()

	if err := h.importConsumption(ctx, hc, readings); err != nil {
		return err
	}
	if h.costID == "" {
		return nil
	}
	loc, err := time.LoadLocation(u.Timezone)
	if err != nil {
		return fmt.Errorf("timezone %q: %w", u.Timezone, err)
	}
	return h.importCost(ctx, hc, loc, readings)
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

// importConsumption adds the kWh hours Home Assistant doesn't have yet.
func (h *haImporter) importConsumption(ctx context.Context, hc *haConn, readings []Reading) error {
	meta, err := hc.metadata(ctx, h.statisticID)
	if err != nil {
		return fmt.Errorf("read statistic metadata: %w", err)
	}
	if meta != nil && (meta.Unit != "kWh" || !meta.HasSum) {
		return fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a kWh sum statistic. Use a different HA_STATISTIC_ID", h.statisticID, meta.Unit, meta.HasSum)
	}

	first := readings[0].Start
	var lastStart time.Time // zero: nothing imported yet
	var baseSum float64
	last, err := hc.lastStat(ctx, h.statisticID, "hour", first.Add(-baselineSlack))
	if err != nil {
		return fmt.Errorf("read existing statistics: %w", err)
	}
	switch {
	case last != nil:
		lastStart = time.UnixMilli(last.Start).UTC()
		baseSum = *last.Sum
		if lastStart.Before(first.Add(-time.Hour)) {
			log.Printf("home assistant: no readings for %s to %s; those hours stay missing",
				lastStart.Add(time.Hour).Format(time.RFC3339), first.Format(time.RFC3339))
		}
	case meta != nil:
		// Registered, but nothing near the window. Importing from zero would
		// make the running total drop and show as negative use.
		return fmt.Errorf("%s has statistics older than the fetched window; raise LOOKBACK_DAYS to cover the gap, or set a new HA_STATISTIC_ID to start a separate series and keep the old one", h.statisticID)
	}

	stats := buildStats(readings, lastStart, baseSum)
	if len(stats) == 0 {
		log.Print("home assistant: already up to date")
		return nil
	}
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

// commit imports stats and waits for the recorder to commit the newest row.
// Home Assistant only queues the write, so confirm the newest hour landed
// before calling the import done.
func (h *haImporter) commit(ctx context.Context, hc *haConn, metadata map[string]any, stats []importStat) error {
	id := metadata["statistic_id"].(string)
	if err := hc.call(ctx, map[string]any{
		"type":     "recorder/import_statistics",
		"metadata": metadata,
		"stats":    stats,
	}, nil); err != nil {
		return fmt.Errorf("import statistics: %w", err)
	}
	want := stats[len(stats)-1]
	wantStart, _ := time.Parse(time.RFC3339, want.Start)
	for i := 0; ; i++ {
		got, err := hc.lastStat(ctx, id, "hour", wantStart)
		if err != nil {
			return fmt.Errorf("verify import: %w", err)
		}
		if got != nil && got.Start == wantStart.UnixMilli() && math.Abs(*got.Sum-want.Sum) < 1e-6 {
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
	Rate       float64 // blended dollars per kWh paid for this hour
	MonthFirst bool    // local midnight on the 1st
}

// houseHours prices every stored whole-house hour from the start of from's
// calendar month. Tiers depend on the month's running total, so each hour is
// priced from the stored consumption of its month.
func (h *haImporter) houseHours(ctx context.Context, hc *haConn, loc *time.Location, from time.Time) ([]houseHour, error) {
	from = from.In(loc)
	monthStart := time.Date(from.Year(), from.Month(), 1, 0, 0, 0, 0, loc)
	changes, err := hc.hourlyChanges(ctx, h.statisticID, monthStart)
	if err != nil {
		return nil, fmt.Errorf("read consumption statistics: %w", err)
	}
	starts := make([]int64, 0, len(changes))
	for s := range changes {
		starts = append(starts, s)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })

	var out []houseHour
	var curMonth time.Month
	var mtd float64
	for _, s := range starts {
		t := time.UnixMilli(s).In(loc)
		if t.Month() != curMonth {
			curMonth, mtd = t.Month(), 0
		}
		kwh := changes[s]
		cost := energyCost(t.Month(), mtd, kwh)
		rate := energyCost(t.Month(), mtd, 1) // next kWh's price, for an idle hour
		if kwh > 0 {
			rate = cost / kwh
			mtd += kwh
		}
		out = append(out, houseHour{
			Start: t.UTC(), KWh: kwh, EnergyCost: cost, Rate: rate,
			MonthFirst: t.Day() == 1 && t.Hour() == 0,
		})
	}
	return out, nil
}

// costBase finds where a cost statistic's running total left off.
func (h *haImporter) costBase(ctx context.Context, hc *haConn, id string, from time.Time, slack time.Duration) (meta *statMeta, lastStart time.Time, baseSum float64, err error) {
	meta, err = hc.metadata(ctx, id)
	if err != nil {
		return nil, time.Time{}, 0, fmt.Errorf("read %s metadata: %w", id, err)
	}
	if meta != nil && (meta.Unit != costUnit || !meta.HasSum) {
		return nil, time.Time{}, 0, fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a %s sum statistic. Use a different id", id, meta.Unit, meta.HasSum, costUnit)
	}
	last, err := hc.lastStat(ctx, id, "hour", from.Add(-slack))
	if err != nil {
		return nil, time.Time{}, 0, fmt.Errorf("read existing %s statistics: %w", id, err)
	}
	switch {
	case last != nil:
		return meta, time.UnixMilli(last.Start).UTC(), *last.Sum, nil
	case meta != nil:
		return nil, time.Time{}, 0, fmt.Errorf("%s has statistics older than the fetched window; set a new id to start a separate series", id)
	}
	return meta, time.Time{}, 0, nil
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

// importCost prices the hours of the consumption statistic that the cost
// statistics don't cover yet: the whole house first, then each device.
func (h *haImporter) importCost(ctx context.Context, hc *haConn, loc *time.Location, readings []Reading) error {
	first := readings[0].Start
	_, lastStart, baseSum, err := h.costBase(ctx, hc, h.costID, first, baselineSlack)
	if err != nil {
		return err
	}
	// Price from the start of the first unpriced hour's month so the tier
	// position is right even when the window starts mid-month.
	t0 := first
	for _, r := range readings {
		if r.Start.After(lastStart) {
			t0 = r.Start
			break
		}
	}
	hours, err := h.houseHours(ctx, hc, loc, t0)
	if err != nil {
		return err
	}

	var stats []importStat
	sum := baseSum
	for _, hr := range hours {
		if !hr.Start.After(lastStart) {
			continue
		}
		cost := hr.EnergyCost
		// The service charge goes on the first hour of the billing month. A
		// first import that starts mid-month gets none for that part-month.
		if hr.MonthFirst {
			cost += serviceCharge()
		}
		sum += cost
		stats = append(stats, importStat{Start: hr.Start.Format(time.RFC3339), State: sum, Sum: sum})
	}
	if len(stats) > 0 {
		if err := h.commit(ctx, hc, costMetadata(h.source, h.costID, costStatisticName), stats); err != nil {
			return err
		}
		log.Printf("home assistant: imported %d hours to %s (running total $%.2f)", len(stats), h.costID, sum)
	}

	var errs []error
	for _, d := range h.devices {
		if err := h.importDeviceCost(ctx, hc, d, hours, first); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", d.name, err))
		}
	}
	return errors.Join(errs...)
}

// deviceCostSlack is how far back to look for a device cost series' last
// hour. A device can be idle (an EV charger) for a long time.
const deviceCostSlack = 31 * 24 * time.Hour

// importDeviceCost prices a device's hourly kWh at the house's blended rate
// for the same hour, so a device costs more once the house reaches a higher tier.
func (h *haImporter) importDeviceCost(ctx context.Context, hc *haConn, d deviceCost, hours []houseHour, first time.Time) error {
	_, lastStart, baseSum, err := h.costBase(ctx, hc, d.costID, first, deviceCostSlack)
	if err != nil {
		return err
	}
	if len(hours) == 0 {
		return nil
	}
	var changes map[int64]float64
	if d.promql != "" {
		changes, err = h.importVMEnergy(ctx, hc, d, hours[0].Start)
		if err != nil {
			return err
		}
	} else if changes, err = hc.hourlyChanges(ctx, d.source, hours[0].Start); err != nil {
		return fmt.Errorf("read %s statistics: %w", d.source, err)
	}
	if len(changes) == 0 {
		log.Printf("home assistant: no energy data for %s yet; skipping %s", d.name, d.costID)
		return nil
	}
	var stats []importStat
	sum := baseSum
	for _, hr := range hours {
		if !hr.Start.After(lastStart) {
			continue
		}
		kwh, ok := changes[hr.Start.UnixMilli()]
		if !ok {
			continue // the device has no reading for this hour
		}
		if kwh > 0 {
			sum += kwh * hr.Rate
		}
		stats = append(stats, importStat{Start: hr.Start.Format(time.RFC3339), State: sum, Sum: sum})
	}
	if len(stats) == 0 {
		return nil
	}
	if err := h.commit(ctx, hc, costMetadata(h.source, d.costID, d.title+" cost"), stats); err != nil {
		return err
	}
	log.Printf("home assistant: imported %d hours to %s (running total $%.2f)", len(stats), d.costID, sum)
	return nil
}

// importVMEnergy reads a device's hourly kWh from VictoriaMetrics from the hour
// starting at from through the last complete hour, imports the hours Home
// Assistant doesn't have yet as the device's energy statistic, and returns all
// the hours read so they can be priced.
func (h *haImporter) importVMEnergy(ctx context.Context, hc *haConn, d deviceCost, from time.Time) (map[int64]float64, error) {
	if h.vm == nil {
		return nil, errors.New("VM_URL is not set")
	}
	meta, err := hc.metadata(ctx, d.energyID)
	if err != nil {
		return nil, fmt.Errorf("read %s metadata: %w", d.energyID, err)
	}
	if meta != nil && (meta.Unit != "kWh" || !meta.HasSum) {
		return nil, fmt.Errorf("%s already exists in Home Assistant with unit %q (has_sum=%v); it must be a kWh sum statistic", d.energyID, meta.Unit, meta.HasSum)
	}
	last, err := hc.lastStat(ctx, d.energyID, "hour", from.Add(-deviceCostSlack))
	if err != nil {
		return nil, fmt.Errorf("read existing %s statistics: %w", d.energyID, err)
	}
	var lastStart time.Time
	var baseSum float64
	switch {
	case last != nil:
		lastStart, baseSum = time.UnixMilli(last.Start).UTC(), *last.Sum
	case meta != nil:
		return nil, fmt.Errorf("%s has statistics older than the fetched window; set a new id to start a separate series", d.energyID)
	}
	newest := h.now().UTC().Truncate(time.Hour).Add(-time.Hour) // the last complete hour
	kwh, err := h.vm.hourlyKWh(ctx, d.promql, from, newest)
	if err != nil {
		return nil, err
	}
	starts := make([]int64, 0, len(kwh))
	for s := range kwh {
		starts = append(starts, s)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	var stats []importStat
	sum := baseSum
	for _, s := range starts {
		t := time.UnixMilli(s).UTC()
		if !t.After(lastStart) {
			continue
		}
		sum += kwh[s]
		stats = append(stats, importStat{Start: t.Format(time.RFC3339), State: sum, Sum: sum})
	}
	if len(stats) == 0 {
		return kwh, nil
	}
	md := map[string]any{
		"mean_type":           0,
		"has_sum":             true,
		"name":                d.title + " energy",
		"source":              h.source,
		"statistic_id":        d.energyID,
		"unit_class":          "energy",
		"unit_of_measurement": "kWh",
	}
	if err := h.commit(ctx, hc, md, stats); err != nil {
		return nil, err
	}
	log.Printf("home assistant: imported %d hours to %s (running total %.3f kWh)", len(stats), d.energyID, sum)
	return kwh, nil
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
