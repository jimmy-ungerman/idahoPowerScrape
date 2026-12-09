package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	defaultStatisticID = "idaho_power:grid_consumption"
	statisticName      = "Idaho Power grid consumption"

	// haReadLimit bounds a single websocket message from Home Assistant.
	haReadLimit = 8 << 20

	// How far back to look for the previous import's last hour. The data is
	// days behind and polled every few hours, so the last imported hour is
	// always close to the start of the fetched window.
	baselineSlack = 48 * time.Hour

	// A statistic that exists but is older than the slack is searched for this
	// far back, to tell "first import" from "gap too large to continue safely".
	historyLookback = 5 * 365 * 24 * time.Hour
)

// externalStatisticRe matches an external statistic id: "<source>:<name>".
// The part before the colon is the statistic's source.
var externalStatisticRe = regexp.MustCompile(`^([a-z0-9_]+):([a-z0-9_]+)$`)

// haImporter pushes hourly usage into Home Assistant's long-term statistics so
// each hour is recorded when it happened, not when it was scraped. That is what
// the energy dashboard needs.
type haImporter struct {
	wsURL       string
	token       string
	statisticID string
	source      string
}

// newHAImporter returns nil (import disabled) when baseURL is empty.
func newHAImporter(baseURL, token, statisticID string) (*haImporter, error) {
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
		return nil, fmt.Errorf("HA_URL %q is not a valid URL", baseURL)
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return nil, fmt.Errorf("HA_URL %q must start with http:// or https://", baseURL)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/api/websocket"
	return &haImporter{wsURL: u.String(), token: token, statisticID: statisticID, source: m[1]}, nil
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
	c, _, err := websocket.Dial(ctx, h.wsURL, nil)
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
	if len(u.Readings) == 0 {
		return nil
	}
	hc, err := h.connect(ctx)
	if err != nil {
		return err
	}
	defer hc.close()

	first := u.Readings[0].Start
	var lastStart time.Time // zero: nothing imported yet
	var baseSum float64
	last, err := hc.lastStat(ctx, h.statisticID, "hour", first.Add(-baselineSlack))
	if err != nil {
		return fmt.Errorf("read existing statistics: %w", err)
	}
	if last != nil {
		lastStart = time.UnixMilli(last.Start).UTC()
		baseSum = *last.Sum
		if lastStart.Before(first.Add(-time.Hour)) {
			log.Printf("home assistant: no readings for %s to %s; those hours stay missing",
				lastStart.Add(time.Hour).Format(time.RFC3339), first.Format(time.RFC3339))
		}
	} else {
		// Nothing near the window: either a first import, or Home Assistant has
		// older statistics we can't continue from. Importing from zero in the
		// second case would make the running total drop and show as negative use.
		old, err := hc.lastStat(ctx, h.statisticID, "month", time.Now().Add(-historyLookback))
		if err != nil {
			return fmt.Errorf("read existing statistics: %w", err)
		}
		if old != nil {
			return fmt.Errorf("%s has statistics older than the fetched window; raise LOOKBACK_DAYS to cover the gap or remove the old statistic in Home Assistant", h.statisticID)
		}
	}

	stats := buildStats(u.Readings, lastStart, baseSum)
	if len(stats) == 0 {
		log.Print("home assistant: already up to date")
		return nil
	}
	err = hc.call(ctx, map[string]any{
		"type": "recorder/import_statistics",
		"metadata": map[string]any{
			"mean_type":           0,
			"has_sum":             true,
			"name":                statisticName,
			"source":              h.source,
			"statistic_id":        h.statisticID,
			"unit_class":          "energy",
			"unit_of_measurement": "kWh",
		},
		"stats": stats,
	}, nil)
	if err != nil {
		return fmt.Errorf("import statistics: %w", err)
	}
	log.Printf("home assistant: imported %d hours to %s (running total %.3f kWh)", len(stats), h.statisticID, stats[len(stats)-1].Sum)
	return nil
}
