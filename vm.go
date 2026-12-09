package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// vmClient reads hourly energy from VictoriaMetrics (or any Prometheus-compatible
// API) for devices that are metered there rather than in Home Assistant.
type vmClient struct {
	base *url.URL
	http *http.Client
}

func newVMClient(raw string) (*vmClient, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("VM_URL must be an http:// or https:// URL")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("VM_URL must not contain credentials, a query string or a fragment")
	}
	return &vmClient{
		base: u,
		http: &http.Client{
			Timeout:       20 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// hourlyKWh returns the kWh used in each hour from the hour starting at first
// through the hour starting at last, keyed by hour start in epoch milliseconds.
// powerWatts is a PromQL expression for the device's power in watts; an hour's
// energy is its average over the hour. Hours with no samples are left out.
func (v *vmClient) hourlyKWh(ctx context.Context, powerWatts string, first, last time.Time) (map[int64]float64, error) {
	if last.Before(first) {
		return map[int64]float64{}, nil
	}
	q := url.Values{
		// Evaluated at each hour's end, so a value at T covers the hour before T.
		"query": {"avg_over_time((" + powerWatts + ")[1h:30s]) / 1000"},
		"start": {strconv.FormatInt(first.Add(time.Hour).Unix(), 10)},
		"end":   {strconv.FormatInt(last.Add(time.Hour).Unix(), 10)},
		"step":  {"3600"},
	}
	u := *v.base
	u.Path += "/api/v1/query_range"
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("build VictoriaMetrics request")
	}
	resp, err := v.http.Do(req)
	if err != nil {
		// Keep the cause, not the URL: the query carries the expression.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, fmt.Errorf("query VictoriaMetrics: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("read VictoriaMetrics response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("query VictoriaMetrics: status %d", resp.StatusCode)
	}
	var out struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("decode VictoriaMetrics response: %w", err)
	}
	if out.Status != "success" {
		return nil, fmt.Errorf("VictoriaMetrics rejected the query: %s", out.Error)
	}
	if len(out.Data.Result) > 1 {
		return nil, fmt.Errorf("the expression matches %d series; it must return one (use sum(...))", len(out.Data.Result))
	}
	res := map[int64]float64{}
	if len(out.Data.Result) == 0 {
		return res, nil
	}
	for _, p := range out.Data.Result[0].Values {
		var ts float64
		var vs string
		if json.Unmarshal(p[0], &ts) != nil || json.Unmarshal(p[1], &vs) != nil {
			return nil, errors.New("unexpected VictoriaMetrics sample format")
		}
		kwh, err := strconv.ParseFloat(vs, 64)
		if err != nil || kwh < 0 || kwh != kwh {
			continue // NaN or negative: no usable reading for this hour
		}
		res[(int64(ts)-3600)*1000] = kwh
	}
	return res, nil
}
