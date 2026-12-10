---
name: reviewing-pull-requests
description: Review pull requests to idahoPowerScrape, a single-package Go service that scrapes Idaho Power hourly usage, imports it and its tiered cost into Home Assistant, and exposes /usage, /health and /metrics. Use for any PR in this repository.
---

# Reviewing pull requests

This service logs in to a real utility portal with the owner's credentials, holds a Home Assistant
admin token, and writes long-term statistics that cannot easily be undone. Review for things that
leak a secret, corrupt a statistic, or break the money math. Skip style that `go vet` and `gofmt`
already cover.

Report only problems you can point to in the diff, with the file, the line and the input that
triggers it. If you cannot show how it fails, leave it out. Prefer few findings you are sure of.

## Layout

One `package main`, flat files, no subpackages:

| File | Owns |
|---|---|
| `client.go` | Portal login (OIDC with auto-submitted `form_post` pages), usage provider hand-off, hourly readings |
| `main.go` | Config, poll loop and retry schedule, `cache`, `/usage`, `/health`, `/health/scrape`, bearer auth |
| `ha.go` | Home Assistant websocket import, statistic safety checks, month-to-date, device costs |
| `vm.go` | VictoriaMetrics reads for `VM_DEVICES` |
| `pricing.go` | Tier limits, rates, adjustments, rider, service charge |
| `metrics.go` | `/metrics` Prometheus gauges |

Every `*.go` file has a `*_test.go` beside it. The Dockerfile copies `*.go` only, so a new
subdirectory or non-Go file the binary needs at run time will not ship.

## What to check, in priority order

### 1. Secrets must not leak

- **Request URLs in errors.** `net/http` wraps failures in `*url.Error`, whose text includes the
  full URL. The usage provider's URLs carry a one-time `enc` value and a session token in the query
  string. Any new outbound call must go through `redactURLError` or otherwise strip the URL before
  the error is logged, stored in `cache.err` / `cache.importErr`, or returned from `/usage`.
- **Logs and responses.** `IDAHO_POWER_PASSWORD`, `API_TOKEN`, `HA_TOKEN`, session tokens and the
  `Authorization` header must never reach `log.Printf`, an error string, a JSON body or a metric
  label. Check new `%v` / `%+v` of requests, responses and config structs.
- **`/metrics` and `/health` are unauthenticated.** They may expose flags, timestamps and the
  month-to-date total only. No readings, error text, device names, entity IDs, URLs or hostnames.
  A new metric label whose value comes from config or an upstream response is a finding.
- **Bearer auth.** `/usage` and `/health/scrape` must call `authorize`. Token comparison must stay
  constant-time (`tokenMatches`). A new authenticated endpoint that skips `authorize` is a finding.

### 2. Home Assistant import must not corrupt statistics

Statistics are external long-term statistics keyed by `source:name`; a wrong write shows up as
negative or doubled energy in the dashboard and is hard to repair.

- The running `sum` continues from Home Assistant's last stored hour. There is no local state. Do
  not add state that must survive a restart for correctness.
- Only hours newer than the last stored hour are imported. Changes to the window, gap (48h), late
  hour (72h) or minimum lookback logic need a test for each boundary and must keep the rule that a
  stale series fails rather than restarting the total at zero.
- Hours are stamped when they happened (UTC hour starts), not when scraped.
- The importer must keep refusing an existing statistic that is not a kWh sum, must keep
  `CheckRedirect` returning `http.ErrUseLastResponse` (the admin token must never follow a
  redirect), and must keep confirming the newest hour is visible before reporting success.
- `http://` is allowed only for loopback unless `HA_ALLOW_INSECURE=true`. `HA_URL` must not carry
  credentials or a query string.
- Home Assistant's import metadata uses `mean_type` and `unit_class` (Core 2025.11+). A change to
  the metadata that older or newer cores would reject needs the README requirement updated.
- Websocket code: every read and write needs a context or deadline, connections must be closed on
  every path, and message IDs must match their responses.

### 3. Pricing math

`pricing.go` has no I/O and is the easiest place to be silently wrong by cents.

- Rates apply per **calendar month**, to the **month-to-date** total, with separate summer
  (June to September) and non-summer tables. Check month boundaries and the summer edge months
  (May/June, September/October), and the time zone used to decide the month.
- An hour that crosses a tier boundary is split, not priced at one tier. The split must sum back
  to the same kWh.
- Adjustments (power cost, fixed cost, kWh tax, BPA credit) apply to every kWh. The Energy
  Efficiency rider applies to the service charge plus the **tiered** energy only, not to the
  adjustments. The $15.00 service charge lands once, on the first hour of each calendar month, and
  not on the first import of a part-month.
- Device costs are priced at the **house's** blended rate for that hour and carry no service
  charge. A device hour must not be priced before the house's hour is published.
- A rate change must update the constants, the pricing tests (with the new expected dollars worked
  out by hand, not copied from the code's output) and the README's Cost section together. Rates that
  were fitted from bills rather than published should say so in the comment.
- Float handling: cost is summed over many hours, so look for accumulation across tier boundaries,
  negative kWh, NaN or Inf entering a statistic, and values compared with `==`.

### 4. Scraper and polling behaviour

- The login flow is tested against a local fake, not the real site. A PR that changes parsing
  (`goquery` selectors, form field names, redirect handling) should say how it was checked against
  the real portal, and the fake in the tests should change with it.
- Idaho Power publishes about once a day, a few days behind. Do not shorten `pollInterval` (6h) or
  the retry schedule (1m, 5m, 15m) without a reason; the portal is someone's real account.
- `scrapeFreshness` (`pollInterval` + 15m) and the README's `6h15m` for `/health/scrape` must
  agree. Same for `LOOKBACK_DAYS` (1 to 31, default 7).
- Shared state lives in `cache` behind its `RWMutex`. Reads need `RLock`, writes `Lock`, and no
  network call may happen while the lock is held. Flag a new field written outside the lock.
- HTTP clients need timeouts. Response bodies must be closed and bounded where the source is
  untrusted (`io.LimitReader`).

### 5. Config and docs stay in step

- A new or changed environment variable needs a row in the README's Configuration table with the
  same default and validation as the code. Invalid values should be logged and fall back, as
  `lookbackDays` does, not crash the poll loop.
- A new or changed endpoint, JSON field or metric needs the README's Endpoints section updated.
  Removing or renaming an existing JSON field or metric is a breaking change for dashboards and
  alerts, and the commit type should say so.
- A new statistic ID needs the README's Home Assistant or Cost section updated.

### 6. Tests

`go test -race ./...` and `go vet ./...` are what CI runs, and both can pass with tests that cannot
fail. Check that each changed branch is protected, not just covered.

- **Coverage of new logic.** New logic in `ha.go`, `pricing.go` or `client.go` without a test in the
  matching `_test.go` is worth a finding when the logic has a branch that can fail silently.
- **Would it fail?** For each new test, name the line of production code whose removal or inversion
  makes it fail. If you cannot, the test does not protect that line. The `test-reviewer` agent
  (`.agents/agents/test-reviewer.md`) does this by mutating a scratch copy; run it on any PR that
  adds or changes tests, and on any PR that adds logic without them.
- **Assertions depend on the branch.** Flag tests that only assert "no panic", "ran once", or
  `err != nil` where the error text or type distinguishes the failure, and comments or names that
  promise an outcome (the other device still imports, the total continues) that nothing asserts.
- **Expected money is worked out by hand.** An absolute dollar amount copied from `energyCost` or
  `serviceCharge` output proves nothing. Show the arithmetic in a comment. Relational checks
  (parts sum to the whole, a clamp equals the zero case) may call the function.
- **Deterministic.** No real network, no real clock where the result depends on the date (pass
  `time.Time` in, as `MonthToDate` does), no sleeps or short real timeouts to wait on goroutines.
  Use an already-done context or a hook on the fake instead.
- **Setup errors are checked.** A discarded error from fixture setup (`withDevices`, `withVM`,
  `json.Unmarshal`) can make a test pass for the wrong reason.
- **Boundaries.** Prefer a table test with each side of every threshold (tier limits, summer
  months, 48h gap, 72h late hour, poll and retry delays) over one happy-path assertion.
- **Hard rules have a test.** Secrets stripped from errors, redirects refused, a stale series
  failing rather than restarting at zero, newest-hour readback, no network call under the `cache`
  lock. A change near one of these without a test that would catch its removal is blocking.
- **Fakes track the real shape.** If parsing or request shapes changed, the `httptest` fake
  (`fakeIdahoPower`, `fakeHA`, `newFakeVM`) must change with them, and the PR should say how the
  change was checked against the real portal.

## Commits and release

Releases are cut by semantic-release from conventional commits on `main`, and a CI comment previews
the next version. Check the PR's commits:

- `feat:` is a minor, `fix:`, `perf:`, `revert:`, `build:` and `chore(deps):` are patches, and
  `!` or a `BREAKING CHANGE` footer is a major.
- The type must match the change. A new endpoint, field or env var is `feat`. A behaviour fix is
  `fix`. A change to `/usage` or `/metrics` output that removes or renames something is breaking.
- `docs`, `test`, `refactor`, `ci` and `style` do not release. A PR that changes runtime behaviour
  under one of those types will not ship. Say so.
- Renovate PRs (`chore(deps)`) touch `go.mod`, `go.sum`, workflow action versions or the Go version.
  Review those for a major version jump, a changed API the code calls, and a Go version that the
  Dockerfile's `golang:` tag and `go.mod` no longer agree on.

## What not to flag

- Gofmt-level style, naming taste, or comments that restate the code.
- Flat single-package layout. It is intended.
- Missing features the README already lists as not done (export / solar readings are fetched but
  not imported).
- Calendar-month tier resets differing from the bill by a few days. It is documented.
- Anything that cannot be tied to a line of the diff.

## Output

Lead with whether the change is safe to merge, then list findings most severe first. For each: the
file and line, what goes wrong, the input or state that triggers it, and a concrete fix. Mark
secrets leaks, statistic corruption and wrong money as blocking. Everything else is a suggestion.
