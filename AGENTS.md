# AGENTS.md

Guidance for AI agents working in this repository.

## What this is

A single Go service that logs in to Idaho Power's My Account portal, scrapes hourly electricity
usage (kWh), serves it over HTTP (`/usage`, `/health`, `/health/scrape`, `/metrics`), and imports
it plus a tiered cost statistic into Home Assistant. It runs against a real utility account with
real credentials and writes long-term statistics that are hard to undo — treat correctness,
secrets, and the money math with care.

Read `README.md` first; it documents every environment variable, endpoint, and behavior.

## Layout

One `package main`, flat files, no subpackages. This is intentional — do not restructure into
packages or add directories.

| File | Owns |
|---|---|
| `client.go` | Portal login (OIDC with auto-submitted `form_post` pages), usage provider hand-off, hourly readings |
| `main.go` | Config, poll loop and retry schedule, `cache`, HTTP endpoints, bearer auth |
| `ha.go` | Home Assistant websocket import, statistic safety checks, month-to-date, device costs |
| `vm.go` | VictoriaMetrics reads for `VM_DEVICES` |
| `pricing.go` | Tier limits, rates, adjustments, rider, service charge (pure math, no I/O) |
| `metrics.go` | `/metrics` Prometheus gauges |

Every `*.go` file has a `*_test.go` beside it. The Dockerfile copies `*.go` only, so a new
subdirectory or non-Go file the binary needs at run time will not ship.

## Commands

```bash
go vet ./...          # CI gate 1
go test -race ./...   # CI gate 2 (what CI runs; both must pass)
gofmt -l .            # keep formatting clean; CI does not enforce it, but do not commit unformatted code

# Try credentials without the server (prints JSON, never imports):
IDAHO_POWER_USERNAME=you@example.com IDAHO_POWER_PASSWORD=... go run . once

# Run the long-lived service locally:
IDAHO_POWER_USERNAME=... IDAHO_POWER_PASSWORD=... API_TOKEN=... go run .
```

There is no Makefile, linter config, or formatter config beyond `gofmt`. Go version comes from
`go.mod` (currently 1.27); the Dockerfile's `golang:` tag must agree with it.

## Tests

- Deterministic only: no real network, no real clock where the result depends on the date (pass
  `time.Time` in, as `MonthToDate` does), no sleeps to wait for goroutines.
- External services are faked with `httptest` servers that mimic the real shape (see
  `fakeIdahoPower` in `main_test.go`). If you change parsing or request shapes, update the fake
  too.
- Prefer table tests with boundary cases over a single happy-path assertion. New logic in
  `ha.go`, `pricing.go`, or `client.go` with a branch that can fail silently needs a test.
- A test must fail if the code it covers is wrong. After writing or changing tests, run the
  `test-reviewer` agent (`.agents/agents/test-reviewer.md`); it mutates a scratch copy of the
  repo and reports tests that still pass. Coverage percentage alone does not count.
- The login flow is tested against a local fake, never the real site. A change to parsing
  (`goquery` selectors, form fields, redirect handling) should say in the PR how it was checked
  against the real portal.

## Hard rules

These are the things that cause real damage when broken. The `reviewing-pull-requests` skill
(`.agents/skills/reviewing-pull-requests/SKILL.md`) has the full review checklist.

1. **Secrets never leak.** `IDAHO_POWER_PASSWORD`, `API_TOKEN`, `HA_TOKEN`, session tokens, and
   the `Authorization` header must never reach logs, error strings, JSON bodies, or metric
   labels. Usage-provider URLs carry one-time `enc` values and session tokens in the query
   string: any new outbound call must go through `redactURLError` or otherwise strip the URL
   before the error is logged or returned. `/metrics` and `/health` are unauthenticated and may
   expose only flags, timestamps, and the month-to-date total.
2. **The Home Assistant import must not corrupt statistics.** The running `sum` continues from
   HA's last stored hour; there is no local state and none may be added for correctness. Only
   hours newer than the last stored hour are imported. A stale series fails rather than
   restarting the total at zero. Keep `CheckRedirect` refusing redirects, keep the kWh-sum
   validation, and keep confirming the newest hour is visible before reporting success.
3. **Pricing math is exact.** Rates apply per calendar month to the month-to-date total, with
   separate summer/non-summer tables; tier-crossing hours are split and the split sums back to
   the same kWh. A rate change updates `pricing.go`, the pricing tests (expected dollars worked
   out by hand, not copied from code output), and the README's Cost section together.
4. **Shared state lives in `cache` behind its `RWMutex`.** Reads take `RLock`, writes `Lock`,
   and no network call happens while the lock is held.
5. **Do not shorten `pollInterval` (6h) or the retry schedule (1m, 5m, 15m)** without a real
   reason; the portal is someone's real account and publishes about once a day. `scrapeFreshness`
   and the README's `6h15m` must agree.
6. **HTTP clients need timeouts.** Response bodies are closed and bounded (`io.LimitReader`)
   where the source is untrusted.

## Docs stay in step

- A new or changed environment variable needs a row in the README's Configuration table with the
  same default and validation as the code. Invalid values are logged and fall back (as
  `lookbackDays` does), never crash the poll loop.
- A new or changed endpoint, JSON field, or metric needs the README's Endpoints section updated.
  Removing or renaming an existing JSON field or metric is a breaking change for dashboards and
  alerts — say so in the commit.
- A new statistic ID needs the README's Home Assistant or Cost section updated.

## Commits and releases

Releases are cut automatically by semantic-release from conventional commits on `main`. The
commit type decides what ships:

- `feat:` → minor. `fix:`, `perf:`, `revert:`, `build:`, `chore(deps):` → patch.
  `!` or a `BREAKING CHANGE` footer → major.
- `docs`, `test`, `refactor`, `ci`, `style` do not release. A PR that changes runtime behavior
  under one of those types will not ship — use the right type.
- Match the type to the change: a new endpoint, field, or env var is `feat`; a behavior fix is
  `fix`.

Branches are short-lived feature/fix branches (`feat/...`, `fix/...`) merged to `main` via PR.
CI runs `go vet ./...`, `go test -race ./...`, and a Docker build on every PR to `main`.

## Renovate PRs

Renovate (`chore(deps)`) bumps `go.mod`/`go.sum`, workflow action versions, and the Go version.
When touching these: check for major version jumps, changed APIs the code calls, and that the
Dockerfile's `golang:` tag still agrees with `go.mod`.