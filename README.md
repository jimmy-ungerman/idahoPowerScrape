# Idaho Power Scrape

Reads your hourly electricity use (kWh) from Idaho Power's My Account and serves it as JSON, as a
stopgap for importing into Home Assistant's energy dashboard.

Idaho Power publishes meter data about once a day, a few days behind. This is not a live power
reading.

> **Prototype.** The login and hand-off flow is tested against a local fake that mimics the shape
> observed in a browser, not against the real site. Run `once` (below) first.

## Try it

```bash
IDAHO_POWER_USERNAME=you@example.com IDAHO_POWER_PASSWORD=... go run . once
```

## Configuration

| Variable | Required | Description |
|---|---|---|
| `IDAHO_POWER_USERNAME` | yes | My Account email or username |
| `IDAHO_POWER_PASSWORD` | yes | My Account password |
| `API_TOKEN` | yes | Bearer token required by `/usage` and `/health/scrape` |
| `LOOKBACK_DAYS` | no | Days of hourly data to fetch, 1-31 (default `7`) |
| `PORT` | no | Listen port (default `5124`) |

## Endpoints

- `GET /usage` — `readings` (hourly kWh, UTC start times), `daily` totals, `total_kwh` for the
  window, `data_through`, `timezone`, `updated_at`, `stale`. Requires `Authorization: Bearer <API_TOKEN>`.
- `GET /health` — liveness; unauthenticated.
- `GET /health/scrape` — fails if the last scrape errored or the data is older than 6h15m. Requires the bearer token.

The portal is polled every 6 hours; failed scrapes are retried after 1, 5 and 15 minutes.

## How it works

1. Opening `tools.idahopower.com/MyAccount/Usage` redirects to the sign-in form at
   `auth.idahopower.com` (OpenID Connect). The client posts the credentials and follows any
   auto-submitted `form_post` pages back to My Account.
2. The usage page then redirects to a third-party usage provider with a one-time `enc` value.
3. `GetPageParameters?enc=` returns a session token. Its base64 form authorises the JSON API
   (`ConsumptionV3/Init` and `ConsumptionV3/Data`, hourly `houravg` chart); no cookies are needed.

## Home Assistant

Home Assistant's energy dashboard needs long-term statistics with the real hour each value belongs
to. A plain REST sensor would record each value at poll time, days late. Importing `readings` as
backdated statistics (for example with `recorder.import_statistics`) is the next step and is not
built yet.
