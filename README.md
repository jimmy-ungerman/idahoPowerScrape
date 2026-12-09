# Idaho Power Scrape

Reads your hourly electricity use (kWh) from Idaho Power's My Account, serves it as JSON, and can
import it into Home Assistant's energy dashboard.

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
| `HA_URL` | no | Home Assistant base URL, e.g. `http://homeassistant.local:8123`. Unset disables the import |
| `HA_TOKEN` | if `HA_URL` | Long-lived access token of an admin user (Profile → Security) |
| `HA_STATISTIC_ID` | no | Statistic to import into, `source:name` (default `idaho_power:grid_consumption`) |

## Endpoints

- `GET /usage` — `readings` (hourly kWh, UTC start times), `daily` totals, `total_kwh` for the
  window, `data_through`, `timezone`, `updated_at`, `stale`, and `ha_imported_at` / `ha_import_error`
  when the Home Assistant import is enabled. Requires `Authorization: Bearer <API_TOKEN>`.
- `GET /health` — liveness; unauthenticated.
- `GET /health/scrape` — fails if the last scrape or Home Assistant import errored, or the data is older than 6h15m. Requires the bearer token.

The portal is polled every 6 hours; failed scrapes are retried after 1, 5 and 15 minutes.

## How it works

1. Opening `tools.idahopower.com/MyAccount/Usage` redirects to the sign-in form at
   `auth.idahopower.com` (OpenID Connect). The client posts the credentials and follows any
   auto-submitted `form_post` pages back to My Account.
2. The usage page then redirects to a third-party usage provider with a one-time `enc` value.
3. `GetPageParameters?enc=` returns a session token. Its base64 form authorises the JSON API
   (`ConsumptionV3/Init` and `ConsumptionV3/Data`, hourly `houravg` chart); no cookies are needed.

## Home Assistant

Set `HA_URL` and `HA_TOKEN` and, after each scrape, the service pushes new hours into Home Assistant
as an external long-term statistic (`recorder/import_statistics` over the websocket API). Each hour
is recorded when it happened, not when it was scraped, which is what the energy dashboard needs.

1. In Home Assistant, create a long-lived access token on an **admin** user's profile.
2. Run the service with `HA_URL` and `HA_TOKEN` set. Within one poll the statistic
   `idaho_power:grid_consumption` appears.
3. In **Settings → Dashboards → Energy → Add consumption**, choose **Idaho Power grid consumption**.

How it behaves:

- **No local state.** The statistic's running total (`sum`) continues from Home Assistant's last
  stored hour, so restarts and rescheduling are safe. Only hours newer than that are imported.
- **First import** starts the total at zero at the oldest fetched hour. Raise `LOOKBACK_DAYS`
  (max 31) before the first run to backfill more history.
- **Gaps.** If the service is down longer than the lookback window, those hours are missing. If
  Home Assistant holds older statistics from before the window, the import refuses to restart the
  total at zero (which would show as negative use) and fails with a message to raise `LOOKBACK_DAYS`
  or delete the old statistic.
- **Failures** are retried after 1, 5 and 15 minutes, shown as `ha_import_error` on `/usage`, and
  fail `/health/scrape`.
- Only consumption is imported. Export (solar) readings are fetched but not yet imported.
- The data lags about 3 days, so the dashboard's most recent days fill in late.
