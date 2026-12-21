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
| `HA_URL` | no | Home Assistant base URL, e.g. `https://homeassistant.example.com`. Unset disables the import. Must not contain credentials or a query string |
| `HA_ALLOW_INSECURE` | no | Set `true` to allow plain `http://` to a non-loopback host. The admin token is then sent unencrypted, so only use it on a network you trust |
| `HA_TOKEN` | if `HA_URL` | Long-lived access token of an admin user (Profile → Security) |
| `HA_COST_STATISTIC_ID` | no | Cost statistic, `source:name` with the same source as `HA_STATISTIC_ID` (default `<source>:grid_cost`). Set `off` to disable the cost import |
| `HA_DEVICE_COSTS` | no | Comma-separated `energy_entity=name` pairs, e.g. `sensor.rack_energy=homelab_rack`. Each gets a cost statistic `<source>:<name>_cost`. See Device costs |
| `VM_URL` | no | VictoriaMetrics (or Prometheus API) base URL, e.g. `http://vmsingle-victoria-metrics.o11y.svc.cluster.local:8428`. Needed for `VM_DEVICES` |
| `VM_DEVICES` | no | One `name=<PromQL expression in watts>` per line, for devices metered in VictoriaMetrics. See Device costs |
| `HA_STATISTIC_ID` | no | Statistic to import into, `source:name` (default `idaho_power:grid_consumption`) |

## Endpoints

- `GET /usage` — `readings` (hourly kWh, UTC start times), `daily` totals, `total_kwh` for the
  window, `month_to_date_kwh` and `month_to_date_month` (the kWh Home Assistant stores for the
  current calendar month, so something else can tell which tier the month is in; ignore it when the
  month is not the current one), `month_to_date_stale` (the latest import or month-to-date read failed, so the
  total is from an earlier one; don't pick a tier from it), `data_through`, `timezone`, `updated_at`, `stale`, and `ha_imported_at` / `ha_import_error` / `ha_backfilled_hours`
  when the Home Assistant import is enabled. Requires `Authorization: Bearer <API_TOKEN>`.
- `GET /health` — liveness; unauthenticated.
- `GET /metrics` — Prometheus gauges: `idahopowerscrape_scrape_ok`, `idahopowerscrape_import_ok`, and
  `..._last_scrape_success_timestamp_seconds`, `..._last_import_success_timestamp_seconds`,
  `..._data_through_timestamp_seconds` (the end of the newest hour fetched from Idaho Power), `..._ha_data_through_timestamp_seconds` (the end of the newest hour stored in
  Home Assistant; see Missing data below), `..._backfill_detected` (1 if the last successful import, or one
  still being retried, filled in late hours; the count is `ha_backfilled_hours` on `/usage`), `..._month_to_date_ok` (0 when the month
  total is stale after a failed import or read), and `idahopowerscrape_month_to_date_kwh{month}`. Unauthenticated: only flags, timestamps and the month total, no readings or error text. Alert on these.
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

0. Requires Home Assistant Core **2025.11 or later** (the import metadata uses `mean_type` and
   `unit_class`, which earlier releases reject).
1. In Home Assistant, create a long-lived access token on an **admin** user's profile.
2. Run the long-lived service (`go run .` or the container) with `HA_URL` and `HA_TOKEN` set.
   `go run . once` only prints JSON and never imports. Within one poll the statistic
   `idaho_power:grid_consumption` appears.
3. In **Settings → Dashboards → Energy → Add consumption**, choose **Idaho Power grid consumption**.

How it behaves:

- **No local state.** The statistic's running total (`sum`) continues from Home Assistant's last
  stored hour, so restarts and rescheduling are safe. Hours newer than that are appended; hours the
  utility publishes late before it are backfilled (see Backfills below).
- **First import** starts the total at zero at the oldest fetched hour. Raise `LOOKBACK_DAYS`
  (max 31) before the first run to backfill more history.
- **Gaps.** If the newest stored hour is up to 48 hours before the fetched window, the total
  continues and the missing hours stay missing. If it is older, or the statistic is registered but
  has no recent rows, the import refuses to restart the total at zero (which would show as negative
  use) and fails. Raise `LOOKBACK_DAYS` (max 31) to cover the gap, or, if it is larger, set a new
  `HA_STATISTIC_ID` to start a separate series and keep the old one.
- **Late hours.** If an hour in the middle of the fetched window is still unpublished, later hours
  wait until it arrives so none is skipped. Gaps older than 72 hours are treated as permanent. With the import enabled the lookback is at least 5 days so held-back hours stay in the window.
- **Backfills.** Idaho Power sometimes publishes an hour days late. When a fetched hour has no row
  in Home Assistant, the import inserts it and rewrites the stored rows after it with shifted sums,
  so the running total stays continuous and the Energy dashboard never shows a negative bar or a
  spike at the boundary. An hour Home Assistant already has is never changed. The cost statistic is
  re-priced from the missing hour to the end of that calendar month, because the extra kWh move the
  month's tier position; other months keep their recorded charges and only their running total
  shifts. A cost write that failed is retried the same way, for up to 31 days before the fetched
  window. To be alerted when a gap fills, alert on `idahopowerscrape_backfill_detected == 1`.
  The count covers one import cycle and returns to 0 at the next successful one.
- **Missing data.** Idaho Power being late is not a fault here. To be alerted only when it has published
  hours that Home Assistant doesn't have, compare the two `through` gauges:

  ```yaml
  - alert: IdahoPowerDataMissing
    expr: >-
      idahopowerscrape_ha_data_through_timestamp_seconds > 0
      and idahopowerscrape_data_through_timestamp_seconds > idahopowerscrape_ha_data_through_timestamp_seconds
    for: 12h
  ```

  This includes an unpublished hour in the middle of the window that holds later hours back. It can't
  fire before the first import after a restart, so alert on `idahopowerscrape_import_ok == 0` too, and
  keep a slower alert on the age of `..._data_through_timestamp_seconds`.
- **Safety checks.** The importer refuses an existing statistic that isn't a kWh sum, never
  follows redirects, and confirms every imported row is visible in Home Assistant before reporting
  success. `http://` URLs are only allowed for loopback hosts unless `HA_ALLOW_INSECURE=true`.
- **Failures** are retried after 1, 5 and 15 minutes (a failed import reuses the last scrape), shown as `ha_import_error` on `/usage`, and
  fail `/health/scrape`.
- Only consumption is imported. Export (solar) readings are fetched but not yet imported.
- The data lags about 3 days, so the dashboard's most recent days fill in late.

## Cost

With the import enabled, a second statistic, `idaho_power:grid_cost` (USD), is imported from the
same hours. Idaho Power's residential price is tiered per month (rates in `pricing.go`, from
[the pricing page](https://idahopower.com/accounts-service/understand-your-bill/pricing/idaho-pricing/for-your-home/)),
so each hour is priced at the tier the month-to-date total had reached:

- Tier 1 up to 800 kWh, tier 2 to 2,000 kWh, tier 3 above, with separate summer (June-September)
  and non-summer prices. A tier-crossing hour is split.
- Added to every kWh: the Power Cost (0.5392¢) and Fixed Cost (0.0330¢) adjustments, the Idaho kWh
  tax (0.0922¢) and the BPA credit (-0.0308¢). The Energy Efficiency Services rider (2.35%) applies
  to the service charge plus the tiered energy. The tax, credit and rider rates are not published on
  the pricing page; they were fitted from the Nov 3 and Dec 3 2026 bills, whose totals the cost
  reproduces within a cent.
- The $15.00 service charge (plus its rider) lands on the first hour of each calendar month. The
  first import of a part-month does not get one.
- Months are calendar months, not your meter-read cycle (reads fall around the 1st but vary), so
  the tier reset can differ from the bill by a few days.

In **Settings → Dashboards → Energy**, edit the grid consumption entry, choose **Use an entity
tracking the total costs** and pick **Idaho Power grid cost**. Home Assistant's currency must be USD.
Rates change each year: update `pricing.go` when they do.

## Device costs

Set `HA_DEVICE_COSTS` to price individual meters (a rack, an EV charger) the way the house is
priced. Each entry is a Home Assistant energy entity (any sensor with long-term statistics, kWh,
`total_increasing`) and a name:

```
HA_DEVICE_COSTS=sensor.homelab_rack_energy=homelab_rack,sensor.wall_connector_energy=tesla_charger
```

This imports `idaho_power:homelab_rack_cost` and `idaho_power:tesla_charger_cost` (USD). Each hour
of the device's kWh is priced at the blended rate the whole house paid that hour, so the same
device costs more once the house has moved into a higher tier, and more again in summer. A device
carries no share of the service charge. Add the devices to Settings → Dashboards → Energy → Individual
devices for kWh, and show the cost statistics in a statistics graph or statistic card.

### Devices metered in VictoriaMetrics

A device that isn't a Home Assistant energy sensor can be read from VictoriaMetrics instead. Give
`VM_URL` and one line per device in `VM_DEVICES`, each a PromQL expression for the device's power in
watts that returns a single series:

```
VM_DEVICES=homelab_rack=network_ups_tools_ups_load{ups="ups"} * network_ups_tools_ups_realpower_nominal{ups="ups"} / 100
```

Each complete hour's energy is the average of that expression over the hour. The service imports it
as `idaho_power:homelab_rack_energy` (kWh) right away, so Home Assistant has a gap-free energy series
that survives Home Assistant restarts (add it under Individual devices), and prices it into
`idaho_power:homelab_rack_cost` once Idaho Power has published the same hours.

### When costs appear

A device's cost for an hour appears only once Idaho Power has published that hour (about 3 days
later), because the tier depends on the house's total so far in the month. Each hour is priced at
the rate the house cost statistic recorded for it, so a later price change doesn't rewrite history.
It is revised if Idaho Power backfills an earlier hour of the same month (see Backfills) or if
previously missing device energy turns up. Energy for VictoriaMetrics devices is available sooner.
A device sensor with no statistics yet is skipped, not an error.
