# Recipes

Ready-made configurations for the tools this project is designed to plug into.
All of them assume the daemon is already collecting into `aw2sqlite.db` - see
the [Quick Start](index.md#quick-start).

## Datasette

The daemon writes a `<database_stem>_metadata.json` file in the
[Datasette metadata format](https://docs.datasette.io/en/stable/metadata.html),
containing human-readable sensor labels, units, and licensing. Point Datasette
at the database and that file to get a browsable, queryable UI for free:

```bash
uvx datasette aw2sqlite.db -m aw2sqlite_metadata.json
```

The units in the metadata are understood by the
[datasette-pint](https://github.com/simonw/datasette-pint) plugin, which renders
them alongside the values:

```bash
uvx --with datasette-pint datasette aw2sqlite.db -m aw2sqlite_metadata.json
```

For the station's `in` and `mm` rainfall settings, `rainofhourly` and fields
explicitly labeled **Rain Rate** or **Rainfall Rate** use `inch / hour` or
`millimeter / hour` in metadata, with `in/hr` or `mm/hr` in display labels.
Other rainfall fields, including **Hourly Rain** without **Rate** and
**Calibrated Rainfall**, remain accumulations in `inch` or `millimeter`.
Correcting these units does not convert recorded values.

!!! tip "Backup first"

    Run Datasette against a [backup copy](#nightly-backups) rather than the live
    database if you want to browse while the daemon is writing.

## Prometheus and Grafana

The `/metrics` endpoint serves the Prometheus text exposition format whenever the
`Accept` header asks for `text/plain` - which is exactly what a Prometheus
scraper sends - so no extra configuration is needed on this side. Add the station
to `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: ambientweather
    scrape_interval: 60s
    static_configs:
      - targets: ["192.168.0.5:8080"]
```

If you set an `auth_token` in the config, pass it to the scrape job:

```yaml
scrape_configs:
  - job_name: ambientweather
    scrape_interval: 60s
    authorization:
      credentials: "s3cret"
    static_configs:
      - targets: ["192.168.0.5:8080"]
```

Every sensor is exported as a labeled gauge, so a Grafana panel for outdoor
temperature is a one-liner:

```promql
aw2sqlite_sensor_value{sensor="outTemp"}
```

Useful alerting expressions:

```promql
# Collection has stalled - no observation in 5 minutes
aw2sqlite_last_observation_age_seconds > 300

# Database growth has flatlined over the last hour
increase(aw2sqlite_observations_total[1h]) == 0
```

## Home Assistant

Enable MQTT discovery in the `[mqtt]` table of your config:

```toml
[mqtt]
host = "192.168.0.10"
topic = "weather/observations"
discovery = true
```

On startup the daemon publishes one retained discovery config per sensor under
`<discovery_prefix>/sensor/aw2sqlite_<client_id>/<column>/config`. Home Assistant
creates the entities automatically, with names, units, and device classes derived
from the station's own labels - no YAML entity definitions to write, and the
retained configs survive a Home Assistant restart.

MQTT discovery requires Home Assistant 2025.4 or newer. Wind and gust direction
publish `wind_direction` with `measurement_angle` and degree units for circular
statistics; existing arithmetic statistics are not recomputed.
If Home Assistant reports a changed mean type, back up any history you need,
then open **Settings > Tools > Statistics** and use **Fix issue** to delete the
old statistics so circular statistics can start over. A collector restart or unit
relabel alone cannot resolve this conflict. Follow Home Assistant's
[statistics repair instructions](https://www.home-assistant.io/docs/tools/dev-tools/#fixing-a-statistics-issue).

Sensor values are read from the regular observation topic via a value template,
so enabling discovery does not add any extra publishing traffic.

Set `discovery_prefix` if your Home Assistant instance uses a non-default prefix.

Rain-rate sensors advertise `precipitation_intensity` with `in/h` or `mm/h`;
rain accumulations advertise `precipitation` with `in` or `mm`. Rate detection
uses the known `rainofhourly` field or an explicit **Rain Rate** or **Rainfall
Rate** label, case-insensitively, including **Rain-Rate**, **Rain_Rate**, and
**RainRate**. For companion measurements it examines the reading clause:
**Rain Rate Sensor Event Rain** remains an accumulation, while
**Wind Monitor Rain Rate** is a rate. Normal successful startup supplies corrected
rate units. A parenthesized **Rain Rate** can refine generic rainfall, so
**Rain Sensor (Rain Rate)** is a rate; explicit outside accumulation text such as
**Event Rain (Rain Rate)** remains a total. Today, 24h/24 hours, storm,
accumulated, cumulative, and since qualifiers also identify totals. Accumulation
qualifiers in the reading clause or another note block rate refinement, as in
**Rain Sensor Total (Rain Rate)** and **Rain (Total) (Rain Rate)**. Channel and
unit qualifiers on a rate note are accepted, but **(Rain Rate Sensor)** is a
device reference rather than a rate reading. A recognized outside rate takes
precedence over time-period words. The discovery builder also defensively
normalizes recognized length units to hourly units when supplied with older rate
metadata. Rainfall sensors with missing,
unrecognized, or incompatible units are
published as generic sensors without a device class or unit.

After updating the collector, restart it while the station is reachable.
Successful startup refreshes stored metadata and republishes discovery when
`[mqtt] discovery = true` is configured.
Running `aw2sqlite metadata` beforehand is optional; it refreshes metadata
without restarting the collector and does not republish discovery.
Discovery topics, unique IDs, and numeric readings remain the same.

An existing rate sensor's change from `in` to `in/h` or `mm` to `mm/h` can pause
Home Assistant's long-term statistics and create a unit-changed repair issue.
Follow the
[statistics repair instructions](https://www.home-assistant.io/docs/tools/dev-tools/#fixing-a-statistics-issue).
If historical readings were already rates with an incorrect accumulation unit
label, update the old statistics' unit without converting their values.
Classification corrections for Wind Chill, companion measurements such as
Rain Sensor Temperature or Pressure Monitor Relative Humidity, concentration
companions such as Humidity Sensor PM2.5, and AQI/ppm/ppb fields can also change or
remove units. Parenthesized measurement names such as Pool Probe (Temperature)
are recognized when the outside text supplies no measurement; descriptive notes
such as Wind Sensor Speed (Temperature Compensated) do not replace the reading.
Parenthesized measurements can precede the device word, as in
**Pool (Temperature) Probe**. Numbered/unit-suffixed and joined physical names
such as **Temperature1**, **TempF**, **WindGust**, and **SolarRadiation** are
recognized before concentration-family fallback. Legacy substring guesses are
tried only after bounded candidates fail, so words such as **windowsill** and
**train** cannot replace a recognized device category. Descriptive predicates such as
**shielded**, **protected**, **compensated**, and **corrected** are ignored only
when another bounded outside measurement remains; parentheses cannot erase an
outside reading. **Outdoor Temperature Compensated** retains its temperature
unit when the column is uninformative; an informative column takes precedence
over a label supported only by descriptive text. Existing ambiguous descriptions
such as **Pressure Sensor Temperature Compensated** retain their device category.
Parenthetical groups keep their own AQI/ratio context:
**Outdoor (AQI) Sensor (Temperature)** is temperature, while
**Sensor (Temperature AQI)** remains generic. An AQI device prefix does not veto
a recognized companion:
**AQI Sensor PM2.5** remains a concentration, with reading-level and column
AQI/ratio markers still taking precedence.
If Home Assistant reports a unit change, follow the same repair instructions;
relabel without conversion only when the historical numbers already represent
the corrected unit. See the README's
[upgrade guidance](https://github.com/hbmartin/ambientweather2sqlite#home-assistant) for examples. Observations and
historical exports are not converted automatically.

Solar discovery follows the station's selected unit.
Supported station options are recognized case-insensitively; `W/m2`, `LUX`, and
`FC` produce the same attributes as the canonical spellings below:

| Station unit | Metadata unit | Home Assistant device class | Home Assistant unit |
| --- | --- | --- | --- |
| `w/m2` | `watt / meter ** 2` | `irradiance` | `W/m²` |
| `lux` | `lux` | `illuminance` | `lx` |
| `fc` | `lumen / foot ** 2` | Omitted (generic sensor) | `fc` |

Foot-candle readings keep their native numbers and unit without conversion to
lux. Solar sensors with missing, unrecognized, or incompatible units are generic
sensors without a device class or unit. Value templates and sensor identity
remain the same.

An existing foot-candle sensor changing from incorrectly labeled `lx` to `fc`
may require [statistics repair](https://www.home-assistant.io/docs/tools/dev-tools/#fixing-a-statistics-issue).
Relabel historical statistics without converting their values only when the
numbers already represent foot-candles. The collector does not migrate or delete
Home Assistant statistics.

## Uptime monitoring

`/health` returns `503` once the most recent observation is older than 180
seconds, so any check that treats non-2xx as failure will catch stalled
collection without custom parsing.

Health requests can proceed while `GET /` waits or retries against the receiver.
Malformed configured station and webhook URLs are rejected before collection
starts without DNS or network requests. Both require case-insensitive HTTP/HTTPS
schemes, valid hostname syntax, and ports in `1–65535` when supplied;
raw whitespace and ASCII control
characters are rejected before parsing can strip them. Valid URLs remain
unchanged. Numeric port-range failures consistently report
`URL port must be between 1 and 65535`; malformed nonnumeric ports such as
`abc:70000` report `Port could not be cast to integer value`. Manual URL entry
during setup uses the same validation, accepts mixed-case HTTP/HTTPS schemes,
and explains invalid nonblank entries; blank entries silently prompt again.
Setup re-prompts for surrogate characters in URL/database values and invalid
server ports before writing. Ports accept ASCII decimal digits in `1–65535`,
or blank to disable, and leading zeros are saved as a canonical integer.
Generated TOML preserves accepted strings through escaping; see
[setup guidance](https://github.com/hbmartin/ambientweather2sqlite#configuration).
NUL database paths are rejected before startup, and an unavailable database
default requires an explicit path. Output filenames retain native filesystem
encoding support. Interactive filename/save failures retry output selection
without discarding earlier answers; explicit `--config` failures report an
error and exit. Display escaping changes no stored path.
Runtime invalid-URL diagnostics are
separate from receiver request failures, including invalid UTF-8 responses; runtime errors
continue through the normal retry path.
The embedded collection monitor separately defaults to a 300-second outage
threshold; an existing stale database alerts immediately after restart, while
an empty database receives startup grace. Valid unchanged pages reset network
failure counters but do not establish stored-data recovery. See
[API health semantics](api.md#get-health-health-check) and the
[collection monitor](https://github.com/hbmartin/ambientweather2sqlite#embedded-collection-recovery-monitor)
for verified recovery, rejected timestamps, and bounded shutdown behavior.

Receiver requests serialize by normalized hostname or IP address without a DNS
lookup for lock selection. Use a consistent address: a hostname and its IP alias
have different lock keys. Monitor checks explicitly fetch the first row before
sampling the clock and stream the remaining rows against that one time, avoiding
false future-timestamp diagnostics for rows committed just before the read.
Supplied comparison and monitor start times use UTC for freshness calculations,
with naive times interpreted as UTC and aware instants preserved. The supplied
start time remains unchanged; fixed comparison times do not sample another clock.

When outage webhooks are enabled, `station_online` waits for a committed
observation and reports the largest consecutive fetch-failure streak while the
offline notification was pending. Unchanged valid pages and failed inserts reset
the current network counter without erasing that outage history. Expected webhook
validation and delivery failures are logged without stopping collection.
Each notifier caches validation of its current URL. For a malformed URL supplied
directly through `AlertConfig`, concurrent events produce one warning and skip
delivery while that URL remains unchanged. Changing the URL triggers validation
again. Transport failures for valid URLs are logged on each failed attempt.
During shutdown, Python SIGTERM handlers are restored; opaque native handlers
are left untouched.
A startup warning reports when graceful SIGTERM shutdown depends on that native
handler because the collector's translator could not be installed.
A daemon started outside the main thread also warns once at startup and leaves
SIGTERM ownership to the embedding application's main-thread handler.

Container healthcheck:

```yaml
healthcheck:
  test:
    - "CMD"
    - "python"
    - "-c"
    - >-
      import urllib.request;
      request = urllib.request.Request(
        "http://localhost:8080/health",
        headers={"Authorization": "Bearer s3cret"},
      );
      urllib.request.urlopen(request)
  interval: 60s
  timeout: 5s
  retries: 3
```

Kubernetes liveness probe:

```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 8080
    httpHeaders:
      - name: Authorization
        value: Bearer s3cret
  initialDelaySeconds: 30
  periodSeconds: 60
```

Replace `s3cret` with the configured `auth_token`. If authentication is disabled,
omit the `Authorization` header from either probe.

An empty database reports `"ok"` with `age_seconds: null`, so a freshly deployed
daemon passes its readiness probe before the first observation lands.

## Nightly backups

`aw2sqlite backup` uses SQLite's `VACUUM INTO`, which is safe to run while the
daemon is writing - a plain file copy of a WAL database is not. The destination
must not already exist, which makes a dated filename a natural fit. Each backup
includes observations, the raw-to-physical sensor mapping, and persisted
labels/units:

```bash
aw2sqlite backup /backups/aw2sqlite-$(date +%F).db
```

As a cron entry that keeps 30 days of history:

```cron
0 3 * * * aw2sqlite backup /backups/aw2sqlite-$(date +\%F).db && find /backups -name 'aw2sqlite-*.db' -mtime +30 -delete
```

Note the escaped `\%` - cron treats an unescaped `%` as a newline.

After restoring a backup beside a valid config, regenerate the adjacent
Datasette sidecar without contacting the station:

```bash
aw2sqlite metadata --offline
```

Run `aw2sqlite metadata` without `--offline` when the station is reachable and
you want to refresh its current labels and units without restarting the collector.
The command does not republish Home Assistant discovery. Offline regeneration exits
with status 1 and preserves an existing sidecar if the database contains no
stored sensor metadata.

Recognized station-unit options are normalized case-insensitively to canonical
display spellings and existing Pint units, such as `W/m2` to `w/m2` and
`DEGC` to `degC`. Unknown strings are preserved exactly, and observations are
not converted.

For existing rainfall metadata, an online refresh corrects rate fields to
`inch / hour` or `millimeter / hour` and leaves accumulated rainfall in `inch`
or `millimeter`. Offline regeneration only exports stored labels and units;
it preserves corrected metadata after an online refresh but does not correct
older metadata by itself. Collector startup also refreshes metadata while the
station is reachable and republishes discovery when `[mqtt] discovery = true`
is configured. See [Home Assistant](#home-assistant) for startup and upgrade guidance.

## Ad-hoc analysis

Export a date range to CSV for a spreadsheet or notebook:

```bash
aw2sqlite export --format csv --start 2026-01-01 --end 2026-02-01 --output january.csv
```

Or query the database directly - it is a plain SQLite file with one `REAL` column
per sensor:

```bash
sqlite3 aw2sqlite.db "
  SELECT date(ts) AS day, round(max(outTemp), 1) AS high, round(min(outTemp), 1) AS low
  FROM observations
  WHERE ts >= date('now', '-7 days')
  GROUP BY day
  ORDER BY day;
"
```

Check for collection gaps, including one that is still ongoing:

```bash
aw2sqlite status --gap-hours 168 | jq '.gaps'
```
