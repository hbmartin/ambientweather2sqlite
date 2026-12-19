# AmbientWeather to SQLite

[![PyPI](https://img.shields.io/pypi/v/ambientweather2sqlite.svg)](https://pypi.org/project/ambientweather2sqlite/)
[![Python](https://img.shields.io/pypi/pyversions/ambientweather2sqlite.svg)](https://pypi.org/project/ambientweather2sqlite/)
[![License](https://img.shields.io/pypi/l/ambientweather2sqlite.svg)](https://github.com/hbmartin/ambientweather2sqlite/blob/main/LICENSE.md)
[![Lint](https://github.com/hbmartin/ambientweather2sqlite/actions/workflows/lint.yml/badge.svg)](https://github.com/hbmartin/ambientweather2sqlite/actions/workflows/lint.yml)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![codecov](https://codecov.io/gh/hbmartin/ambientweather2sqlite/graph/badge.svg?token=3gZI67ci1N)](https://codecov.io/gh/hbmartin/ambientweather2sqlite)
[![Checked with pyrefly](https://img.shields.io/badge/🪲-pyrefly-fe8801.svg)](https://pyrefly.org/)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/hbmartin/ambientweather2sqlite)

Record minute-by-minute weather observations from an AmbientWeather station over your local network - no cloud account, no API key, no dependencies.

## Quick Start

```bash
uvx ambientweather2sqlite config   # scan the network, find your station, write a config
uvx ambientweather2sqlite serve    # collect every 60s into SQLite, serve the JSON API
```

The wizard scans your subnet for the station, so for most setups those two commands are all there is to it. To check that the station is reachable without touching the database:

```bash
uvx ambientweather2sqlite once     # print one live observation as JSON
```

Requires Python 3.13+. **[Full documentation →](https://hbmartin.github.io/ambientweather2sqlite/)**

## Contents

- [Why this exists](#why-this-exists)
- [Features](#features)
- [Installation](#installation)
- [CLI](#cli)
- [Configuration](#configuration)
- [Data Collection](#data-collection)
- [HTTP JSON API](#http-json-api)
- [Recipes](#recipes)
- [Development](#development)
- [Legal](#legal)

## Why this exists

Your station already serves its readings on your own network. This reads them straight off the device, so collection keeps working when the vendor's cloud is down, nothing is rate-limited, no account is involved, and your data never leaves the house.

## Features

* **Local Network Operation:** Talks directly to the station's `livedata.htm` - no cloud API, no API key, no account
* **Zero Dependencies:** Pure Python with no (potentially) untrusted 3rd parties
* **Auto-Discovery:** The setup wizard scans your subnet and finds the station for you, and if DHCP later moves the station to a new IP the daemon rescans and re-identifies it by MAC address automatically
* **A Database That Keeps Up With Your Hardware:** Sensor columns are added automatically as new readings appear, timestamps are deduplicated across restarts, stale console pages are skipped so an unchanged reading never becomes a fake per-minute sample, and implausible values are flagged
* **Plugs Into What You Already Run:** Home Assistant (MQTT discovery), Prometheus and Grafana (`/metrics`), and Datasette (generated metadata) - see [Recipes](https://hbmartin.github.io/ambientweather2sqlite/recipes/)
* **Runs As A Service:** Docker, launchd, and systemd units included, with an [HTTP JSON API](https://hbmartin.github.io/ambientweather2sqlite/api/) for live and aggregated data

## Installation

If you have uv installed, you can run it directly:

```bash
uvx ambientweather2sqlite
```

Or install it with curl:

```bash
curl -LsSf uvx.sh/ambientweather2sqlite/install.sh | sh
```

Requires Python 3.13+.

### Docker

A `Dockerfile` and `docker-compose.yml` are included. All state lives in a
`/data` volume; create the config once with the interactive wizard, then start
the service:

```bash
mkdir -p data
docker compose run --rm aw2sqlite config --config /data/aw2sqlite.toml
docker compose up -d
```

The container runs as UID/GID `1001`; if you bind-mount `./data`, make sure that
directory is writable by that user. If your data was created by an older image
that ran as root (this applies to named volumes too — Docker only copies
ownership into a volume when it is first created empty), fix it once with:

```bash
docker compose run --rm --user root --entrypoint chown aw2sqlite -R 1001:1001 /data
```

The container starts the server bound to `0.0.0.0` so the published port is
reachable; set `auth_token` in the config if others can reach that port.

The included `docker-compose.yml` caps Docker's captured stdout/stderr with a
`json-file` logging driver (`max-size: 10m`, `max-file: 3`); without a limit the
default driver keeps container logs forever. The daemon also detects that its
stdout is not a terminal and prints one concise line per cycle instead of the
interactive countdown, so the captured stream stays small.

## CLI

The tool uses a subcommand-based CLI. An `aw2sqlite` alias is also available.

```bash
aw2sqlite <command> [options]
```

### Commands

| Command | Description |
|---------|-------------|
| `serve` | Start the daemon and optional API server (default if no command given) |
| `config` | Run the interactive configuration wizard |
| `once` | Fetch a single observation and print it as JSON (no DB write) |
| `status` | Show database metrics (row count, file size, timestamp range) and observation gaps |
| `export` | Export observations as CSV or JSON |
| `backup` | Write a compacted backup copy of the database (safe while the daemon is running) |
| `migrate` | Inspect or explicitly apply a versioned, automatically backed-up database migration |
| `metadata` | Refresh the Datasette sidecar, or regenerate it offline from the database |
| `install-launchd` | Generate a macOS launchd plist for running as a service |
| `install-systemd` | Generate a systemd user unit for running as a service (Linux) |

### `aw2sqlite serve`

```bash
aw2sqlite serve [--port PORT] [--host HOST] [--config CONFIG_PATH] [--log-format {text,json}]
```

| Flag | Type | Default | Description |
|----------|------|---------|-------------|
| `--port PORT` | Integer | Config file value, or disabled | Port number for the HTTP JSON API server |
| `--host HOST` | String | Config file value, or `localhost` | Bind address for the HTTP JSON API server |
| `--config CONFIG_PATH` | String | `./aw2sqlite.toml`, then `~/.aw2sqlite.toml` | Path to a TOML config file |
| `--log-format` | `text` or `json` | `text` | Log output format. `json` outputs single-line JSONL for log aggregators |

For backward compatibility, `aw2sqlite --port 8080` (without a subcommand) is equivalent to `aw2sqlite serve --port 8080`.

### `aw2sqlite config`

```bash
aw2sqlite config [--config CONFIG_PATH]
```

Runs the interactive setup wizard. On start, you are offered an automatic network scan that:

1. Detects your local /24 subnet
2. Scans for devices with port 80 open
3. Probes each device, up to four at a time, for a weather station's `livedata.htm` page

If the scan finds no stations, you can retry or enter the URL manually. If multiple stations are found, you choose which one to use.

Initial discovery and DHCP rediscovery accept a page with at least one parsed
numeric measurement, including zero. This compatibility shortcut accepts numeric
fields without station-form evidence, so numeric-only identification remains
heuristic. A page whose readings are all unavailable can also qualify when its
disabled measurement fields appear inside a form whose `name` or `id` is
`livedata` (case-insensitive). Action whitespace is stripped and relative actions
are resolved against the fetched page; a missing or empty action refers to that
page. The resolved action's final path segment must equal `livedata.htm`,
case-insensitively. This supports the missing action in Ambient Weather's
[published ObserverIP HTML](https://ambientweather.com/faqs/question/tags/tag/WS-0900-IP/).
Unrelated empty or placeholder-only forms do not qualify. The same fetched page
supplies this evidence; probing makes no additional request. These checks apply
to scanning, while collection at the current address continues to retain empty
measurements as unavailable values.

### `aw2sqlite once`

```bash
aw2sqlite once [--config CONFIG_PATH]
```

Fetches a single observation from the weather station and prints it as JSON to stdout. Useful for verifying the station URL is correct during setup. Does not write to the database.

### `aw2sqlite status`

```bash
aw2sqlite status [--config CONFIG_PATH] [--gap-hours HOURS] [--gap-threshold SECONDS]
```

Prints database metrics as JSON, including any observation gaps found in the
scan window (default: gaps longer than 180 seconds within the last 24 hours).
A gap with `"end": null` is ongoing - the collector has not recorded anything
since `start`.

```json
{
  "row_count": 10000,
  "db_file_size_bytes": 1048576,
  "earliest_ts": "2025-01-01 00:00:00",
  "latest_ts": "2026-03-12 10:30:00",
  "column_count": 25,
  "gaps": [
    {
      "start": "2026-03-12 04:12:00",
      "end": "2026-03-12 06:30:00",
      "duration_seconds": 8280.0
    }
  ]
}
```

| Flag | Default | Description |
|------|---------|-------------|
| `--gap-hours` | `24` | Window (in hours) to scan for gaps |
| `--gap-threshold` | `180` | Minimum seconds between observations to count as a gap |

### `aw2sqlite export`

```bash
aw2sqlite export [--format {csv,json}] [--start TS] [--end TS] [--output FILE] [--config CONFIG_PATH]
```

Exports the observations table, oldest first, as CSV (default) or JSON. Output
goes to stdout unless `--output` is given. `--start` (inclusive) and `--end`
(exclusive) accept UTC timestamps like `2026-01-01` or `"2026-01-01 12:00:00"`
and are compared against the stored `ts` column.

```bash
aw2sqlite export --format csv --start 2026-01-01 --end 2026-02-01 --output january.csv
```

### `aw2sqlite backup`

```bash
aw2sqlite backup DESTINATION [--config CONFIG_PATH]
```

Writes a compacted, self-contained copy of the database to `DESTINATION`
using SQLite's `VACUUM INTO`. This is safe while the daemon is running (a
raw file copy of a WAL database is not) and the destination must not
already exist. Sensor-name mappings, labels, and units are stored inside the
database and are included in the backup.

```bash
aw2sqlite backup /backups/aw2sqlite-$(date +%F).db
```

### `aw2sqlite migrate`

```bash
aw2sqlite migrate [--check | --backup PATH] [--config CONFIG_PATH]
```

Legacy application schemas are never changed as a side effect of `serve`.
Inspect the plan first, then apply it explicitly:

```bash
aw2sqlite migrate --check
aw2sqlite migrate
```

Applying a migration first creates a timestamped compact backup beside the
database; `--backup` chooses a different destination. If duplicate legacy
timestamps must be merged, all source rows are also retained in the
`aw2sqlite_migration_conflicts` audit table.

### `aw2sqlite metadata`

```bash
aw2sqlite metadata [--offline] [--config CONFIG_PATH]
```

Without `--offline`, refreshes labels and units from the station. With
`--offline`, recreates `<database_stem>_metadata.json` entirely from metadata
embedded in the database—useful after restoring a backup. If the database has
no stored sensor metadata, the command exits with status 1 and leaves any
existing sidecar unchanged.

Supported station-unit options are recognized case-insensitively: `W/m2` and
`DEGC`, for example, use the canonical display spellings `w/m2` and `degC` and
their existing Pint metadata units. Unknown unit strings are preserved as given.
This normalization does not convert observations.

For the station's `in` and `mm` rainfall settings, rate fields (`rainofhourly`
or a field explicitly labeled **Rain Rate** or **Rainfall Rate**) use
`inch / hour` or `millimeter / hour` in stored metadata and `in/hr` or `mm/hr`
in display labels. Matching is case-insensitive and also accepts forms such as
**Rain-Rate**, **Rain_Rate**, and **RainRate**. Other rainfall fields, including
**Hourly Rain** without **Rate** and **Calibrated Rainfall**, retain `inch` or
`millimeter`. This corrects unit metadata without converting recorded values.
Collector startup also refreshes stored metadata while the station is reachable;
it republishes discovery when `[mqtt] discovery = true` is configured. See
[Home Assistant](#home-assistant) for startup and upgrade instructions.
The metadata command does not republish discovery. Subsequent offline exports
preserve stored units; offline export alone does not correct previously stored units.

### `aw2sqlite install-launchd`

```bash
aw2sqlite install-launchd [--config CONFIG_PATH]
```

Generates a macOS launchd plist file at `~/Library/LaunchAgents/com.ambientweather2sqlite.plist` and prints `launchctl` instructions to load/unload the service.

launchd captures the daemon's stdout/stderr to `~/Library/Logs/ambientweather2sqlite.stdout.log` and `.stderr.log`. Because stdout is not a terminal there, the daemon emits only one concise line per cycle, so these files grow slowly - but launchd itself never rotates them. For a long-running install, add a `newsyslog` rule to cap them, e.g. in `/etc/newsyslog.d/ambientweather2sqlite.conf`:

```text
# logfilename                                        [owner:group]  mode count size when flags
/Users/YOU/Library/Logs/ambientweather2sqlite.stdout.log            644  4     5120 *    J
/Users/YOU/Library/Logs/ambientweather2sqlite.stderr.log            644  4     5120 *    J
```

### `aw2sqlite install-systemd`

```bash
aw2sqlite install-systemd [--config CONFIG_PATH]
```

Generates a systemd user unit at `~/.config/systemd/user/ambientweather2sqlite.service` and prints `systemctl --user` instructions to enable/disable the service. Use `loginctl enable-linger $USER` to keep it running after logout.

## Configuration

On the first run, if no config file is found, you will be guided through an interactive setup wizard that prompts for:

1. **Network auto-scan** or **manual URL entry** for the weather station
2. **Database Path** - defaults to `./aw2sqlite.db`
3. **Server Port** - for the JSON API server (leave blank to disable)
4. **Output TOML Filename** - defaults to `./aw2sqlite.toml`

Manual URL entry uses the same validation as configuration loading. HTTP/HTTPS
schemes are case-insensitive. Blank entries silently prompt again; invalid
nonblank entries display the reason using the name "Live data URL".
Accepted URL spelling and database paths are preserved after trimming
surrounding whitespace. The generated TOML escapes quotes, backslashes, and
control characters, so loading it restores those exact values, including
Unicode. URL and database-path values containing surrogate characters, such
as undecodable terminal bytes, display an error and prompt again before the
output file is opened.

Database paths must also be free of NUL characters; configuration loading
rejects them before opening SQLite. If the absolute default database path
cannot be saved as Unicode, setup explains that the default is unavailable
and requires an explicit path. Blank input then silently prompts again.

Output filenames follow the operating system's filesystem encoding rather
than the TOML string rules. NUL and unencodable filenames are rejected;
native surrogate-escaped filenames remain supported where the filesystem
allows them. Surrogate characters are escaped only in displayed paths.
An invalid filename or an interactive save failure prompts for another
output filename while retaining the URL, database path, and port answers.
An explicitly supplied `--config` path instead reports a setup error and
exits unsuccessfully without asking for a replacement.

The setup server port accepts ASCII decimal digits in `1–65535`, or blank to
disable the server. Invalid input displays a reason and prompts again.
Leading zeros are accepted and saved as a canonical decimal integer. This
prompt restriction does not change integer syntax in existing TOML files.
Station selection also accepts ASCII decimal digits, including leading
zeros; invalid or out-of-range choices prompt again.

### Config File

The generated config file is a TOML file:

```toml
live_data_url = "http://192.168.0.226/livedata.htm"
database_path = "/path/to/aw2sqlite.db"
port = 8080         # optional, omit to disable the JSON server
host = "localhost"  # optional bind address; use "0.0.0.0" to expose on the network
auth_token = "s3cret" # optional; require "Authorization: Bearer s3cret" on API requests
log_format = "text" # optional, "text" (default) or "json" for JSONL logs

# Optional: POST a webhook when the station goes offline / comes back
[alerts]
webhook_url = "https://hooks.example.com/alert"
failure_threshold = 3  # optional; consecutive failed fetches before alerting
timeout_seconds = 5.0  # optional; webhook request timeout

# Optional: automatically re-locate the station if DHCP changes its IP
[rediscovery]
enabled = true         # optional (default: true); set false to disable
failure_threshold = 2  # optional; consecutive failed fetches before rescanning

# Optional: publish each observation as JSON to an MQTT broker
[mqtt]
host = "192.168.0.10"
topic = "weather/observations"
port = 1883             # optional (default: 1883)
username = "user"       # optional
password = "pass"       # optional
client_id = "aw2sqlite" # optional
tls = false             # optional (default: false)
discovery = false       # optional; publish Home Assistant discovery configs
discovery_prefix = "homeassistant" # optional
```

Config file lookup order:
1. Path provided via `--config`
2. `./aw2sqlite.toml` in the current directory
3. `~/.aw2sqlite.toml` in the home directory

The config is validated at load: `live_data_url` must start with `http://`
or `https://`, and `port` values (top-level and `[mqtt]`) must be in
1-65535. Invalid configs make the CLI exit with a one-line error.

### Home Assistant

MQTT discovery requires **Home Assistant 2025.4 or newer**, which supports angular
statistics for wind direction. There is no legacy discovery mode or automatic
Home Assistant version negotiation.

With `discovery = true` in the `[mqtt]` table, the daemon publishes one
retained [MQTT discovery](https://www.home-assistant.io/integrations/mqtt/#mqtt-discovery)
config message per sensor at startup (under
`<discovery_prefix>/sensor/aw2sqlite_<client_id>/<column>/config`). Home
Assistant then creates the entities automatically, with names, units, and
device classes derived from the station's own labels and unit settings.
Sensor values are read from the regular observation topic via a value
template, so no extra state publishing happens. Retained configs persist
across Home Assistant restarts; set `discovery_prefix` if your HA instance
uses a non-default prefix.

Rain-rate sensors advertise `precipitation_intensity` with `in/h` or `mm/h`;
rain totals advertise `precipitation` with `in` or `mm`. Existing discovery
topics and sensor identifiers are preserved when the collector restarts.
Rate detection uses the resolved reading clause, so `Rain Rate Sensor Event Rain`
is an accumulation while `Wind Monitor Rain Rate` is a rate. The known
`rainofhourly` field keeps its rate override.
Parenthesized `Rain Rate` or `Rainfall Rate` can refine generic rainfall, as in
`Rain Sensor (Rain Rate)`. Explicit outside rate text wins; otherwise outside
event/daily/hourly/weekly/monthly/yearly/total/accumulation text retains its total
subtype, as do today, 24h/24 hours, storm, accumulated, cumulative, and since
qualifiers. Accumulation qualifiers in the reading clause or attached parentheses
also prevent note-based rate refinement: `Rain Sensor Total (Rain Rate)` and
`Rain (Total) (Rain Rate)` remain totals. A note must identify a rate measurement,
optionally with channel or unit qualifiers; a device reference such as
`(Rain Rate Sensor)` does not qualify. Column fallback recognizes `rainrate` when
the label supplies no measurement category, and the `rainofhourly` override remains.

Wind and gust direction labels use degrees (`°`) with `device_class:
wind_direction` and `state_class: measurement_angle`. Home Assistant then uses
circular means: 350° and 10° average to 0°, rather than 180°.
Direction matching accepts joined words, underscores, hyphens, ordinary spaces,
and nonbreaking spaces, as well as the legacy `windir` spelling. Bare “Direction”
does not imply wind direction without supporting column context. Missing or
incompatible units remain generic. Wind-speed readings retain their selected
speed unit and normal measurement statistics.

Joined direction names can carry `avg`, `average`, or `mean` qualifiers, numeric
periods/heights (`s`, `sec`, `min`, `h`, `hr`, `m`, `ft`), and numbered `ch` or
`channel` qualifiers. For example, `WindDir10m`, `10MinAvgWindDir`,
`winddiravg2m`, and `avgwinddir` remain direction readings. Unrelated embedded
words such as `winddirectory` do not become direction aliases.

Successful collector startup refreshes stored metadata from the reachable
station and republishes discovery when `[mqtt] discovery = true` is configured,
so restarting after an upgrade refreshes current discovery. Running
`aw2sqlite metadata` first is optional; it refreshes labels and units without
restarting and does not publish discovery. Normal startup supplies corrected
rain-rate units; the discovery builder also defensively normalizes recognized
length units to hourly units when supplied with older rate metadata.
Rainfall sensors with missing, unrecognized, or incompatible units are published
as generic sensors without a device class or unit; their readings still use the
same observation topic.
Temperature, humidity, pressure, wind-speed, and PM2.5 device classes likewise
require compatible known units. A raw-name fallback without a unit is published
as a generic sensor rather than guessing a device class.
PM2.5 defaults to `ug/m3` when the receiver has no unit selector; an explicit
selection takes precedence. Microgram concentrations publish the canonical Home
Assistant unit `μg/m³` (Greek mu, U+03BC), including for the 24-hour average.
An explicit milligram setting publishes `mg/m³` on a generic sensor, without the
PM2.5 device class. Readings are never converted between these units.
Runtime metadata and discovery describe fields collected as observations;
battery status, receiver IDs, clocks, and editable settings are excluded.
Disconnected measurements with placeholders such as `--` or an explicitly empty
`value=""` remain included with an unavailable value. Inputs without a value
attribute remain excluded.

PM2.5 recognition accepts `PM2.5`, `PM25`, `PM 2.5`, `PM-2.5`, and `PM_2.5`,
with attached `in`, `indoor`, `out`, or `outdoor` suffixes and delimited suffixes
such as `_24h`. `PM250`, `PM2.50`, and unrelated attached text do not match.
An AQI or ppm/ppb ratio indication on the reading takes precedence over its
physical keywords: `Temperature AQI` and `Humidity (ppm)` receive no inferred
physical unit or device class. Otherwise a specific physical label can override
a column's AQI marker; `aqi_pm25` labeled “Humidity” still uses percent. A column's
index or ratio marker prevents concentration inference when the label only identifies a
concentration or gives no recognized measurement category.

Companion phrases such as `<family> sensor/probe/monitor/module <measurement>`
identify bounded measurement words after the device description. Modifiers such
as relative, barometric, max/min, and soil, as well as unfamiliar modifier words,
do not hide a clear measurement: `Pressure Monitor Relative Humidity` uses percent,
`Rain Module Barometric Pressure` uses the selected pressure unit, and
`Rain Sensor Soil Temperature` uses the selected temperature unit. Bare channel
numbers, `#2`, `ch 2`, `channel 2`, periods such as `24 hours`, unit text such as
`%` or `°F`, and trailing punctuation are accepted for recognition; they do not
override the selected units or convert readings. `Rain Sensor Temperature`,
`AQI Sensor Temperature`, and `CO2 ppm Sensor Temperature` use the selected
temperature unit; `AQI Monitor Humidity` uses percent. AQI/ppm/ppb markers in
the device prefix do not suppress a valid companion, but markers in its
measurement clause still apply: `AQI Sensor Temperature (ppm)` stays generic.
Numbered and unit-suffixed physical names such as `Temperature1`, `Temp1`,
`TempF`, and `Humidity1`, and joined names such as `WindGust`, `RainfallRate`,
and `SolarRadiation`, remain recognized. Bounded physical aliases and these
decorated forms precede concentration-family inference within the selected reading:
`TVOC Humidity1` is humidity, and an unknown label on `pm25_temp1` is temperature.
Legacy substring matching is a final compatibility fallback after bounded
reading, device-prefix, and parenthetical candidates fail. Ordinary words such
as `windowsill`, `train`, and `compressor` cannot override a recognized device
category or count as evidence for erasing another measurement. These suffixes
identify categories; the selected unit still controls metadata.

A parenthetical description cannot replace an outside measurement:
`Wind Sensor Speed (Temperature Compensated)` remains wind speed,
`Pressure Sensor (Temperature Compensated)` remains pressure, and
`Humidity Sensor (Wind Shielded)` remains humidity. A measurement followed by
`shield`, `shielded`, `protected`, `compensated`, or `corrected` is descriptive
when another bounded outside measurement remains in context, including joined
and separated forms. Parenthetical text never causes an outside measurement
to be erased. Existing ambiguous device descriptions such as
`Pressure Sensor Temperature Compensated` retain the device category. The only
measurement is preserved: `Outdoor Temperature Compensated` remains temperature
when the column supplies no category. A label supported only by such descriptive
text is weaker than an informative column: `Wind Shielded` on column `inTemp`
uses temperature. When no outside measurement is known, parentheses before
or after a device word can identify it: `Pool (Temperature) Probe` and
`Pool Probe (Temperature)` use temperature, while `Sensor (Humidity)` uses
percent. AQI/ppm/ppb qualifiers in the reading's own group or after the device
word still apply. Independent prefix groups do not contaminate a companion:
`Outdoor (AQI) Sensor (Temperature)` is temperature, while
`Sensor (Temperature AQI)` stays generic.

`Wind Sensor Direction` uses degrees; a bare “Direction” or “Speed” needs wind/gust
device context or supporting column information. `Humidity Sensor PM2.5` is a
concentration, while an actual AQI/ratio marker on that reading or its column still
prevents concentration inference. A device-prefix AQI marker does not veto a
recognized companion: `AQI Sensor PM2.5` remains a concentration. Wind Chill,
including joined
`WindChillF` and `WindChillC`, is temperature and uses the selected temperature
unit without converting readings based on its name. Other unresolved mixed labels
retain their existing keyword priority within the selected reading clause; there
is no blanket temperature-first or last-word rule. An unrecognized companion
falls back to its device's category with descriptive notes excluded. A recognized
concentration label precedes column fallback; an unrecognized label
can use a column's physical category before its concentration family. These
rules normalize matching text without rewriting retained labels or unit strings.

AQI tokens accept separators, including underscores, attached particle/index
forms such as `pm25aqi` and `aqipm25`, and integer channel or hour suffixes such
as `aqi2`, `aqi24h`, `pm25aqi24hr`, `aqi2pm25`, and `aqipm2524h`,
case-insensitively. Hour suffixes accept `h` and `hr`.
The `aqin` hardware identifier is not an AQI token: `pm25_in_aqin` remains a
concentration, and `pm_in_temp_aqin` remains temperature. Actual indices such as
`aqi_pm25_aqin` stay generic without an inferred unit or device class when their
labels do not specify a different physical measurement. AQI fields are unitless
at runtime: previously saved physical, mass, or unknown units are suppressed.
Explicit ppm/ppb ratios suppress recognized incompatible physical/mass units,
but retain supplied ratio units and unknown unit strings. These runtime rules
do not modify historical database rows.

Historical mass units are suppressed at runtime and in discovery only for
clearly incompatible fields: indices, explicit ppm/ppb ratios, and recognized
temperature, humidity, wind, rain, pressure, and solar measurements. PM10, HCHO,
TVOC, and unknown measurement types retain their supplied concentration units
and publish as generic sensors; they receive no new default unit or device class.
Known aliases include `ug/m3`, `ug/m³`, `μg/m3`, `µg/m3`, `ug/m^3`, `ug / m3`,
their milligram equivalents, and the spelled-out expressions
`microgram / meter ** 3` and `milligram / meter ** 3`. Recognition ignores casing
and surrounding whitespace; retained metadata strings remain unchanged.
Discovery also accepts padding around existing supported station units. Other
unknown unit strings retain their spelling and receive no invented discovery unit.
This filtering does not repair stored SQLite or Datasette metadata.

When upgrading an existing installation, changing a rate sensor from `in` to
`in/h` or from `mm` to `mm/h` can trigger Home Assistant's unit-changed statistics
repair and pause long-term statistics. Follow the
[statistics repair instructions](https://www.home-assistant.io/docs/tools/dev-tools/#fixing-a-statistics-issue).
If historical readings already represented a rate and only their unit label was
wrong, choose the option to update the old statistics' unit without converting
their values.

An existing wind-direction entity previously labeled with a speed unit may
also need statistics repair after its unit changes to degrees. A successful
collector restart refreshes current metadata and discovery. If the historical
values already represented degrees, relabel their unit without converting the
numbers. Historical exports are not rewritten automatically.
The switch to `measurement_angle` applies circular statistics to future periods;
existing arithmetic statistics are not recomputed automatically. If Home Assistant
reports a changed mean type, back up any history you need, then go to
**Settings > Tools > Statistics** and follow **Fix issue** to delete the old
statistics so circular statistics can start over. Restarting or relabeling the
unit alone cannot repair that mean-type conflict. Sensor topics, identifiers,
templates, and raw degree readings stay the same.

Other classification corrections can also cause a unit-changed repair issue:

| Reading | Previously inferred unit | Corrected unit |
| --- | --- | --- |
| Wind Chill | Wind-speed unit, such as `mph` | Selected temperature unit, such as `°F` |
| Companion temperature, such as Rain Sensor Temperature | Device-family unit, such as `in` | Selected temperature unit |
| Companion humidity or pressure | Device-family unit | `%` or selected pressure unit |
| Restored numbered, joined, or parenthesized readings | Missing or incorrect unit | Selected measurement unit |
| PM2.5 companion, such as Humidity Sensor PM2.5 | Incorrect device-family unit, such as `%` | Selected/default concentration unit |
| Event Rain on a Rain Rate sensor | Rate unit, such as `in/h` | Accumulation unit, such as `in` |
| AQI or incompatible ppm/ppb fields | An incorrectly inferred physical or mass unit | Removed; supplied native ratio units remain |

Use the statistics repair instructions above if Home Assistant reports an issue.
Relabel historical statistics without converting numbers only when those numbers
already represent the corrected unit. Unit removal may require starting new
statistics; follow Home Assistant's repair dialog after backing up needed history.
The collector does not convert observations or repair historical exports.

Existing concentration sensors, including PM2.5 and PM10, may also need statistics
repair when an upgrade restores a previously suppressed unit, adds a unit to a
previously unitless sensor, or changes its unit spelling. Current Home
Assistant MQTT versions normalize the two micro characters, so the spelling
change alone does not always require repair. If Home Assistant reports an issue,
follow the statistics repair instructions above. When the historical PM2.5
readings already represented micrograms per cubic meter, update their unit
without converting the values.

Retired discovery configurations remain in the MQTT broker until explicitly
removed. For old clock, ID, or battery entities such as `CurrTime`, `IDTran`,
`outBattSta1`, or `pm25BattSta`, publish an empty retained payload to each retired
entity's exact discovery topic. For example, with the default discovery prefix
and client ID:

```bash
mosquitto_pub -h BROKER -t 'homeassistant/sensor/aw2sqlite_aw2sqlite/pm25BattSta/config' -r -n
```

Substitute your broker settings, configured `discovery_prefix` and `client_id`,
and the retired column name. A restart republishes current entities but does not
clear these old topics automatically. See
[Home Assistant's discovery removal guidance](https://www.home-assistant.io/integrations/mqtt/#single-component-discovery-payload).

The generated Datasette sidecar describes historical database columns as well as
current sensors, so retired labels and units can remain there. For a current-only
presentation, edit a separate copy of its `observations.columns` and
`observations.units` mappings. Regenerating the sidecar, including with
`aw2sqlite metadata --offline`, restores historical metadata from SQLite; it is
not a cleanup operation. Keep the database's sensor-name mappings intact.

Solar sensors use the station's selected unit to choose their discovery class.
Supported station options are case-insensitive, so `W/m2`, `LUX`, and `FC`
produce the same discovery attributes as the canonical spellings below:

| Station unit | Metadata unit | Home Assistant device class | Home Assistant unit |
| --- | --- | --- | --- |
| `w/m2` | `watt / meter ** 2` | `irradiance` | `W/m²` |
| `lux` | `lux` | `illuminance` | `lx` |
| `fc` | `lumen / foot ** 2` | Omitted (generic sensor) | `fc` |

Foot-candle readings retain their native numbers and unit; the collector does
not convert them to lux. Solar sensors with missing, unrecognized, or incompatible
units are published as generic sensors without a device class or unit. Discovery
topics, sensor identifiers, and value templates remain the same.

An existing foot-candle sensor changing from incorrectly labeled `lx` to `fc`
may also require [statistics repair](https://www.home-assistant.io/docs/tools/dev-tools/#fixing-a-statistics-issue).
Relabel old statistics without converting their values only if the historical
numbers already represent foot-candles. The collector does not migrate or delete
Home Assistant statistics.

## Data Collection

The daemon continuously fetches live data from your weather station's HTTP endpoint, parses sensor readings from the HTML page, and inserts them into the SQLite database every 60 seconds.

- On an interactive terminal, current readings are displayed as labeled JSON with a live countdown to the next fetch. When stdout is captured (Docker, systemd, launchd, or a redirect), the daemon prints one concise line per cycle instead - the countdown and full-JSON redraw rely on terminal cursor control that would otherwise accumulate as unbounded noise in a log file
- Configuration loading rejects malformed `live_data_url` and `alerts.webhook_url` values before collection starts. Both require HTTP/HTTPS (scheme capitalization is accepted), a hostname with valid IDNA or IPv6 syntax, and any supplied port must be between 1 and 65535. Numeric port-range errors consistently report `URL port must be between 1 and 65535`; nonnumeric ports, including malformed values such as `abc:70000`, report `Port could not be cast to integer value`. Raw whitespace and ASCII control characters are rejected before parsing can remove them; percent-encoded path/query characters remain supported. Validation performs no DNS lookup or network request and preserves valid URL strings
- Runtime errors (timeouts, HTTP failures) are logged to `<database_stem>_daemon.log` and the daemon continues running. Timeouts name the step that went silent (connecting, waiting for a response once connected, or reading the page) and how many bytes had arrived. Invalid receiver URLs and receiver request failures have separate diagnostics; a response that cannot be decoded as UTF-8 is a request failure, and so is a page cut off before its closing `</html>`. Every request attempt is also recorded in the database (see [receiver request log](#receiver-request-log)). The daemon log (and the API server's `<database_stem>_server.log`) uses a size-capped rotating handler (5 MB × 4 files) so it cannot grow without bound
- Implausible sensor values (e.g. temperature outside -150..200 range) emit a warning log
- If a fetch parses zero sensors (e.g. the station page format changed), a warning is logged and nothing is inserted for that interval
- Stale console pages are skipped: the station only refreshes its readings every few minutes, so polling more often re-serves an identical page. The daemon detects this using the station's own reported observation time (the `Time`-named field on `livedata.htm`, e.g. `CurrTime`): it skips the write when that time has not advanced *and* the sensor values are identical, so a genuine sub-minute update (an unchanged time but changed readings) is still stored. Consoles that expose no such field fall back to skipping when every sensor value matches the last stored reading. This prevents a single unchanged reading from being fabricated into many distinct per-minute observations. Because the reported time carries no timezone or seconds it is used only as a change signal - the stored `ts` remains the collector's wall clock. The first poll after a (re)start has no prior reading, so it always inserts
- Duplicate observations (same timestamp) are silently ignored via `INSERT OR IGNORE`
- Samples are scheduled against a monotonic clock so intervals do not drift with fetch latency
- If DHCP moves the station, automatic rediscovery rescans after consecutive failures and verifies the receiver by its learned MAC. See [receiver identity and DHCP rediscovery](#receiver-identity-and-dhcp-rediscovery) for temporary fallback, identity storage, and replacement/reset instructions
- Failed collection attempts back off: the first failure waits one polling interval, and each further consecutive failure doubles the wait, up to 10 minutes. The next valid page returns collection to its normal schedule. Receiver HTTP requests from collection, metadata, discovery, and the live API proxy are serialized by normalized hostname or IP address, including retries, within the process and across aw2sqlite processes run by the same user. Lock selection performs no DNS lookup. Different host keys, including hostname/IP aliases of the same receiver, can proceed independently; use a consistent address when serialization is required. See [being gentle with the station module](#being-gentle-with-the-station-module) for timeouts, cool-offs, and retries
- Every valid parsed page accepted by the receiver identity check resets consecutive fetch-failure and rediscovery counters, even when readings are unchanged or an insert fails. Unchanged pages still produce no new observation. A failed database insert is logged and does not publish an observation, print a successful recording, or establish stored-data recovery
- When an `[alerts]` config table is present, a `station_offline` webhook fires after `failure_threshold` consecutive failed collection attempts (default 3), including readable receiver identity mismatches, and a `station_online` webhook fires after the first fresh observation is successfully stored afterward. The online payload's `consecutive_failures` reports the largest uninterrupted failure streak while that offline notification was pending, even when valid pages reset the current counter before storage succeeds. Expected webhook validation and delivery errors are logged without interrupting collection. Each notifier caches validation of its current URL; a malformed URL supplied directly through `AlertConfig` warns once and skips delivery until the URL changes. Replacement URLs are validated again, and transport failures for valid URLs are logged on each failed attempt. If an identity mismatch triggers the offline event, its payload additionally contains `"reason": "identity_mismatch"`; ordinary offline and online payloads are unchanged. The POST body is JSON: `{"event": "station_offline", "station_url": "...", "consecutive_failures": 3, "timestamp": "2026-07-11T12:00:00+00:00"}`
- Sensor-name mappings, labels, and units are persisted in SQLite. The adjacent `<database_stem>_metadata.json` Datasette sidecar is refreshed when new sensor columns appear and can be regenerated offline after a restore (compatible with the [datasette-pint](https://github.com/simonw/datasette-pint) plugin)
- Press `Ctrl+C` to stop; on the main thread, `SIGTERM` (used by launchd/systemd/Docker) triggers the same graceful shutdown during startup and collection unless an opaque native handler is already installed (see [monitor shutdown behavior](#embedded-collection-recovery-monitor))

### Being gentle with the station module

The station's network module runs a small embedded web server, so aw2sqlite polls it
conservatively:

- **One request at a time.** Every request to the station (collection, metadata,
  rediscovery probes, and the `GET /` live proxy) waits its turn behind a per-host
  gate. aw2sqlite processes also take a per-host lock file in
  `~/.cache/aw2sqlite/locks/`, so `aw2sqlite once`, `aw2sqlite metadata` and the
  `aw2sqlite config` scan wait for a running `aw2sqlite serve` instead of overlapping
  it. They give up with a timeout after 2 minutes. The lock covers processes run by
  the same user on the same machine.
- **Connections close as soon as the page ends.** The module has only four
  connection records, and it frees one only when the client closes its end of the
  connection, or 29 seconds later. aw2sqlite opens a fresh connection for each
  request, only once the request is ready to send, and closes it as soon as the page
  ends, which frees the module's connection record. It never keeps connections open
  or reuses them.
- **Every request ends within 10 seconds.** The module reboots itself if its first
  Live Data response after a boot is still unfinished when its HTTP TIMEOUT countdown
  (about 14 seconds) runs out and a Live Data connection then ends, so aw2sqlite
  always closes its connection well before that:
  it allows 3 seconds to connect, at most 3 seconds of silence between reads, and
  10 seconds for the whole page, even if the page is still trickling in. These
  limits apply to discovery probes too, so a device on port 80 that accepts
  connections but never answers adds 3 seconds to a scan.
- **No back-to-back retries.** After a timeout or connection failure, nothing in the
  process contacts that host again for 10 seconds. Only the `GET /` live proxy
  retries automatically. It retries a timeout once, after that cool-off and on a new
  connection. Once it has its turn, a live API request therefore takes up to about
  30 seconds (a 10-second attempt, the 10-second cool-off, and a 10-second retry).
  If it gets its turn just after another request to the module failed, it first
  waits out the rest of that cool-off, so it can take up to about 40 seconds.
  Metadata refreshes don't retry; they are attempted again on a later collection
  cycle.
- **Backing off during outages.** The collection loop doesn't retry either. After a
  failed attempt it waits one polling interval, and each consecutive failure doubles
  the wait (2, 4, then 8 minutes) up to 10 minutes. A long outage therefore costs
  the module one request every 10 minutes, and the first valid page returns to the
  normal schedule. Alerts and rediscovery still count consecutive failed attempts,
  so with the default `failure_threshold = 3` a `station_offline` alert fires on the
  third failed attempt, about 3 minutes into an outage.
- **No duplicate requests.** A metadata refresh during collection reuses the Live
  Data page collected in that cycle and requests only `station.htm`. A rediscovery
  scan never opens a bare connection to the receiver's current address. Once the
  receiver's MAC is known, the scan skips that address entirely, since finding it
  there would change nothing, and stops as soon as the receiver answers elsewhere.
- **Complete pages only.** The module ends a page by closing the connection, without
  a Content-Length, so a page cut off mid-way would otherwise look complete.
  aw2sqlite rejects a page that doesn't end with `</html>`, or that falls short of a
  Content-Length it was given, as a partial page. A partial page is logged and
  recorded, nothing is stored, and the 10-second cool-off applies.

aw2sqlite can't see browsers or other software polling the module, so one thing is up
to you:

- **Close the module's own Live Data page.** While aw2sqlite is running, don't leave
  the module's Live Data page open in a browser tab with auto-refresh on (press
  **Stop Refresh**, or close the tab). Its refreshes go straight to the module and can
  overlap aw2sqlite's requests. To watch current readings, use aw2sqlite's
  [`GET /`](#http-json-api) endpoint instead, which shares aw2sqlite's queue. If the
  daemon log shows `Receiver busy`, something else is holding all four of the
  module's connection records.

### Receiver request log

`aw2sqlite serve` records every request it makes to the receiver in a
`receiver_fetches` table in the observations database. That covers collection,
metadata, rediscovery probes and `GET /`, with one row per attempt (a retry is its
own row). Successes and failures are both recorded, so fetch latency and outage
patterns can be analyzed with SQL.

| Column | Meaning |
|--------|---------|
| `started_at` | UTC start of the attempt, in the same text format as `observations.ts` |
| `host`, `path` | Normalized receiver host and the page requested |
| `priority` | `collector` (collection, metadata, rediscovery) or `normal` (API and other callers) |
| `outcome` | `ok`, `timeout`, `partial`, `busy`, `refused`, `reset`, `unreachable`, or `error`. `busy` means the module reset the connection right after accepting it, before any response, which it does when all four of its connection records are taken; `reset` is a reset at any other point |
| `phase` | How far the attempt got: `connect`, `wait` (connected, no response yet), `body`, or `done` |
| `connect_seconds`, `first_byte_seconds`, `total_seconds` | Seconds from the start until connected, until the response headers arrived, and until the attempt ended; `NULL` for a step never reached |
| `bytes_received` | Page bytes read |
| `status` | HTTP status, when a response arrived |
| `error` | Exception type and message for a failed attempt |

```sql
-- Latency of successful Live Data fetches over the last week
SELECT COUNT(*), ROUND(AVG(total_seconds), 3), MAX(total_seconds),
       SUM(total_seconds > 2), SUM(total_seconds > 5), SUM(total_seconds > 8)
FROM receiver_fetches
WHERE outcome = 'ok' AND path = '/livedata.htm'
  AND started_at >= datetime('now', '-7 days');

-- Connected, then no response at all
SELECT started_at, total_seconds, error FROM receiver_fetches
WHERE outcome = 'timeout' AND phase = 'wait'
ORDER BY started_at DESC LIMIT 20;

-- Times the module had no connection record free
SELECT started_at, priority, path FROM receiver_fetches
WHERE outcome = 'busy' ORDER BY started_at DESC LIMIT 20;

-- Failures by outcome and phase
SELECT outcome, phase, COUNT(*) FROM receiver_fetches
WHERE outcome != 'ok' GROUP BY outcome, phase ORDER BY COUNT(*) DESC;
```

The table is created on first use and needs no migration. At the default 60-second
interval it grows by about 80 MB a year. To trim it, run
`DELETE FROM receiver_fetches WHERE started_at < datetime('now', '-1 year')`.
A failure to record an attempt (for example on a read-only database) is logged as a
warning and never interrupts collection. One-shot commands (`once`, `metadata`,
`config`) don't record their requests.

### Receiver identity and DHCP rediscovery

Rediscovery is enabled by default; disable it with `enabled = false` in the
`[rediscovery]` table. After `failure_threshold` consecutive failures (default 2),
the collector scans the local IPv4 subnet. Scans run at most once every five
minutes. Once a MAC is known, relocation requires a positive MAC match; missing
neighbor-cache information never authorizes switching to another receiver. The
scan checks up to four devices at a time, and each device gets one request. The
receiver's current address never gets the port check: a bare connection would
reach a receiver that just failed before its cool-off ends. With a known MAC, the
scan skips that address and stops as soon as a device answers with the receiver's
MAC. Until a MAC is known, every device is probed, the current address included
(through the usual queue, after its cool-off), because the single-station fallback
below needs to see every candidate.

A successful collection at the configured URL learns the receiver's MAC from
the OS neighbor cache. The identity is saved atomically beside the database as
`<database-filename>.receiver.json`: `station.db` uses `station.db.receiver.json`,
while `station.sqlite` uses `station.sqlite.receiver.json`. Identity files have
owner-only permissions where supported and are synced with their parent directory
where the filesystem supports it. They contain `configured_url` and
`mac_address`; identities do not expire automatically. Changing the configured
URL starts a new identity scope. Relocated URLs remain in memory only, so a
restart retries the configured URL and may need to rediscover the saved MAC.

Until any identity is known, exactly one discovered station may be used as a
**temporary fallback**. Its readings are written to the configured database and
published normally, but its MAC is never saved as the configured receiver's
identity, even after later MAC capture or relocation. The fallback remains in
use for that process until a failure causes relocation or the process stops.
A restart returns to the configured URL and can learn its receiver instead.

Saved identity is loaded before startup metadata fetching. Collection, both
metadata requests, online `aw2sqlite metadata`/`once`, and the live API check the
actual fetched address before using a response. A readable different MAC causes
the response to be rejected. The live `/` endpoint returns `503` with
`{"error": "Receiver identity mismatch"}` instead of receiver readings, labels,
internal URLs, or MAC addresses. Database-backed endpoints,
including `/health`, continue independently. Relocation immediately refreshes
labels, units, and MQTT discovery even when sensor fields have not changed. A
positive match to the existing MAC retains only labels and units whose acquisition
was positively verified against that MAC; an unverified fallback clears all old
labels, units, and sensor names before reading the new receiver. Verification is
tracked separately for each field in memory. An unverified update with an exactly
unchanged label or unit keeps that field's existing evidence; a changed value
loses it until positively verified again.
A label uses its live-page identity evidence; a unit requires both metadata pages
to match the same MAC. Metadata loaded from SQLite has no verification provenance.
It may fill gaps only for sensor names in the current receiver update, so retired
database sensors do not add startup discovery entries. Failed startup fetches
leave gap-fill available until the first successful metadata refresh. Any
relocation permanently disables database gap-fill for that process, preventing
discarded source metadata from returning. Historical database and Datasette
metadata remain available.

Each metadata fetch records the expected identity and conflict history before
its two requests. It may be applied or persisted only when the expected identity
is unchanged and either both responses positively verify that MAC, or no conflict
was active initially and none occurred before the request was authorized.
Another thread's verified match cannot authorize earlier unverified responses.
Missing MAC information does not clear a conflict. A verified match permits a
later safe fetch to use startup gap-fill while that window is still open; a
conflicted fetch can recover immediately if both of its own responses verify
the expected MAC. A successful safe refresh or any relocation closes the seed
window for the run.

An unverified metadata refresh after a known conflict remains pending. Existing
labels, units, and discovery configurations stay in use, and unknown fields are
displayed by raw name. Observations and their MQTT publication continue, but
the unsafe metadata does not change stored labels/units or replace the sidecar,
and it does not publish discovery configurations. The existing retry schedule
applies, and an otherwise-open startup seed window remains open. Ordinary
missing-MAC metadata without a conflict remains available.

Both metadata responses must be accepted before any new metadata is persisted or
applied. Available labels and units are merged independently, preserving existing
fields when replacements are absent. Unlabeled sensors use raw names, without
inventing units or overwriting known labels with those raw names. Missing labels
alone do not trigger repeated refreshes. A later refresh can replace a raw name
with a receiver label. New columns and relocation trigger an immediate refresh;
failed refreshes otherwise retry on accepted collection attempts divisible by ten,
including unchanged pages, with at most one attempt per cycle. Failed startup
metadata requests print a compact unavailable message while collection continues.
These changes do not repair historical metadata or remove retained MQTT topics.

Missing MAC information at the current address still permits valid pages to be
used. This preserves collection when neighbor-cache access is unavailable, but
cannot positively identify the receiver. Bridge-networked containers and routed
networks may not expose the receiver's MAC; use a deployment with LAN neighbor
visibility for verified relocation, or explicitly update the configured URL.
Linux reads `/proc/net/arp` first. Platform-appropriate commands share a one-second
lookup timeout budget, and successful MAC results are not cached across polls.
Incomplete or malformed `/proc/net/arp` entries are ignored. Resolved executable
paths are passed literally, including directory names containing braces.

Receiver fetches, retries, and identity verification share a per-host gate.
Waiting collector requests, including metadata refreshes and rediscovery probes, take priority
over queued live API requests; each priority class is served in arrival order.
An API request already in progress is not interrupted, so its HTTP timeout/retry
(up to about 40 seconds; see
[being gentle with the station module](#being-gentle-with-the-station-module))
and verification time can still delay collection. The API continues to fetch a
fresh response for every request without a response cache or shared fetch.
Identity checking and persistence are disabled when rediscovery is disabled.

A mismatch counts toward offline/rediscovery thresholds and does not reset
failure counters. Each rejected cycle displays its reason; warnings are logged
on the first mismatch, when its details change, and at most every five minutes
while unchanged. A verified match clears mismatch diagnostics. Interactive
status lines are compact and bounded by terminal width; full mismatch and
metadata diagnostics remain in the daemon log. Wrapped observation rows are
counted when clearing the display. Captured output remains append-only.
One-off commands report a mismatch once, without promising automatic rediscovery.
The first daemon warning in each mismatch episode includes conditional
receiver-replacement/reset guidance; subsequent paced warnings contain only the
mismatch details. A positively verified match starts a new episode. CLI guidance
uses the selected configuration's resolved path with POSIX shell quoting, or
an explicitly labeled PowerShell command on Windows. PowerShell paths escape
both straight and typographic single quotes. Library callers without a config
path receive path-neutral instructions to use the collector's configuration.
Compact terminal statuses and the generic API error remain unchanged.

After replacing a receiver or deliberately changing its MAC, stop the collector,
confirm the configured URL selects the intended receiver, then run:

```sh
aw2sqlite receiver reset --config /path/to/config.toml
```

Restart the collector to learn the configured receiver on its next successful
collection. Reset uses an existing configuration without launching setup and is
safe to repeat when no identity exists. It removes identity state, not database
observations or configuration. Stop collection first because a running process
retains its identity in memory.

On collector startup, a matching legacy `<database-stem>.receiver.json` is
migrated to the new filename after the new file is durably written. `once` and
online `metadata` read identity without migrating, rewriting, or deleting its
files; offline metadata regeneration does not load identity. Only collection
startup enables automatic migration, under the collector's account. Identity
files remain owner-only; no ownership changes are performed. If an older
one-off command run under another account created an unreadable file, stop
collection and reset identity under the collector's account, repairing filesystem
permissions separately if required. An existing new-format file
takes precedence. Legacy identities are preserved because their learning origin
cannot be reconstructed; if an older version learned the wrong receiver through
fallback, use the reset procedure. Reset also removes matching legacy state so
it cannot reappear on restart.

### Database Schema

The `observations` table is created with a `NOT NULL` `ts` (TIMESTAMP) column
and a UNIQUE index for exact timestamp deduplication. Supplied ISO timestamps
are normalized to UTC. Sensor columns are added dynamically as `REAL` columns;
the `aw2sqlite_sensor_columns` table gives every raw station field a stable,
collision-free physical name and stores its label/unit metadata.

SQLite is configured with WAL journal mode, normal synchronous writes, in-memory temp storage, and 256MB memory-mapped I/O.

**→ [Full database design reference](https://hbmartin.github.io/ambientweather2sqlite/database/)** - schema evolution, timestamp semantics, indexes, migrations, concurrency, backup behavior, and integrity boundaries.

### Embedded collection recovery monitor

`aw2sqlite serve` monitors SQLite freshness in a background thread inside the
existing collector process. It needs no additional launchd or systemd job and
makes no extra HTTP requests to the receiver. The monitor continues checking
while a station request is stalled, including during startup metadata fetching.

By default it checks every 60 seconds and emits one **ERROR** in the daemon log
when observations are at least 300 seconds old. An empty database gets a
300-second startup grace period; an existing stale database is reported on the
first check. Collection retries and DHCP rediscovery continue. If the receiver
remains stalled, the error asks for a network check and a possible manual power
restart. The collector does not power-cycle equipment or restart itself.

Recovery is logged only after three distinct, advancing, recent observation
timestamps have been verified across checks. Repeated pages that produce no new
rows, repeated checks of the same row, failed inserts, unreadable databases, and
future timestamps cannot establish recovery. Another stale interval or database
read error resets partial recovery progress. Invalid and future timestamps are
reported separately and skipped when choosing the latest usable observation;
they cannot hide a stall or prevent valid advancing rows from proving recovery.
If no usable row remains, freshness ages from the last verified timestamp or
startup time. Stored observations are never rewritten or deleted by monitoring.
Each production check explicitly fetches the first row before sampling its
comparison clock, then streams remaining rows using that same time. A row
committed between check entry and the read is not mistaken for a future
timestamp. Caller-supplied comparison and monitor start times use UTC for age
calculations; naive times are interpreted as UTC and aware times preserve their
instant. The supplied start time is not modified, and fixed comparison times
never cause an additional wall-clock sample.
Existing stale-page detection still
uses the receiver's reported time and sensor values before storing observations.

Unexpected check failures are logged and monitoring continues at its configured
interval. Notification callback failures are logged without terminating the
monitor. Shutdown requests stop further checks and new notifications, then wait
up to one second for the monitor thread. An in-flight SQLite query or callback
can finish later; a warning records that bounded shutdown wait expiring. Threads
are not forcibly terminated.

SIGTERM handling is installed only on the main thread and the previous Python
handler is restored on exit. An opaque native handler is left unchanged because
Python cannot restore it through the signal API. A startup warning explains that
the SIGTERM translator was not installed and graceful SIGTERM shutdown depends
on the native handler. Ctrl+C handling still covers startup and collection.
Starting the daemon outside the main thread also emits one startup warning:
the embedding application's main-thread handler owns SIGTERM shutdown, and the
collector does not read or replace it from the worker thread.

The HTTP health endpoint has a separate purpose and threshold: it returns `503`
when observations are older than 180 seconds, while the collection monitor's
outage notification defaults to 300 seconds and uses verified recovery checks.
See [HTTP health](https://hbmartin.github.io/ambientweather2sqlite/api/#get-health-health-check) and
[monitoring recipes](https://hbmartin.github.io/ambientweather2sqlite/recipes/#uptime-monitoring).

Optional settings in `aw2sqlite.toml`:

```toml
[recovery]
enabled = true
stale_seconds = 300
check_interval_seconds = 60
recovery_observations = 3
```

All numeric settings must be positive integers. Set `enabled = false` to disable
the monitor. When using `start_daemon()` directly, pass a `RecoveryConfig` as
`recovery_config` to enable monitoring.

If `[alerts]` is configured, freshness transitions also send
`collection_stalled` and `collection_resumed` webhooks, once per transition.
Their payload includes `station_url`, `last_observation_ts`, `age_seconds`, and
the event's UTC `timestamp`. Use `collection_resumed` for consumers that require
verified collection recovery; `station_online` reports the earlier first
successful stored observation. These events describe collection only; downstream
prediction software must verify that it consumed the fresh observations.

## HTTP JSON API

When a port is configured, the daemon serves HTTP requests concurrently on background threads with CORS enabled. SQLite-only health and metrics requests can proceed while live requests wait for the receiver; requests using the same normalized host key are serialized. It binds to `localhost` by default; set `host` (or pass `--host`) to bind another address, e.g. `0.0.0.0` to serve the local network. When exposing the server, set `auth_token` in the config - every request must then send an `Authorization: Bearer <token>` header or it is rejected with `401`.

| Endpoint | Description |
|----------|-------------|
| `GET /` | Current readings fetched live from the station, with human-readable labels |
| `GET /daily` | Aggregates grouped by date |
| `GET /hourly` | Aggregates grouped by date and hour, 24 slots per day |
| `GET /range` | Aggregates over an arbitrary `[start, end)` window |
| `GET /health` | Health check; returns `503` once collection has stalled |
| `GET /metrics` | Database metrics as JSON, or Prometheus text for a scraper |

**→ [Full API reference](https://hbmartin.github.io/ambientweather2sqlite/api/)** - query parameters, response bodies, aggregation fields, timezone formats, and error codes.

## Recipes

Copy-paste configurations for [Datasette](https://hbmartin.github.io/ambientweather2sqlite/recipes/#datasette), [Prometheus and Grafana](https://hbmartin.github.io/ambientweather2sqlite/recipes/#prometheus-and-grafana), [Home Assistant](https://hbmartin.github.io/ambientweather2sqlite/recipes/#home-assistant), [uptime monitoring](https://hbmartin.github.io/ambientweather2sqlite/recipes/#uptime-monitoring), [nightly backups](https://hbmartin.github.io/ambientweather2sqlite/recipes/#nightly-backups), and [ad-hoc SQL analysis](https://hbmartin.github.io/ambientweather2sqlite/recipes/#ad-hoc-analysis).

## Development

Pull requests and issue reports are welcome. For major changes, please open an issue first to discuss what you would like to change.

```bash
uv sync --dev
uv run --locked pyroma .
uv run pytest tests/ --cov=ambientweather2sqlite
```

Package metadata uses [pyroma621](https://hbmartin.github.io/pyroma621/), pinned to
6.2.0. The `pyroma` command applies the project's strict 10/10 policy, including
advisory checks, locally and in CI. The pin makes checker upgrades deliberate.

**→ [Development guide](https://hbmartin.github.io/ambientweather2sqlite/development/)** - the full check suite, Semgrep rules, project conventions, and architecture diagrams.

## Legal

&copy; [Harold Martin](https://www.linkedin.com/in/harold-martin-98526971/) - released under [GPLv3](https://github.com/hbmartin/ambientweather2sqlite/blob/main/LICENSE.md)

AmbientWeather is a trademark of Ambient, LLC.
