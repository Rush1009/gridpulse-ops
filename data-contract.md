# Event and mart contracts

All values are generated for this demo.

## Meter reading

| Field | Type | Rule |
|---|---|---|
| `event_id` | string | Required, unique source replay key |
| `meter_ref` | string | Stable synthetic token |
| `feeder_id` | string | Synthetic feeder identifier |
| `interval_start` | ISO timestamp | UTC, on the hour or half hour |
| `kwh` | number | 0–25 kWh per 30-minute interval |
| `ingested_at` | ISO timestamp | Arrival timestamp, retained to measure lateness |

## Grid event

| Field | Type | Rule |
|---|---|---|
| `event_id` | string | Required, unique source replay key |
| `outage_ref` | string | Synthetic outage identifier |
| `feeder_id` | string | Synthetic feeder identifier |
| `started_at`, `ended_at` | ISO timestamps | End must follow start; maximum 24-hour event |
| `cause` | enum | `equipment`, `weather`, `vegetation`, or `planned` |
| `ingested_at` | ISO timestamp | Arrival timestamp |

## Gold feeder-day mart

The grain is one feeder and service date. `peak_kw` is the maximum observed 30-minute interval converted to an average kW rate (`kWh × 2`). `coverage_pct` compares accepted interval count with expected meter slots. `late_readings` counts readings arriving more than 30 minutes after event time. Outage metrics summarize accepted grid events by feeder and outage start date.
