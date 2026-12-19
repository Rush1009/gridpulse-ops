<div align="center">
  <img src="docs/hero.svg" alt="GridPulse Ops — smart-meter reliability lakehouse" width="100%" />
  <br/><br/>
  <a href="https://github.com/Rush1009/gridpulse-ops/actions/workflows/ci.yml"><img src="https://github.com/Rush1009/gridpulse-ops/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <img src="https://img.shields.io/badge/telemetry-synthetic_only-65dfbf?style=flat" alt="Synthetic telemetry only" />
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/Streamlit-operations_dashboard-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit dashboard" />
</div>

# GridPulse Ops

**A replay-safe smart-meter and grid-event lakehouse for feeder-level reliability operations.** It turns interval telemetry, outage reports, and arrival delays into quality-controlled operational metrics.

> Portfolio project using generated telemetry only. It does not connect to utility systems or send control commands.

## The idea

Grid operations teams work across two timelines: when electricity was used and when the meter reading arrived. GridPulse models both. It validates half-hour readings, keeps late events, quarantines malformed records, and builds feeder-day aggregates that make coverage, peak load, and outage duration visible together.

## Pipeline map

```mermaid
flowchart LR
  A[Smart meter intervals] --> B[Append-only bronze JSONL]
  C[Outage / grid events] --> B
  B --> D[Timestamp + bounds gates]
  D -->|valid| E[Silver meter and outage tables]
  D -->|invalid| Q[Quarantine with reason]
  E --> F[Gold feeder-day mart]
  F --> G[GridPulse operations dashboard]
  E --> H[Run ledger + lateness metrics]
  F --> H
```

| Layer | Responsibility |
|---|---|
| Bronze | Append the delivered event payloads for replay and traceability. |
| Quality gates | Check event type, timestamp parseability, interval alignment, and numeric bounds. |
| Quarantine | Keep rejected payloads with a clear reason. |
| Silver | Idempotently persist meter readings and outage records in SQLite. |
| Gold | Aggregate energy, feeder peak, interval coverage, late arrivals, and outage minutes by day. |
| Observability | Record accepted, quarantined, duplicate, and feeder-day counts per run. |

## Run the dashboard

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
streamlit run app.py
```

Open `http://localhost:8501`. The first launch seeds a synthetic fleet. Use **Run fresh interval batch** or **Replay same batch** to see pipeline outcomes and idempotency.

### Docker

```bash
docker compose up --build
```

## Data engineering signals

- **Event time and arrival time:** readings retain both interval start and ingestion timestamp; late arrival is measured explicitly.
- **Replay safety:** stable event IDs are silver-table primary keys; duplicate inserts are ignored.
- **Temporal quality gates:** half-hour alignment, parseable UTC timestamps, 0–25 kWh bounds, and positive outage durations.
- **Operational marts:** feeder-day rollups combine energy, peak load, coverage, late readings, and outage time.
- **Audit trail:** append-only landing plus a run ledger and quarantine table support replay and triage.

## Production mapping

The demo is local JSONL + SQLite. A production version could map landing to ADLS Gen2, transformations to Databricks or Fabric Delta, scheduling to Azure Data Factory, secrets to Key Vault, and operational alerting to Azure Monitor. See [architecture](docs/architecture.md) and [data contract](docs/data-contract.md).

Those are reference mappings only. This repo does not ingest live grid telemetry and is not connected to operational control systems.

## Project layout

```text
app.py                    Streamlit grid operations dashboard
gridpulse/pipeline.py     Synthetic events, validation, transforms
docs/architecture.md      Design and local-to-cloud mapping
docs/data-contract.md     Event and mart contracts
.github/workflows/ci.yml  Compile and Docker build workflow
```
