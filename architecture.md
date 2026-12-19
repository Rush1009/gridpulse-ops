# Architecture and operations

## Local implementation

The event generator creates smart-meter readings at a 30-minute grain and feeder outage reports. Bronze appends delivered JSON records to JSONL. Contract validation routes accepted events to normalized SQLite silver tables and invalid records to quarantine. The gold mart rolls up feeder and service date with energy, observed peak load, interval count and coverage, late-reading count, outage count, and outage minutes. A run ledger captures batch outcomes.

```mermaid
flowchart TB
  M[Smart meter fleet] --> L[Bronze event log]
  G[Grid outage reports] --> L
  L --> V{Validation}
  V -->|accepted| S[Silver readings + outages]
  V -->|rejected| Q[Quarantine + reason]
  S --> D[Gold feeder-day reliability mart]
  D --> U[Streamlit operations dashboard]
  S --> R[Run ledger]
  D --> R
```

## Cloud mapping

| Concern | Local demo | Illustrative Azure mapping |
|---|---|---|
| Landing | Append-only JSONL | ADLS Gen2 bronze storage |
| Transforms | Python + SQLite | Databricks / Fabric Spark + Delta |
| Orchestration | Local run button | Data Factory or Fabric Data Factory |
| Secrets | None required | Key Vault + managed identity |
| Monitoring | Run ledger + UI | Azure Monitor and Log Analytics |

This is a design mapping, not a deployed integration. Live grid use would require utility data agreements, hardened identity and network controls, backfill policies, retention, tested SLAs, and operational approval. No control interface exists here.

## Replay and late arrivals

Events land before transforms. Each event uses a stable source ID as the silver primary key, making a repeated batch idempotent. Readings store both interval time and ingestion time; rows with over 30 minutes of delay are counted as late. The feeder-day mart is refreshed from all accepted silver records, so replay and historical backfill produce the same aggregate for a given source set.

## Failure behavior

Invalid contract records are kept in quarantine with the source payload and a rejection reason. SQL or transform errors roll back the warehouse transaction and propagate to the caller. Since bronze writes before processing, a corrected batch can be replayed after the issue is fixed.
