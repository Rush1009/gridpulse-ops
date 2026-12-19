"""Replay-safe smart meter and grid event pipeline. All inputs are synthetic."""
from __future__ import annotations

import hashlib
import json
import random
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "gridpulse.db"
BRONZE_PATH = ROOT / "data" / "bronze" / "grid-events.jsonl"


def connect(path: Path = DB_PATH) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


def init_db(db: sqlite3.Connection) -> None:
    db.executescript("""
    CREATE TABLE IF NOT EXISTS meter_readings(
      event_id TEXT PRIMARY KEY, meter_ref TEXT NOT NULL, feeder_id TEXT NOT NULL,
      interval_start TEXT NOT NULL, kwh REAL NOT NULL, ingested_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS grid_events(
      event_id TEXT PRIMARY KEY, outage_ref TEXT NOT NULL, feeder_id TEXT NOT NULL,
      started_at TEXT NOT NULL, ended_at TEXT NOT NULL, cause TEXT NOT NULL,
      ingested_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS quarantine(
      event_id TEXT PRIMARY KEY, event_type TEXT NOT NULL, reason TEXT NOT NULL,
      payload TEXT NOT NULL, quarantined_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS feeder_daily(
      feeder_id TEXT NOT NULL, service_date TEXT NOT NULL, energy_kwh REAL NOT NULL,
      peak_kw REAL NOT NULL, interval_count INTEGER NOT NULL,
      expected_intervals INTEGER NOT NULL, coverage_pct REAL NOT NULL,
      late_readings INTEGER NOT NULL, outage_count INTEGER NOT NULL,
      outage_minutes REAL NOT NULL, refreshed_at TEXT NOT NULL,
      PRIMARY KEY(feeder_id, service_date));
    CREATE TABLE IF NOT EXISTS run_ledger(
      run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT NOT NULL,
      input_count INTEGER NOT NULL, accepted_count INTEGER NOT NULL,
      quarantined_count INTEGER NOT NULL, duplicate_count INTEGER NOT NULL,
      feeder_days INTEGER NOT NULL, status TEXT NOT NULL);
    """)
    db.commit()


def _token(value: str) -> str:
    return "mtr_" + hashlib.sha256(("gridpulse-synthetic:" + value).encode()).hexdigest()[:12]


def generate_events(seed: int = 73, days: int = 4, meters: int = 24) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    start_day = (datetime.now(timezone.utc).date() - timedelta(days=days)).isoformat()
    base = datetime.fromisoformat(start_day).replace(tzinfo=timezone.utc)
    feeders = [f"FDR-{n:02d}" for n in range(1, 5)]
    events: list[dict[str, Any]] = []
    meter_feeder = {}
    for meter_no in range(meters):
        meter = _token(f"meter-{meter_no:04d}")
        feeder = feeders[meter_no % len(feeders)]
        meter_feeder[meter] = feeder
        baseline = rng.uniform(.18, 1.7)
        for slot in range(days * 48):
            event_time = base + timedelta(minutes=30 * slot)
            kwh = max(.05, rng.gauss(baseline, baseline * .22))
            hour = event_time.hour
            if 16 <= hour <= 21:
                kwh *= rng.uniform(1.25, 1.8)
            if rng.random() < .006:
                kwh *= rng.uniform(2.2, 3.8)  # intentional demand spike for review
            late = rng.random() < .045
            arrived = event_time + timedelta(minutes=rng.randint(35, 150) if late else rng.randint(1, 12))
            events.append({"event_id": f"read-{meter_no:04d}-{slot:05d}", "event_type": "reading",
              "meter_ref": meter, "feeder_id": feeder, "interval_start": event_time.isoformat(),
              "kwh": round(kwh, 4), "ingested_at": arrived.isoformat()})
    # Outage events have non-overlapping identifiers; some feeders get no outage in a run.
    outage_no = 0
    for feeder in feeders:
        if rng.random() < .78:
            for _ in range(rng.randint(1, 3)):
                outage_no += 1
                began = base + timedelta(minutes=30 * rng.randint(0, days * 48 - 1))
                duration = rng.randint(8, 95)
                events.append({"event_id": f"grid-{outage_no:04d}", "event_type": "outage",
                  "outage_ref": f"OUT-{outage_no:04d}", "feeder_id": feeder,
                  "started_at": began.isoformat(), "ended_at": (began + timedelta(minutes=duration)).isoformat(),
                  "cause": rng.choice(["equipment", "weather", "vegetation", "planned"]),
                  "ingested_at": (began + timedelta(minutes=duration + rng.randint(2, 20))).isoformat()})
    events.append({"event_id": "bad-reading-01", "event_type": "reading", "meter_ref": _token("bad-meter"),
      "feeder_id": "FDR-01", "interval_start": "not-a-timestamp", "kwh": -4.2,
      "ingested_at": datetime.now(timezone.utc).isoformat()})
    events.append({"event_id": "bad-outage-01", "event_type": "outage", "outage_ref": "OUT-BAD",
      "feeder_id": "FDR-02", "started_at": "2026-01-02T00:00:00+00:00",
      "ended_at": "2026-01-01T23:00:00+00:00", "cause": "unknown",
      "ingested_at": datetime.now(timezone.utc).isoformat()})
    events.append(dict(events[0]))  # deterministic duplicate for replay demonstration
    return events


def _parse_ts(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def _validate(event: dict[str, Any]) -> str | None:
    if not event.get("event_id"):
        return "missing event_id"
    kind = event.get("event_type")
    if kind == "reading":
        if not all(event.get(k) for k in ("meter_ref", "feeder_id", "interval_start", "ingested_at")):
            return "missing reading field"
        ts, ingested = _parse_ts(event["interval_start"]), _parse_ts(event["ingested_at"])
        if not ts: return "invalid interval_start"
        if not ingested: return "invalid ingested_at"
        if ts.minute not in (0, 30) or ts.second != 0: return "interval must align to 30 minutes"
        if not isinstance(event.get("kwh"), (int, float)): return "kwh must be numeric"
        if event["kwh"] < 0 or event["kwh"] > 25: return "kwh outside accepted bounds"
        return None
    if kind == "outage":
        if not all(event.get(k) for k in ("outage_ref", "feeder_id", "started_at", "ended_at", "cause", "ingested_at")):
            return "missing outage field"
        start, end = _parse_ts(event["started_at"]), _parse_ts(event["ended_at"])
        if not start or not end: return "invalid outage timestamp"
        if end <= start: return "outage end must be after start"
        if (end - start).total_seconds() > 24 * 3600: return "outage duration exceeds 24 hours"
        if event["cause"] not in {"equipment", "weather", "vegetation", "planned"}: return "unknown outage cause"
        return None
    return "unknown event_type"


def run_pipeline(events: list[dict[str, Any]] | None = None, db_path: Path = DB_PATH,
                 bronze_path: Path = BRONZE_PATH) -> dict[str, int | str]:
    events = generate_events() if events is None else events
    started = datetime.now(timezone.utc).isoformat()
    run_id = secrets.token_hex(8)
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    with bronze_path.open("a", encoding="utf-8") as file:
        for event in events:
            file.write(json.dumps(event, sort_keys=True) + "\n")
    db = connect(db_path)
    try:
        init_db(db)
        accepted = quarantined = duplicates = 0
        for event in events:
            reason = _validate(event)
            if reason:
                db.execute("INSERT OR IGNORE INTO quarantine VALUES(?,?,?,?,?)",
                  (str(event.get("event_id", "unknown")), event.get("event_type", "unknown"), reason,
                   json.dumps(event, sort_keys=True), datetime.now(timezone.utc).isoformat()))
                quarantined += 1
                continue
            if event["event_type"] == "reading":
                cursor = db.execute("INSERT OR IGNORE INTO meter_readings VALUES(?,?,?,?,?,?)",
                  (event["event_id"], event["meter_ref"], event["feeder_id"], event["interval_start"],
                   event["kwh"], event["ingested_at"]))
            else:
                cursor = db.execute("INSERT OR IGNORE INTO grid_events VALUES(?,?,?,?,?,?,?)",
                  (event["event_id"], event["outage_ref"], event["feeder_id"], event["started_at"],
                   event["ended_at"], event["cause"], event["ingested_at"]))
            accepted += cursor.rowcount
            duplicates += 1 - cursor.rowcount
        refreshed = datetime.now(timezone.utc).isoformat()
        db.execute("DELETE FROM feeder_daily")
        db.execute("""INSERT INTO feeder_daily
          SELECT r.feeder_id, substr(r.interval_start,1,10), SUM(r.kwh), MAX(r.kwh*2), COUNT(*),
            COUNT(DISTINCT r.meter_ref)*48,
            ROUND(100.0*COUNT(*)/(COUNT(DISTINCT r.meter_ref)*48),1),
            SUM(CASE WHEN julianday(r.ingested_at)-julianday(r.interval_start) > 30.0/1440 THEN 1 ELSE 0 END),
            (SELECT COUNT(*) FROM grid_events g WHERE g.feeder_id=r.feeder_id AND substr(g.started_at,1,10)=substr(r.interval_start,1,10)),
            COALESCE((SELECT SUM((julianday(g.ended_at)-julianday(g.started_at))*1440) FROM grid_events g
              WHERE g.feeder_id=r.feeder_id AND substr(g.started_at,1,10)=substr(r.interval_start,1,10)),0), ?
          FROM meter_readings r GROUP BY r.feeder_id, substr(r.interval_start,1,10)""", (refreshed,))
        feeder_days = db.execute("SELECT COUNT(*) FROM feeder_daily").fetchone()[0]
        db.execute("INSERT INTO run_ledger VALUES(?,?,?,?,?,?,?,?,?)",
          (run_id, started, datetime.now(timezone.utc).isoformat(), len(events), accepted,
           quarantined, duplicates, feeder_days, "SUCCESS"))
        db.commit()
        return {"run_id": run_id, "input": len(events), "accepted": accepted,
          "quarantined": quarantined, "duplicates": duplicates, "feeder_days": feeder_days}
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    print(json.dumps(run_pipeline(), indent=2))
