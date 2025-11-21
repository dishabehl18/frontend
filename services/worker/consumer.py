import os
import json
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List

import orjson
import requests
from kafka import KafkaConsumer
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Config
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
LOG_TOPIC = os.getenv("LOG_TOPIC", "logs.raw")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "log-monitor")
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///../api/data.db")
API_BASE = os.getenv("API_BASE", "http://localhost:8000")
EVENTS_TOKEN = os.getenv("EVENTS_TOKEN")  # required to emit SSE via API

ERROR_RATE_THRESHOLD = float(os.getenv("ALERT_ERROR_RATE_THRESHOLD", "0.05"))
LATENCY_P95_MS = int(os.getenv("ALERT_LATENCY_P95_MS", "800"))

# DB
if DATABASE_URL.startswith("sqlite"):
    engine: Engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False},
    )
else:
    engine = create_engine(DATABASE_URL)

# Ensure tables exist (same schema as API)
with engine.begin() as cxn:
    cxn.exec_driver_sql(
        """
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            source TEXT,
            level TEXT,
            message TEXT,
            context TEXT,
            metrics TEXT,
            tags TEXT,
            received_at TEXT NOT NULL
        );
        """
    )
    cxn.exec_driver_sql(
        """
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id TEXT NOT NULL,
            severity TEXT NOT NULL,
            status TEXT NOT NULL,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL,
            count INTEGER NOT NULL,
            evidence TEXT
        );
        """
    )


def percentile(data: List[float], p: int) -> float:
    if not data:
        return 0.0
    data = sorted(data)
    k = (len(data) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(data) - 1)
    if f == c:
        return data[f]
    return data[f] + (data[c] - data[f]) * (k - f)


def upsert_alert(rule_id: str, severity: str, evidence: Dict[str, Any]):
    now = datetime.utcnow().isoformat()
    with engine.begin() as cxn:
        existing = cxn.execute(
            text("SELECT * FROM alerts WHERE rule_id = :rid AND status IN ('open','ack')"),
            {"rid": rule_id},
        ).mappings().first()
        if existing:
            cxn.execute(
                text(
                    "UPDATE alerts SET last_seen = :ls, count = count + 1, evidence = :ev WHERE id = :id"
                ),
                {"ls": now, "ev": json.dumps(evidence), "id": existing["id"]},
            )
            alert_id = existing["id"]
        else:
            res = cxn.execute(
                text(
                    "INSERT INTO alerts (rule_id, severity, status, first_seen, last_seen, count, evidence) "
                    "VALUES (:rid, :sev, 'open', :fs, :ls, 1, :ev)"
                ),
                {"rid": rule_id, "sev": severity, "fs": now, "ls": now, "ev": json.dumps(evidence)},
            )
            alert_id = res.lastrowid if hasattr(res, "lastrowid") else None
    # Emit to SSE via API if token provided
    if EVENTS_TOKEN:
        try:
            requests.post(
                f"{API_BASE}/events/emit",
                headers={"Authorization": f"Bearer {EVENTS_TOKEN}", "Content-Type": "application/json"},
                data=json.dumps({"type": "alert", "payload": {"id": alert_id, "rule_id": rule_id, "severity": severity, "evidence": evidence}}),
                timeout=2,
            )
        except Exception:
            pass


def evaluate_rules_window():
    now = datetime.utcnow()
    one_min_ago = (now - timedelta(minutes=1)).isoformat()
    five_min_ago = (now - timedelta(minutes=5)).isoformat()
    with engine.begin() as cxn:
        # Error rate per source last 1m
        err = cxn.execute(
            text(
                """
                SELECT source,
                       SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) AS errors,
                       COUNT(*) AS total
                  FROM logs
                 WHERE timestamp >= :t1
                 GROUP BY source
                """
            ),
            {"t1": one_min_ago},
        ).mappings().all()
        for r in err:
            total = r["total"] or 0
            errors = r["errors"] or 0
            rate = (errors / total) if total else 0.0
            if total >= 20 and rate >= ERROR_RATE_THRESHOLD:
                upsert_alert(
                    rule_id="error_rate_spike",
                    severity="high" if rate > 0.2 else "medium",
                    evidence={"source": r["source"], "errors": errors, "total": total, "rate": rate},
                )
        # Latency p95 last 5m
        lat = cxn.execute(
            text("SELECT metrics FROM logs WHERE timestamp >= :t5"),
            {"t5": five_min_ago},
        ).mappings().all()
        latencies: List[float] = []
        for row in lat:
            try:
                m = json.loads(row["metrics"] or "{}")
                if "latency_ms" in m:
                    latencies.append(float(m["latency_ms"]))
            except Exception:
                continue
        if latencies:
            p95 = percentile(latencies, 95)
            if p95 >= LATENCY_P95_MS:
                upsert_alert(
                    rule_id="latency_p95_threshold",
                    severity="medium" if p95 < LATENCY_P95_MS * 1.5 else "high",
                    evidence={"p95": p95, "n": len(latencies)},
                )


def emit_log_sse(payload: Dict[str, Any]):
    if not EVENTS_TOKEN:
        return
    try:
        requests.post(
            f"{API_BASE}/events/emit",
            headers={"Authorization": f"Bearer {EVENTS_TOKEN}", "Content-Type": "application/json"},
            data=json.dumps({"type": "log", "payload": payload}),
            timeout=2,
        )
    except Exception:
        pass


def main():
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP}, topic={LOG_TOPIC}")
    consumer = KafkaConsumer(
        LOG_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id=GROUP_ID,
        enable_auto_commit=True,
        auto_offset_reset="latest",
        value_deserializer=lambda v: orjson.loads(v),
        consumer_timeout_ms=1000,
    )
    last_eval = time.time()
    while True:
        try:
            for msg in consumer:
                e = msg.value
                # Map/validate
                ts = e.get("timestamp") or datetime.utcnow().isoformat()
                row = {
                    "timestamp": ts,
                    "source": e.get("source") or "unknown",
                    "level": str(e.get("level", "INFO")).upper(),
                    "message": str(e.get("message", "")),
                    "context": json.dumps(e.get("context") or {}),
                    "metrics": json.dumps(e.get("metrics") or {}),
                    "tags": json.dumps(e.get("tags") or []),
                    "received_at": datetime.utcnow().isoformat(),
                }
                # Insert into DB
                with engine.begin() as cxn:
                    cxn.execute(
                        text(
                            "INSERT INTO logs (timestamp, source, level, message, context, metrics, tags, received_at) "
                            "VALUES (:timestamp, :source, :level, :message, :context, :metrics, :tags, :received_at)"
                        ),
                        row,
                    )
                emit_log_sse(row)
                # Periodic rule evaluation (every ~5s)
                if time.time() - last_eval > 5:
                    evaluate_rules_window()
                    last_eval = time.time()
        except Exception as ex:
            # brief backoff
            time.sleep(1)


if __name__ == "__main__":
    main()
