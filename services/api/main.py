import os
import io
import time
import json
import threading
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any

import pandas as pd
from fastapi import FastAPI, UploadFile, File, HTTPException, Depends, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool
from fastapi.middleware.httpsredirect import HTTPSRedirectMiddleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware

try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None  # type: ignore

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./data.db")
ERROR_RATE_THRESHOLD = float(os.getenv("ALERT_ERROR_RATE_THRESHOLD", "0.05"))
LATENCY_P95_MS = int(os.getenv("ALERT_LATENCY_P95_MS", "800"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")  # e.g., localhost:9092
LOG_TOPIC = os.getenv("LOG_TOPIC", "logs.raw")
KAFKA_PUBLISH_ONLY = os.getenv("KAFKA_PUBLISH_ONLY", "false").lower() == "true"
EVENTS_TOKEN = os.getenv("EVENTS_TOKEN")

app = FastAPI(title="Cloud Log Monitoring API")

# Security & CORS settings
FRONTEND_ORIGIN = os.getenv("FRONTEND_ORIGIN", "http://localhost:3000")
ENABLE_HTTPS_REDIRECT = os.getenv("ENABLE_HTTPS_REDIRECT", "false").lower() == "true"

if ENABLE_HTTPS_REDIRECT:
    app.add_middleware(HTTPSRedirectMiddleware)

# Trusted hosts
TRUSTED_HOSTS = [h.strip() for h in os.getenv("TRUSTED_HOSTS", "localhost,127.0.0.1").split(",") if h.strip()]
app.add_middleware(TrustedHostMiddleware, allowed_hosts=TRUSTED_HOSTS)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[FRONTEND_ORIGIN],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["content-type", "authorization"],
)

class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        # HSTS (only matters over HTTPS)
        response.headers.setdefault("Strict-Transport-Security", "max-age=63072000; includeSubDomains; preload")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        return response

app.add_middleware(SecurityHeadersMiddleware)

# DB setup
if DATABASE_URL.startswith("sqlite"):
    engine: Engine = create_engine(
        DATABASE_URL,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
else:
    engine = create_engine(DATABASE_URL)

# Kafka producer (optional)
producer: Optional[KafkaProducer] = None  # type: ignore[assignment]
if KAFKA_BOOTSTRAP and KafkaProducer is not None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=5,
            acks=1,
        )
    except Exception:
        producer = None

# Init tables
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

# Simple in-process pubsub for SSE
subscribers: List[Any] = []  # list of Queues
from queue import Queue

def publish(event_type: str, payload: Dict[str, Any]):
    data = {"type": event_type, "payload": payload, "ts": datetime.utcnow().isoformat()}
    for q in list(subscribers):
        try:
            q.put_nowait(data)
        except Exception:
            pass

class LogEvent(BaseModel):
    timestamp: datetime
    source: Optional[str] = None
    level: str = Field(default="INFO")
    message: str
    context: Optional[Dict[str, Any]] = None
    metrics: Optional[Dict[str, Any]] = None
    tags: Optional[List[str]] = None

class IngestRequest(BaseModel):
    events: List[LogEvent]

@app.post("/ingest")
def ingest(req: IngestRequest, request: Request):
    # Optional bearer token protection
    ingest_token = os.getenv("INGEST_TOKEN")
    if ingest_token:
        auth = request.headers.get("authorization", "")
        parts = auth.split()
        if len(parts) != 2 or parts[0].lower() != "bearer" or parts[1] != ingest_token:
            raise HTTPException(status_code=401, detail="Unauthorized")
    received_at = datetime.utcnow().isoformat()
    rows = []
    for e in req.events:
        rows.append({
            "timestamp": e.timestamp.isoformat(),
            "source": e.source or "unknown",
            "level": e.level.upper(),
            "message": e.message,
            "context": json.dumps(e.context or {}),
            "metrics": json.dumps(e.metrics or {}),
            "tags": json.dumps(e.tags or []),
            "received_at": received_at,
        })
    if not rows:
        return {"ingested": 0}
    # Publish to Kafka if configured
    if producer:
        for r in rows:
            try:
                producer.send(LOG_TOPIC, r)
            except Exception:
                pass
        try:
            producer.flush(timeout=2)
        except Exception:
            pass
    # Persist to DB unless KAFKA_PUBLISH_ONLY is enabled
    if not KAFKA_PUBLISH_ONLY:
        with engine.begin() as cxn:
            for r in rows:
                cxn.execute(
                    text(
                        "INSERT INTO logs (timestamp, source, level, message, context, metrics, tags, received_at) "
                        "VALUES (:timestamp, :source, :level, :message, :context, :metrics, :tags, :received_at)"
                    ),
                    r,
                )
    for r in rows:
        publish("log", r)
    try:
        evaluate_rules()
    except Exception:
        pass
    return {"ingested": len(rows)}

@app.get("/logs")
def get_logs(
    q: Optional[str] = Query(default=None),
    level: Optional[str] = Query(default=None),
    source: Optional[str] = Query(default=None),
    since_minutes: int = Query(default=60),
    limit: int = Query(default=200),
):
    since_iso = (datetime.utcnow() - timedelta(minutes=since_minutes)).isoformat()
    clauses = ["timestamp >= :since"]
    params: Dict[str, Any] = {"since": since_iso}
    if q:
        clauses.append("(message LIKE :q OR context LIKE :q)")
        params["q"] = f"%{q}%"
    if level:
        clauses.append("level = :level")
        params["level"] = level.upper()
    if source:
        clauses.append("source = :source")
        params["source"] = source
    sql = f"SELECT * FROM logs WHERE {' AND '.join(clauses)} ORDER BY timestamp DESC LIMIT :limit"
    params["limit"] = limit
    with engine.begin() as cxn:
        rows = cxn.execute(text(sql), params).mappings().all()
    return {"items": [dict(r) for r in rows]}

@app.get("/alerts")
def list_alerts(status: Optional[str] = None, limit: int = 100):
    sql = "SELECT * FROM alerts"
    params: Dict[str, Any] = {}
    if status:
        sql += " WHERE status = :status"
        params["status"] = status
    sql += " ORDER BY last_seen DESC LIMIT :limit"
    params["limit"] = limit
    with engine.begin() as cxn:
        rows = cxn.execute(text(sql), params).mappings().all()
    return {"items": [dict(r) for r in rows]}

@app.post("/alerts/{alert_id}/ack")
def ack_alert(alert_id: int):
    with engine.begin() as cxn:
        res = cxn.execute(
            text("UPDATE alerts SET status = 'ack' WHERE id = :id"), {"id": alert_id}
        )
    publish("alert_ack", {"id": alert_id})
    return {"updated": True}

@app.get("/live")
async def live_stream():
    q: Queue = Queue(maxsize=1000)
    subscribers.append(q)

    async def event_generator():
        try:
            while True:
                data = await app.state.loop.run_in_executor(None, q.get)
                yield f"data: {json.dumps(data)}\n\n"
        except Exception:
            pass
        finally:
            if q in subscribers:
                subscribers.remove(q)

    return StreamingResponse(event_generator(), media_type="text/event-stream")

@app.post("/import/excel")
async def import_excel(file: UploadFile = File(...)):
    if not file.filename.lower().endswith((".xlsx", ".xls")):
        raise HTTPException(status_code=400, detail="Only .xlsx/.xls supported")
    content = await file.read()
    df = pd.read_excel(io.BytesIO(content))
    required = {"timestamp", "message"}
    missing = required - set(df.columns)
    if missing:
        raise HTTPException(status_code=400, detail=f"Missing columns: {missing}")
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df = df.dropna(subset=["timestamp"])  # drop invalid timestamps
    rows = []
    received_at = datetime.utcnow().isoformat()
    for _, row in df.iterrows():
        rows.append({
            "timestamp": row["timestamp"].to_pydatetime().isoformat(),
            "source": str(row.get("source", "excel")),
            "level": str(row.get("level", "INFO")).upper(),
            "message": str(row["message"]),
            "context": json.dumps(row.get("context", {}) if isinstance(row.get("context"), dict) else {}),
            "metrics": json.dumps(row.get("metrics", {}) if isinstance(row.get("metrics"), dict) else {}),
            "tags": json.dumps(row.get("tags", []).split(",") if isinstance(row.get("tags"), str) else []),
            "received_at": received_at,
        })
    with engine.begin() as cxn:
        for r in rows:
            cxn.execute(
                text(
                    "INSERT INTO logs (timestamp, source, level, message, context, metrics, tags, received_at) "
                    "VALUES (:timestamp, :source, :level, :message, :context, :metrics, :tags, :received_at)"
                ),
                r,
            )
    for r in rows:
        publish("log", r)
    try:
        evaluate_rules()
    except Exception:
        pass
    return {"imported": len(rows)}

# Basic alert evaluation: error-rate spike and latency p95 threshold

def evaluate_rules():
    now = datetime.utcnow()
    one_min_ago = (now - timedelta(minutes=1)).isoformat()
    five_min_ago = (now - timedelta(minutes=5)).isoformat()
    with engine.begin() as cxn:
        # Error rate per source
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
            if total >= 20 and rate >= ERROR_RATE_THRESHOLD:  # guard small samples
                upsert_alert(
                    rule_id="error_rate_spike",
                    severity="high" if rate > 0.2 else "medium",
                    evidence={"source": r["source"], "errors": errors, "total": total, "rate": rate},
                )
        # Latency p95 from metrics.latency_ms if present
        lat = cxn.execute(
            text(
                """
                SELECT metrics FROM logs WHERE timestamp >= :t5
                """
            ),
            {"t5": five_min_ago},
        ).mappings().all()
        latencies = []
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
            alert = {"id": existing["id"], "rule_id": rule_id, "severity": severity, "evidence": evidence}
        else:
            res = cxn.execute(
                text(
                    "INSERT INTO alerts (rule_id, severity, status, first_seen, last_seen, count, evidence) "
                    "VALUES (:rid, :sev, 'open', :fs, :ls, 1, :ev)"
                ),
                {"rid": rule_id, "sev": severity, "fs": now, "ls": now, "ev": json.dumps(evidence)},
            )
            alert_id = res.lastrowid if hasattr(res, "lastrowid") else None
            alert = {"id": alert_id, "rule_id": rule_id, "severity": severity, "evidence": evidence}
    publish("alert", alert)

@app.get("/metrics")
def get_metrics(minutes: int = 60):
    now = datetime.utcnow()
    start = now - timedelta(minutes=minutes)
    start_iso = start.isoformat()
    # Per-minute error/total
    with engine.begin() as cxn:
        rows = cxn.execute(
            text(
                """
                SELECT substr(timestamp,1,16) AS minute,
                       SUM(CASE WHEN level='ERROR' THEN 1 ELSE 0 END) AS errors,
                       COUNT(*) AS total
                  FROM logs
                 WHERE timestamp >= :t0
                 GROUP BY minute
                 ORDER BY minute
                """
            ),
            {"t0": start_iso},
        ).mappings().all()
        lat_rows = cxn.execute(
            text(
                """
                SELECT substr(timestamp,1,16) AS minute, metrics
                  FROM logs
                 WHERE timestamp >= :t0
                """
            ),
            {"t0": start_iso},
        ).mappings().all()

    # Build minute buckets
    def minute_key(dt: datetime) -> str:
        return dt.strftime("%Y-%m-%dT%H:%M")

    bucket_keys = []
    cur = start.replace(second=0, microsecond=0)
    end = now.replace(second=0, microsecond=0)
    while cur <= end:
        bucket_keys.append(minute_key(cur))
        cur += timedelta(minutes=1)

    counts: Dict[str, Dict[str, Any]] = {k: {"errors": 0, "total": 0} for k in bucket_keys}
    for r in rows:
        m = r["minute"]
        if m in counts:
            counts[m]["errors"] = int(r["errors"] or 0)
            counts[m]["total"] = int(r["total"] or 0)

    # Latency lists per minute
    lats: Dict[str, list] = {k: [] for k in bucket_keys}
    for r in lat_rows:
        m = r["minute"]
        if m not in lats:
            continue
        try:
            data = json.loads(r["metrics"] or "{}")
            if "latency_ms" in data:
                lats[m].append(float(data["latency_ms"]))
        except Exception:
            continue

    out = []
    for k in bucket_keys:
        total = counts[k]["total"]
        errors = counts[k]["errors"]
        rate = (errors / total) if total else 0.0
        p95 = percentile(lats[k], 95) if lats[k] else 0.0
        out.append({"t": k, "total": total, "errors": errors, "error_rate": rate, "p95_ms": p95})

    return {"since": start_iso, "until": now.isoformat(), "buckets": out}

@app.post("/events/emit")
def emit_event(request: Request, payload: Dict[str, Any]):
    if not EVENTS_TOKEN:
        raise HTTPException(status_code=403, detail="EVENTS_TOKEN not configured")
    auth = request.headers.get("authorization", "")
    parts = auth.split()
    if len(parts) != 2 or parts[0].lower() != "bearer" or parts[1] != EVENTS_TOKEN:
        raise HTTPException(status_code=401, detail="Unauthorized")
    evt_type = payload.get("type")
    evt_payload = payload.get("payload", {})
    if not evt_type:
        raise HTTPException(status_code=400, detail="Missing type")
    publish(str(evt_type), evt_payload if isinstance(evt_payload, dict) else {"data": evt_payload})
    return {"ok": True}
