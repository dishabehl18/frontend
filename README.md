# Cloud Log Monitoring (Free-Tier MVP)

Python (FastAPI) backend + Next.js dashboard with real-time streaming, analytics, and alerts. Designed to deploy on free services (Render, Vercel). Uses SQLite locally; switch to Postgres in cloud.

## Quick Start (Local)

- Prereqs: Python 3.10+, Node 18+

### Backend (FastAPI)

1) Create venv and install deps

```
cd services/api
python -m venv .venv
. .venv/Scripts/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

2) Run API (http://localhost:8000)
```
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### Frontend (Next.js)

```
cd webapp
npm install
npm run dev
```
Open http://localhost:3000

Set `NEXT_PUBLIC_API_URL` (defaults to http://localhost:8000) in `.env.local` if needed.

## Deploy (Free Tiers)

- Frontend: Vercel (connect `webapp/`)
- Backend: Render Web Service (connect `services/api/`)
- Database: Render Postgres or Neon (set `DATABASE_URL`)

## Env Vars

- API
  - `DATABASE_URL` (optional; defaults to `sqlite:///./data.db`)
  - `ALERT_ERROR_RATE_THRESHOLD` (default 0.05)
  - `ALERT_LATENCY_P95_MS` (default 800)
  - `SLACK_WEBHOOK_URL` (optional)
  - `SMTP_*` (optional for email)
- Webapp
  - `NEXT_PUBLIC_API_URL`

## Features

- POST /ingest: batch log ingest
- GET /logs: search + filters
- GET /alerts: view alerts
- POST /alerts/{id}/ack: ack alert
- GET /live: SSE stream for logs/alerts
- POST /import/excel: upload .xlsx and import

## Notes

- Locally uses SQLite; in cloud set Postgres `DATABASE_URL`.
- Real-time SSE updates power the dashboard stream.
- Basic alert rules: error-rate spike and latency p95 threshold.

## Grafana (Local, Optional)

You can run Grafana + Postgres via Docker for richer dashboards.

### Prereqs
- Install Docker Desktop for Windows (enable WSL2 backend).

### Start services
```
cd infra/docker
docker compose up -d
```
- Postgres: localhost:5432 (user: `app`, password: `app`, db: `logsdb`)
- Grafana: http://localhost:3001 (anonymous view enabled)

### Point backend to Postgres (so Grafana sees data)
- In a new terminal before starting API, set:
  - PowerShell:
    - `$env:DATABASE_URL="postgresql+psycopg2://app:app@localhost:5432/logsdb"`
- Then start API as usual. New logs will go to Postgres.

### Create charts in Grafana
Datasource is pre-provisioned as "Logs Postgres".

- Error rate per minute (last 60m):
```sql
SELECT date_trunc('minute', CAST(timestamp AS timestamp)) AS t,
       SUM(CASE WHEN level='ERROR' THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*),0) AS error_rate
FROM logs
WHERE CAST(timestamp AS timestamp) >= now() - interval '60 minutes'
GROUP BY t
ORDER BY t;
```

- Latency p95 per minute (requires metrics.latency_ms):
```sql
SELECT t, percentile_discrete(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_ms
FROM (
  SELECT date_trunc('minute', CAST(timestamp AS timestamp)) AS t,
         (NULLIF(json_extract_path_text(metrics, 'latency_ms'), '')::numeric) AS latency_ms
  FROM logs
  WHERE CAST(timestamp AS timestamp) >= now() - interval '60 minutes'
) s
WHERE latency_ms IS NOT NULL
GROUP BY t
ORDER BY t;
```

Note: If your Postgres version lacks `percentile_discrete`, use `percentile_cont(0.95)` instead.

### Viewing logs table
```sql
SELECT CAST(timestamp AS timestamp) AS ts, level, source, message
FROM logs
WHERE CAST(timestamp AS timestamp) >= now() - interval '60 minutes'
ORDER BY ts DESC
LIMIT 500;
```

### Importing historical Excel
Upload via the dashboard as before. If the API is pointed at Postgres, the data will appear in Grafana queries.
