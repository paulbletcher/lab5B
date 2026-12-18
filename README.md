# Kloud Kart: Module 5B (Spark Structured Streaming into PostgreSQL)

## Setup

1. Copy `.env.example` to `.env` (if `.env` does not exist) and fill in the password fields yourself. `.env` is gitignored. Never commit credentials.
2. Code reads credentials only from environment variables: `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.

## Start / stop

```powershell
docker compose up -d --build   # start
docker compose down            # stop
```

Apply the database schema with `scripts/init_db.ps1` (once implemented).

## Folder map

| Path | Purpose |
|---|---|
| `spark/` | Dockerfile for the Spark image |
| `jobs/` | Mounted into Spark at `/opt/kloudkart/jobs`. Everything Spark runs lives here |
| `sql/` | Database DDL, run in numeric order |
| `scripts/` | Host-side scripts (not run in Spark) |
| `landing/` | Generator output (gitignored) |
| `checkpoints/` | Spark checkpoints (gitignored) |
| `evidence/` | Proof from real runs: load_test, latency, alerts, drills, screenshots |
| `docs/adr/` | Architecture decision records |
| `event_generator.py` | Feed generator |
| `data_findings.md`, `latency_report.md`, `runbook.md`, `postmortem.md`, `memo_to_nana.md` | Lab deliverables |
