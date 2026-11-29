# Phase 7: All-in-One Heroku Deployment, Docker & Operations

M-Stint is configured to deploy **both the Next.js UI (`web/out/`) and the Python FastAPI + WebSocket Backend (`src/mstint/`) together on a single Heroku app** (using `heroku/nodejs` + `heroku/python` buildpacks), or self-hosted via Docker.

---

## 1. Deploy Full App (UI + API + WebSockets) to Heroku

The repository root contains everything Heroku needs:
- `package.json`: runs `heroku-postbuild` (`npm --prefix web ci --include=dev && npm --prefix web run build`) to compile the static Next.js dashboard into `web/out/`.
- `Procfile`: `web: uvicorn mstint.deploy.asgi:create_app --factory --host 0.0.0.0 --port ${PORT:-8000} --workers 1` — serves the static UI at `/` and all REST/WebSocket feeds at `/api/*` and `/ws/*` on the same origin.
- `requirements.txt` + `pyproject.toml`: installs `mstint` and all Python dependencies.
- `.python-version`: pins `3.11.9`.

### Heroku CLI Setup

```powershell
# 1. Create Heroku app and configure Node.js + Python buildpacks in order
heroku create mstint-live
heroku buildpacks:add --index 1 heroku/nodejs -a mstint-live
heroku buildpacks:add --index 2 heroku/python -a mstint-live

# 2. (Optional) Attach Heroku Postgres & Redis for persistent calendar & cache
heroku addons:create heroku-postgresql:essential-0 -a mstint-live
heroku addons:create heroku-redis:mini -a mstint-live

# 3. Configure environment variables
# Default MSTINT_MODE=replay streams all 7 championships + /api/hub over live WebSockets 24/7!
heroku config:set `
  MSTINT_MODE=replay `
  MSTINT_REPLAY_SPEED=1.5 `
  MSTINT_REPLAY_LOOP=true `
  MSTINT_SYNC_REAL_CALENDAR=true `
  MSTINT_AUTO_CALENDAR_SYNC=true `
  MSTINT_CORS_ORIGINS=* `
  MSTINT_ADMIN_TOKEN=<strong-random-secret> `
  MSTINT_THROTTLE_MS=300 `
  -a mstint-live

# Optional Discord or Telegram 30s stall/error alert webhook:
# heroku config:set MSTINT_DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/... -a mstint-live

# 4. Deploy to Heroku
git push heroku main

# 5. Open the live dashboard
heroku open -a mstint-live
```

> **Heroku Dashboard (GitHub Auto-Deploy):** Make sure **Settings -> Buildpacks** lists `heroku/nodejs` **above** `heroku/python`, add the Config Vars above, and click **Deploy Branch (`main`)**.

---

## 2. Switching Heroku to Live Engine Mode (`MSTINT_MODE=engine`)

When running scheduled real feeds with the auto-scheduler (`-15m` ON / `+30m` OFF) and 30s stall watchdog:

```powershell
heroku config:set MSTINT_MODE=engine MSTINT_AUTO_SCHEDULER=true -a mstint-live
```

Upload upcoming weekend schedules using your operator token:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "https://mstint-live.herokuapp.com/api/schedule/bulk" `
  -Headers @{ "X-Admin-Token" = "<strong-random-secret>" } `
  -ContentType "application/json" `
  -Body '[{"sessionId":"f1-race","seriesId":"f1","eventId":"2026-f1","eventName":"Grand Prix","sessionName":"Race","sessionType":"RACE","startsAt":"2026-11-29T13:00:00Z","endsAt":"2026-11-29T15:00:00Z"}]'
```

`PostgresScheduleRepository` automatically runs `CREATE TABLE IF NOT EXISTS race_sessions` when `DATABASE_URL` is attached, and `RedisStateStore` activates automatically when `REDIS_URL` is attached.

---

## 3. Monitoring & Stall Alerts (`src/mstint/ops/alerts.py`)

- `FeedWatchdog` inspects all active `SessionScheduler` workers every `10s`.
- If a live adapter throws an error or sends **no upstream updates for 30 seconds** (`MSTINT_STALL_THRESHOLD_MS=30000`), `WebhookAlertNotifier` sends a deduplicated alert to **Discord** (`MSTINT_DISCORD_WEBHOOK_URL`), **Telegram** (`MSTINT_TELEGRAM_BOT_TOKEN` + `MSTINT_TELEGRAM_CHAT_ID`), or a generic JSON webhook (`MSTINT_ALERT_WEBHOOK_URL`), plus a `RECOVERED` alert once data resumes.

---

## 4. Optional Docker Self-Hosting (`Dockerfile` + `docker-compose.yml`)

```powershell
docker compose up --build -d
```
