# Backend — Deployment Guide

Flask + Socket.IO API for the Guardsify production dashboard.

---

## 0. Rotate the previously committed credentials

The committed `.env` (now ignored by git) contained a real MongoDB Atlas
password. **Treat it as compromised**:

1. In MongoDB Atlas → Database Access, reset the password for the user
   `anasalsayed3_db_user`, or delete that user and create a new one with
   `readWrite` scoped to `guardsify_db` only.
2. Update the new value in `.env` and in your hosting provider's secrets.
3. Generate a fresh `SECRET_KEY`:
   ```bash
   python -c "import secrets; print(secrets.token_hex(32))"
   ```

`.env` is now in `.gitignore`; anyone who cloned this repo before still has
the old value.

---

## 1. Configure environment

```bash
cp .env.example .env
# edit MONGO_URI, SECRET_KEY, CORS_ORIGINS, etc.
```

| Variable        | Required | Notes                                                |
| --------------- | -------- | ---------------------------------------------------- |
| `SERVER_HOST`   | no       | Default `0.0.0.0`                                    |
| `SERVER_PORT`   | no       | Default `5002`                                       |
| `DEBUG_MODE`    | no       | **Must be `False` in production**                    |
| `SECRET_KEY`    | yes      | 32+ random bytes (hex)                               |
| `CORS_ORIGINS`  | yes      | Comma-separated origins, e.g. `https://app.acme.com` |
| `MONGO_URI`     | yes      | MongoDB connection string                            |

---

## 2. Option A — Run with Docker Compose

Self-contained stack (API + local MongoDB):

```bash
docker compose up -d --build
```

API will be available at `http://localhost:5002`. Health check at
`http://localhost:5002/health`.

To stop everything (keeps the Mongo volume):

```bash
docker compose down
```

If you use **MongoDB Atlas** instead of the bundled `mongo` service:

1. Set `MONGO_URI` in `.env` to the Atlas connection string.
2. In `docker-compose.yml`, either remove the `mongo` service entirely or
   comment out the `MONGO_URI: mongodb://mongo:27017/` line under
   `backend.environment` so the value from `.env` wins.
3. Run only the API container:
   ```bash
   docker compose up -d --build backend
   ```

---

## 3. Option B — Run the Docker image standalone

```bash
docker build -t guardsify-backend .
docker run -d --name guardsify-backend \
  -p 5002:5002 \
  --env-file .env \
  guardsify-backend
```

---

## 4. Option C — Render / Railway / Fly.io / Heroku

The repo includes a `Procfile`, `Dockerfile`, and pinned `runtime.txt`, so
most PaaS providers work out of the box.

- **Build command** (non-Docker buildpacks): `pip install -r requirements.txt`
- **Start command**:
  ```
  gunicorn -k eventlet -w 1 --timeout 120 --bind 0.0.0.0:$PORT server:app
  ```
- **Health check path**: `/health`
- **Required env vars**: `MONGO_URI`, `SECRET_KEY`, `CORS_ORIGINS`,
  `DEBUG_MODE=False`

### Socket.IO scaling note

Socket.IO needs a **single eventlet worker** per process (`-w 1`). To
serve more traffic, scale **horizontally** (more instances) and enable
**sticky sessions** at your load balancer / CDN. Do not increase the
worker count.

---

## 5. Pre-deploy checklist

- [ ] Rotated the previously-committed MongoDB password
- [ ] `SECRET_KEY` set to a fresh random value
- [ ] `DEBUG_MODE=False`
- [ ] `CORS_ORIGINS` limited to your real frontend origin(s)
- [ ] `/health` returns 200 from a fresh container
- [ ] HTTPS terminated upstream (load balancer / CDN)
- [ ] Mongo backups configured

---

## 6. Local development (no Docker)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # adjust MONGO_URI
python server.py
```

The dev server listens on `http://localhost:5002`.

---

## 7. Useful endpoints

| Method | Path                       | Purpose                                |
| ------ | -------------------------- | -------------------------------------- |
| GET    | `/health`                  | Liveness / readiness probe             |
| GET    | `/api/server/status`       | DB + ESP32 connectivity                |
| GET    | `/api/machine-config`      | ESP32 lane sync (stage targets, keys)  |
| GET    | `/api/esp32/config`        | Alias for `/api/machine-config`        |
| GET    | `/api/command?line=all`    | ESP32 polls for START/PAUSE commands   |
| POST   | `/data`                    | ESP32 telemetry + button events        |
| GET    | `/api/jobs/export`         | Job orders CSV/Excel export            |
| GET    | `/api/lane-completions`    | Per-lane finish log (dashboard table)  |
| GET    | `/api/lane-completions/export` | Lane completions CSV/Excel export  |
| GET    | `/api/production-log/export` | Unified jobs table CSV/Excel export |
| GET    | `/api/reports/quarterly`   | Quarterly factory report (xlsx / zip)  |

---

## 8. ESP32 + deployed API (Railway / HTTPS)

Set **`PUBLIC_URL`** in Railway Variables (no trailing slash):

```
PUBLIC_URL=https://productionbackend-production-1b08.up.railway.app
```

On Railway, **`RAILWAY_PUBLIC_DOMAIN`** is also detected automatically if `PUBLIC_URL` is unset.

When the backend starts it patches `production_dashboard/batch/batch.ino` with:

- `serverIP` = hostname (e.g. `your-app.up.railway.app`)
- `useHTTPS` = `true`
- `serverPort` = `443`

**After deploying the backend**, re-flash the ESP32 so it picks up the patched `batch.ino`.

Verify from a browser or curl:

```bash
curl https://YOUR-APP.up.railway.app/health
curl "https://YOUR-APP.up.railway.app/api/machine-config?machine=FAM%20Production%20Hub"
```

The config response should include `door_stage_key`, `door_stage_index`, and `door_expected_s` per lane.

Frontend production build — set in `.env.production` or Railway **build** variable:

```
REACT_APP_API_URL=https://productionbackend-production-1b08.up.railway.app
```

On Railway → **production_frontend** → Variables → add `REACT_APP_API_URL` and enable **Available at Build Time** (Docker ARG).

Backend CORS must allow the frontend origin:

```
CORS_ORIGINS=https://productionfrontend-production-cc41.up.railway.app
```

After pushing code fixes, redeploy **both** services. The JS bundle hash will change (e.g. `main.4623b027.js` → new hash) — that confirms the new build is live.

**Verify timezone fix is deployed:** open DevTools → Network → load `main.*.js` → search for `parseServerIso`. If missing, you are still on the old 8:45 PM build.
