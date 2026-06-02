import os
os.environ['EVENTLET_NO_GREENDNS'] = 'yes'
import eventlet
eventlet.hubs.use_hub("poll")
eventlet.monkey_patch()
from flask import Flask, request, jsonify, render_template_string
from flask_sock import Sock
from flask_cors import CORS
from flask_socketio import SocketIO, emit
import csv
import os
import math
import pandas as pd
from datetime import datetime, timedelta, timezone
import json
import sys
import socket
import re
import threading
import time
import traceback
import uuid
from pathlib import Path
from dotenv import load_dotenv
import pymongo
from bson import ObjectId

from production_advisor import (
    build_global_advisor,
    build_job_advisor,
    maybe_llm_polish_advisor,
)

# Load environment variables from .env file
load_dotenv()
# Configuration from .env file
SERVER_HOST = os.getenv('SERVER_HOST', '0.0.0.0')
SERVER_PORT = int(os.getenv('PORT', os.getenv('SERVER_PORT', 5002)))
WIFI_SSID = os.getenv('WIFI_SSID', 'YOUR_WIFI')
WIFI_PASSWORD = os.getenv('WIFI_PASSWORD', '')
PUBLIC_URL = os.getenv('PUBLIC_URL', '').strip().rstrip('/')
if not PUBLIC_URL:
    _railway_domain = (os.getenv('RAILWAY_PUBLIC_DOMAIN') or '').strip()
    if _railway_domain:
        PUBLIC_URL = f"https://{_railway_domain}"

MACHINE_NAME = os.getenv('MACHINE_NAME', 'FAM Production Hub')
LINE_NAME = os.getenv('LINE_NAME', 'door')
CSV_FILE = os.getenv('CSV_FILE', 'wood_line_data.csv')
DASHBOARD_TITLE = os.getenv('DASHBOARD_TITLE', 'ESP32 Batch Tracker - Production Dashboard')
# Default to False in production. Set DEBUG_MODE=True only for local development.
DEBUG_MODE = os.getenv('DEBUG_MODE', 'False').lower() == 'true'
# Mongo URI: empty string from Railway still overrides getenv default — normalize.
_mongo_raw = (os.getenv("MONGO_URI") or os.getenv("MONGO_URL") or os.getenv("DATABASE_URL") or "").strip().strip('"').strip("'")
_is_railway = bool(os.getenv("RAILWAY_ENVIRONMENT") or os.getenv("RAILWAY_PROJECT_ID"))
_use_local_store = (os.getenv("USE_LOCAL_STORE") or "").strip().lower() in ("1", "true", "yes")
if not _mongo_raw and not _use_local_store:
    if _is_railway:
        print(
            "❌ MongoDB: No connection string. Set MONGO_URI (or MONGO_URL / DATABASE_URL) "
            "in Railway Variables to your MongoDB URI (e.g. from the MongoDB plugin)."
        )
        sys.exit(1)
    _mongo_raw = "mongodb://127.0.0.1:27017/"
MONGO_URI = _mongo_raw
SECRET_KEY = os.getenv('SECRET_KEY', os.urandom(32).hex())
# Comma-separated allowlist of origins (e.g. https://app.example.com,https://example.com).
# Use "*" only for development.
CORS_ORIGINS = os.getenv('CORS_ORIGINS', 'http://localhost:3000,http://127.0.0.1:3000')
_cors_origins_list = [o.strip() for o in CORS_ORIGINS.split(',') if o.strip()] if CORS_ORIGINS != '*' else '*'

# Storage: MongoDB in production; JSON files when USE_LOCAL_STORE=1 or Mongo unreachable locally.
mongo_client = None
db_storage_mode = "mongodb"
_mongo_sel_ms = int(os.getenv("MONGO_SERVER_SELECTION_TIMEOUT_MS", "5000"))
_mongo_conn_ms = int(os.getenv("MONGO_CONNECT_TIMEOUT_MS", "5000"))

if _use_local_store:
    from local_store import LocalDatabase
    _local_db = LocalDatabase(Path(__file__).parent / "local_data")
    jobs_col = _local_db["jobs"]
    state_col = _local_db["state"]
    events_col = _local_db["events"]
    lane_completions_col = _local_db["lane_completions"]
    db_storage_mode = "local_json"
    print(f"📁 Using local JSON store ({Path(__file__).parent / 'local_data'})")
else:
    try:
        mongo_client = pymongo.MongoClient(
            MONGO_URI,
            serverSelectionTimeoutMS=_mongo_sel_ms,
            connectTimeoutMS=_mongo_conn_ms,
        )
        mongo_client.admin.command("ping")
        db = mongo_client["guardsify_db"]
        jobs_col = db["jobs"]
        state_col = db["state"]
        events_col = db["events"]
        lane_completions_col = db["lane_completions"]
        _safe = MONGO_URI.split("@")[-1] if "@" in MONGO_URI else MONGO_URI
        print(f"🔌 Connected to MongoDB ({_safe})")
    except Exception as e:
        if _is_railway:
            print(f"❌ MongoDB Connection Error: {e}")
            print(
                "   Fix: In Railway → Variables, set MONGO_URI to the full URI from your Mongo service "
                "(no empty value, no stray commas). Often the plugin exposes MONGO_URL — copy that value "
                "into MONGO_URI or use DATABASE_URL if that is your Mongo string."
            )
            sys.exit(1)
        from local_store import LocalDatabase
        _local_db = LocalDatabase(Path(__file__).parent / "local_data")
        jobs_col = _local_db["jobs"]
        state_col = _local_db["state"]
        events_col = _local_db["events"]
        lane_completions_col = _local_db["lane_completions"]
        db_storage_mode = "local_json"
        print(f"⚠️ MongoDB unavailable ({e}); using local JSON store instead.")
        print(f"   Set USE_LOCAL_STORE=1 to skip the Mongo attempt on startup.")

# ESP32 connection tracking
esp32_last_seen = None
esp32_connection_count = 0
esp32_last_batch_id = None

# Job Queue Persistence
QUEUE_FILE = 'job_queue_persistence.json'
job_queue = [] # Initialized early

def save_job_queue():
    # Now handled directly in CRUD endpoints, but we can maintain a global list for some functions
    global job_queue
    try:
        # Sync global job_queue with DB if needed, but better to just use DB
        pass
    except Exception as e:
        print(f"❌ Error syncing job queue: {e}")

def load_job_queue(verbose=False):
    global job_queue
    try:
        # Load active jobs from MongoDB
        job_queue = list(jobs_col.find({"status": {"$ne": "FINISHED"}}, {"_id": 0}))
        if verbose:
            print(f"📂 Loaded {len(job_queue)} active jobs from MongoDB.", flush=True)
    except Exception as e:
        print(f"❌ Error loading jobs from MongoDB: {e}", flush=True)
        job_queue = []

load_job_queue(verbose=True)

# Command queue for ESP32 control (per line)
pending_commands = {
    "door": None,
    "frame": None,
    "arch": None
}
# Factory Config Persistence
CONFIG_FILE = 'factory_config.json'
STATE_FILE = 'production_state.json'
factory_config = {
    "machines": {"door": [], "frame": [], "arch": []},
    "materials": {},
    "line_flow": ["door", "frame", "arch"]
}

def load_factory_config():
    global factory_config
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, 'r') as f:
                factory_config = json.load(f)
            print(f"⚙️ Loaded factory config from {CONFIG_FILE}")
        except Exception as e:
            print(f"❌ Error loading config: {e}")

def save_factory_config():
    with open(CONFIG_FILE, 'w') as f:
        json.dump(factory_config, f, indent=2)

def save_production_state():
    try:
        for line in all_production_lines():
            data = production_state.get(line)
            if not data:
                continue
            payload = {**data, "line": line}
            # Remove duplicate lane rows (local JSON upserts without a line key created extras).
            state_col.delete_many({"line": line})
            state_col.update_one({"line": line}, {"$set": payload}, upsert=True)
    except Exception as e:
        print(f"❌ Error saving state to MongoDB: {e}")


def reconcile_production_state_with_queue(verbose=False):
    """Release primary jobs that finished — never wipe lane_queue or stage0_job."""
    global production_state
    active_ids = {str(j.get("order_id")) for j in job_queue if j.get("order_id")}
    changed = False
    for line in all_production_lines():
        st = production_state[line]
        oid = st.get("order_id")
        if not oid:
            continue
        if str(oid) in active_ids:
            continue
        if verbose:
            print(
                f"🧹 Releasing finished primary on {line} ({oid} no longer in active queue)",
                flush=True,
            )
        had_stage0 = bool(get_parallel_jobs(line))
        had_queue = bool(get_lane_queue(line))
        clear_active_job_from_lane(line, status="STOPPED")
        changed = True
        if had_stage0:
            promote_stage0_to_primary(line, sync_client=False)
            try_start_stage0_from_lane_queue(line, sync_client=False)
        elif had_queue:
            advance_lane_after_job_done(line, sync_client=False)
    if changed:
        save_production_state()
        save_job_queue()


def load_production_state(verbose=False):
    global production_state
    try:
        for line in all_production_lines():
            production_state[line] = _idle_line_state()
        cursor = state_col.find({}, {"_id": 0})
        for doc in cursor:
            line = doc.get("line")
            if line in production_state:
                production_state[line].update(
                    {k: v for k, v in doc.items() if k != "line"}
                )
        reconcile_production_state_with_queue(verbose=verbose)
        for ln in all_production_lines():
            _migrate_line_parallel_state(production_state[ln])
            reconcile_lane_parallel_jobs(ln, try_promote=True)
        if verbose:
            print("⚙️ Loaded production state from MongoDB", flush=True)
        # Compact duplicate persisted lane documents into one row per line.
        save_production_state()
    except Exception as e:
        print(f"❌ Error loading state from MongoDB: {e}", flush=True)

_last_db_refresh_ts = 0.0
_DB_REFRESH_MIN_INTERVAL_SEC = 2.0


def refresh_runtime_from_db(force=False, verbose=False, reload_lines=False):
    """Reload job queue from storage; optionally reload line state (startup only)."""
    global _last_db_refresh_ts
    now = time.time()
    if not force and (now - _last_db_refresh_ts) < _DB_REFRESH_MIN_INTERVAL_SEC:
        return
    _last_db_refresh_ts = now
    try:
        load_job_queue(verbose=verbose)
        if reload_lines:
            load_production_state(verbose=verbose)
        else:
            reconcile_production_state_with_queue(verbose=verbose)
    except Exception as e:
        print(f"⚠️ refresh_runtime_from_db: {e}", flush=True)


def lane_log(message):
    """Visible in the server terminal for bulk lane API debugging."""
    print(f"[lanes] {message}", flush=True)

# Helpers that use dynamic config
def get_machines_list(line):
    return factory_config["machines"].get(line, [])

def get_material_leads():
    return factory_config.get("materials", {})


def build_material_lead_rows(job):
    """Per-material lead rows for the timeline analyzer (Settings lead + job imported_at)."""
    config = get_material_leads()
    mats = job.get("materials") if isinstance(job, dict) else None
    if not isinstance(mats, list) or len(mats) == 0:
        mats = []
        legacy = (job or {}).get("material")
        legacy_lead = (job or {}).get("lead_time")
        if legacy:
            for part in str(legacy).split(","):
                name = part.strip()
                if name:
                    mats.append({"name": name, "lead_time": legacy_lead})
        elif legacy_lead is not None:
            mats = [{"name": "Material", "lead_time": legacy_lead}]
    now = datetime.now()
    today = now.date()
    elapsed = 0
    imp = (job or {}).get("imported_at")
    if imp:
        try:
            t = datetime.fromisoformat(str(imp).replace("Z", ""))
            if getattr(t, "tzinfo", None) is not None:
                t = t.replace(tzinfo=None)
            now_naive = now.replace(tzinfo=None) if getattr(now, "tzinfo", None) else now
            elapsed = max(0, (now_naive - t).days)
        except Exception:
            pass
    rows = []
    for m in mats:
        if not isinstance(m, dict):
            continue
        name = (m.get("name") or "").strip()
        if not name or name.lower() == "none":
            continue
        custom = m.get("lead_time")
        defined = 0
        if custom is not None and str(custom).strip() != "":
            try:
                defined = max(0, int(custom))
            except (TypeError, ValueError):
                defined = 0
        else:
            for known, lead_val in config.items():
                if known.lower() in name.lower() or name.lower() in known.lower():
                    defined = max(defined, int(lead_val))
        remaining = max(0, defined - elapsed)
        arrival = today.isoformat() if remaining <= 0 else (today + timedelta(days=remaining)).isoformat()
        rows.append({
            "name": name,
            "lead_days": defined,
            "elapsed_days": elapsed,
            "remaining_days": remaining,
            "arrival_date": arrival,
            "ready": remaining <= 0,
        })
    return rows


def jobs_for_material_timeline():
    """Queue jobs plus floor orders, preferring full queue records (materials, imported_at)."""
    by_oid = {}
    for job in job_queue:
        oid = job.get("order_id")
        if oid is not None and str(oid).strip() != "":
            by_oid[str(oid)] = job
    for line_name in ("door", "frame", "arch"):
        state = production_state.get(line_name, {})
        oid = state.get("order_id")
        if oid is None or str(oid).strip() == "":
            continue
        key = str(oid)
        if key not in by_oid:
            by_oid[key] = state
    return list(by_oid.values())


def get_line_flow():
    return factory_config.get("line_flow", ["door", "frame", "arch"])


def all_production_lines():
    """Active lane keys in factory flow order."""
    flow = get_line_flow()
    ordered = [ln for ln in flow if ln in production_state]
    return ordered if ordered else ["door", "frame", "arch"]


def lines_from_request_body():
    """Lanes to target from JSON body ``lines``; default = all factory lanes."""
    data = request.get_json(silent=True) or {}
    raw = data.get("lines")
    if not raw:
        return all_production_lines()
    if isinstance(raw, str):
        raw = [raw]
    valid = set(all_production_lines())
    selected = [str(ln).lower() for ln in raw if str(ln).lower() in valid]
    return selected if selected else all_production_lines()


def refresh_all_active_lane_timings():
    """Rebuild per-lane timing on state + job lane_progress (fast, no planner)."""
    for line in all_production_lines():
        reconcile_lane_parallel_jobs(line, try_promote=False)
        state = production_state.get(line)
        if not state:
            continue
        if get_lane_queue(line):
            refresh_lane_queue_estimates(line)
        if not state.get("order_id"):
            continue
        timing = build_line_timing_summary(line, state)
        state["line_timing"] = timing
        stopped = str(state.get("status") or "").upper() in ("STOPPED", "FINISHED")
        update_job_lane_progress(
            state["order_id"], line, timing, stopped=stopped, emit=False, recompute_timeline=False
        )
    save_production_state()
    save_job_queue()


def build_line_state_for_client(line):
    """Consistent payload for socket/API — reconciled queue + timing."""
    line = str(line).lower()
    reconcile_lane_parallel_jobs(line, try_promote=True)
    _maybe_auto_advance_parallel_jobs(line, sync_client=False)
    if get_lane_queue(line):
        refresh_lane_queue_estimates(line)
    state = production_state.get(line, {})
    st_out = {**state, "all_machines": get_all_machines(line)}
    if state.get("order_id"):
        st_out["line_timing"] = build_line_timing_summary(line, state)
    st_out["lane_queue"] = list(state.get("lane_queue") or [])
    _migrate_line_parallel_state(state)
    parallel_raw = list(state.get("parallel_jobs") or [])
    st_out["parallel_jobs"] = [
        _enrich_stage0_for_client(line, p) for p in parallel_raw if p
    ]
    saw_job = next(
        (p for p in st_out["parallel_jobs"] if int(p.get("current_machine_index") or 0) == 0),
        None,
    )
    st_out["stage0_job"] = saw_job
    st_out["stage0_slot_cap_mins"] = lane_queue_stage_cap_mins()
    return _normalize_client_state_timestamps(st_out)


def emit_full_client_sync():
    """Push line state, enriched jobs, and timeline to all dashboard clients."""
    for line in all_production_lines():
        st_out = build_line_state_for_client(line)
        state = production_state.get(line, {})
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": state.get("status"),
                "state": st_out,
                "timestamp": datetime.now().isoformat(),
            },
        )
    socketio.emit(
        "jobs_imported",
        {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
    )



def get_next_line(current_l):
    flow = get_line_flow()
    try:
        idx = flow.index(current_l)
        if idx + 1 < len(flow):
            return flow[idx+1]
    except: pass
    return None

def get_all_machines(line):
    return [m for m, _ in get_machines_list(line)]

def parallel_lanes_enabled():
    """When True, the same order_id may be deployed to multiple lines at once; END on one line does not auto-push to the next line."""
    return bool(factory_config.get("parallel_lanes", True))


def auto_start_deployed_jobs_enabled():
    return bool(factory_config.get("auto_start_deployed_jobs", True))


def job_active_lines(job):
    """Lines where this queue job is currently staged or running.

    Uses ``active_lines`` from the job document (set on deploy) and any line whose
    ``production_state`` currently holds this ``order_id``. We intentionally do **not**
    treat ``job['line']`` as occupancy: that field is the planner / default route, so
    using it here made every QUEUED job look \"already on\" its target line and blocked
    deploy with a full queue.
    """
    from_meta = []
    a = job.get("active_lines")
    if isinstance(a, list) and len(a) > 0:
        from_meta = [str(x) for x in a]
    oid = job.get("order_id")
    from_state = []
    if oid:
        for ln, st in production_state.items():
            if str(st.get("order_id") or "") == str(oid):
                from_state.append(str(ln))
            for p in get_parallel_jobs(ln):
                if str(p.get("order_id") or "") == str(oid):
                    from_state.append(str(ln))
    seen = set()
    out = []
    for x in from_meta + from_state:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return out

def is_job_on_line(job, line_name):
    """True if this job is active, queued, staged, or already finished on line_name."""
    ln = str(line_name).lower()
    oid = str(job.get("order_id") or "")
    if oid and lane_completed_for_order(ln, oid):
        return True
    if oid and job_queued_on_lane(ln, oid):
        return True
    if is_job_active_on_line(job, ln):
        return True
    if str(ln) in [str(x).lower() for x in job_active_lines(job)]:
        return True
    if oid and str(oid) in get_parallel_job_ids(ln):
        return True
    return False

def other_lines_holding_order(order_id, exclude_line):
    """Other production lines still carrying this order (before clearing exclude_line)."""
    if not order_id:
        return []
    out = []
    for ln, st in production_state.items():
        if ln == exclude_line:
            continue
        if str(st.get("order_id") or "") == str(order_id):
            out.append(ln)
    return out

def strongest_job_status_from_lines(line_names):
    rank = {"RUNNING": 4, "PAUSED": 3, "READY": 2, "FINISHED": 1, "STOPPED": 0}
    best = "READY"
    best_r = 0
    for ln in line_names:
        s = production_state.get(ln, {}).get("status") or "STOPPED"
        r = rank.get(s, 0)
        if r > best_r:
            best_r = r
            best = s
    return best

WEEKDAY_LABELS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def get_work_hours():
    try:
        return float(factory_config.get("hours_per_day", 9))
    except (TypeError, ValueError):
        return 9.0


def get_working_weekdays():
    """
    Working weekdays with Sunday = 0 … Saturday = 6 (factory calendar).
    Default: Sun–Thu (0–4).
    """
    raw = factory_config.get("working_weekdays")
    if isinstance(raw, list) and len(raw) > 0:
        out = sorted({int(d) % 7 for d in raw if str(d).strip() != ""})
        return [d for d in out if 0 <= d <= 6]
    dpw = int(factory_config.get("days_per_week", 5) or 5)
    if dpw >= 7:
        return list(range(7))
    if dpw == 5:
        return [1, 2, 3, 4, 5]
    return [0, 1, 2, 3, 4]


def get_non_working_dates():
    raw = factory_config.get("non_working_dates") or []
    if not isinstance(raw, list):
        return set()
    return {str(d)[:10] for d in raw if d}


def get_work_days():
    return len(get_working_weekdays()) or 5


def _python_weekday_to_user(py_weekday):
    """Python Mon=0 … Sun=6 → factory Sun=0 … Sat=6."""
    return (int(py_weekday) + 1) % 7


def _user_weekday_label(user_day):
    return WEEKDAY_LABELS[int(user_day) % 7]


def working_schedule_summary():
    days = get_working_weekdays()
    labels = [_user_weekday_label(d) for d in days]
    holidays = len(get_non_working_dates())
    return {
        "hours_per_day": get_work_hours(),
        "working_weekdays": days,
        "working_weekday_labels": labels,
        "working_days_per_week": len(days),
        "non_working_dates": sorted(get_non_working_dates()),
        "holiday_count": holidays,
        "timeline_day_unit": timeline_day_unit_label(),
    }


def is_working_calendar_date(dt):
    if isinstance(dt, datetime):
        d = dt.date()
    else:
        d = dt
    u = _python_weekday_to_user(d.weekday())
    if u not in get_working_weekdays():
        return False
    if d.isoformat() in get_non_working_dates():
        return False
    return True


def count_calendar_days_for_work_days(work_days, start_date=None):
    """
    Calendar days from start_date until ``work_days`` working days have elapsed
    (skips off-weekdays and configured holidays).
    """
    wd = float(work_days)
    if wd <= 0:
        return 0
    if start_date is None:
        start_date = datetime.now().date()
    elif isinstance(start_date, datetime):
        start_date = start_date.date()

    remaining = math.ceil(wd)
    cursor = start_date
    cal = 0
    while remaining > 0:
        if is_working_calendar_date(cursor):
            remaining -= 1
        if remaining > 0:
            cursor += timedelta(days=1)
            cal += 1
    return cal


def add_work_days_to_date(work_days, start_date=None):
    """Return (finish_date_iso, calendar_days_span) walking the factory calendar."""
    wd = float(work_days)
    if start_date is None:
        start_date = datetime.now().date()
    elif isinstance(start_date, datetime):
        start_date = start_date.date()
    if wd <= 0:
        return start_date.isoformat(), 0

    remaining = math.ceil(wd)
    cursor = start_date
    cal = 0
    while remaining > 0:
        if is_working_calendar_date(cursor):
            remaining -= 1
        if remaining > 0:
            cursor += timedelta(days=1)
            cal += 1
    return cursor.isoformat(), cal


def resolve_timeline_finish_and_new_order(
    production_clear_work,
    production_clear_calendar,
    material_ready_calendar,
    has_material_lead,
    processing_work_days,
    committed_order_count,
    shop_fully_idle,
):
    """Current finish = pipeline/material + reference run. New-order cols only if 2+ orders."""
    bound_work = float(production_clear_work)
    bound_cal = int(production_clear_calendar)
    if has_material_lead:
        mat = max(0, int(material_ready_calendar))
        bound_cal = max(bound_cal, mat)
        bound_work = max(bound_work, float(mat))

    proc = float(processing_work_days)
    current_finish_work = bound_work + proc
    current_finish_calendar = count_calendar_days_for_work_days(current_finish_work)

    if committed_order_count <= 1 or shop_fully_idle:
        new_order_start_work = 0.0
        new_order_finish_work = 0.0
    else:
        new_order_start_work = bound_work
        new_order_finish_work = bound_work + proc

    return (
        current_finish_work,
        current_finish_calendar,
        new_order_start_work,
        new_order_finish_work,
    )


def zero_new_order_timeline_fields(committed_order_count):
    """New-order columns are hidden when there is at most one committed order."""
    return int(committed_order_count or 0) <= 1


def attach_schedule_metadata(timeline_dict):
    """Add finish dates and working-week labels to a planner/predictions payload."""
    if not isinstance(timeline_dict, dict):
        return timeline_dict
    current_wd = float(
        timeline_dict.get("current_finish_work_days")
        or timeline_dict.get("current_finish_days")
        or 0
    )
    start_wd = float(timeline_dict.get("new_order_start_work_days") or 0)
    finish_wd = float(timeline_dict.get("expected_finish_work_days") or 0)
    current_cal = count_calendar_days_for_work_days(current_wd)
    start_cal = count_calendar_days_for_work_days(start_wd)
    finish_cal = count_calendar_days_for_work_days(finish_wd)
    binding_cal = int(
        timeline_dict.get("current_finish_calendar_days")
        or current_cal
        or 0
    )
    binding_wd = float(
        timeline_dict.get("current_finish_work_days")
        or current_wd
        or 0
    )
    current_iso, _ = add_work_days_to_date(binding_wd)
    timeline_dict["current_finish_calendar_days"] = binding_cal
    timeline_dict["current_finish_business_days"] = binding_cal
    timeline_dict["current_finish_date"] = current_iso
    timeline_dict["new_order_start_calendar_days"] = start_cal if start_wd > 0 else 0
    timeline_dict["new_order_start_date"] = (
        add_work_days_to_date(start_wd)[0] if start_wd > 0 else None
    )
    timeline_dict["expected_finish_calendar_days"] = finish_cal if finish_wd > 0 else 0
    timeline_dict["expected_finish_date"] = (
        add_work_days_to_date(finish_wd)[0] if finish_wd > 0 else None
    )
    timeline_dict["working_schedule"] = working_schedule_summary()
    return timeline_dict

def get_max_lead_time():
    """Get the maximum lead time from the material list"""
    leads = get_material_leads()
    return max(leads.values()) if leads else 0

# Button Mapping (12 Buttons on 1 ESP32)
BUTTON_MAP = {
    # Door Line
    1: {"line": "door", "action": "START"},
    2: {"line": "door", "action": "PAUSE"},
    3: {"line": "door", "action": "RESUME"},
    4: {"line": "door", "action": "END"},
    # Frame Line
    5: {"line": "frame", "action": "START"},
    6: {"line": "frame", "action": "PAUSE"},
    7: {"line": "frame", "action": "RESUME"},
    8: {"line": "frame", "action": "END"},
    # Architrave Line
    9: {"line": "arch", "action": "START"},
    10: {"line": "arch", "action": "PAUSE"},
    11: {"line": "arch", "action": "RESUME"},
    12: {"line": "arch", "action": "END"},
}

def get_local_ip():
    """Get local IP address (avoids gethostbyname when hostname does not resolve)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def format_esp32_last_seen_text():
    """Human-readable ESP32 last contact for status endpoints."""
    if not esp32_last_seen:
        return "never"
    time_diff = (datetime.now() - esp32_last_seen).total_seconds()
    if time_diff < 60:
        return f"{int(time_diff)}s ago"
    if time_diff < 3600:
        return f"{int(time_diff / 60)}m ago"
    return f"{int(time_diff / 3600)}h ago"

def _arduino_ino_candidates():
    """Paths to batch.ino (repo may keep firmware under production_dashboard/)."""
    root = Path(__file__).parent
    return [
        root / "batch.ino",
        root / "batch" / "batch.ino",
        root.parent / "production_dashboard" / "batch" / "batch.ino",
    ]


def _patch_arduino_source(content, server_ip, server_port, use_https):
    """Apply .env / server settings to batch.ino source text."""
    char_ptr = r"const char\s*\*"

    content = re.sub(
        rf'{char_ptr}\s*serverIP = "[^"]*";',
        f'const char *serverIP = "{server_ip}";',
        content,
    )
    if WIFI_SSID and WIFI_SSID not in ("YOUR_WIFI", ""):
        content = re.sub(
            rf'{char_ptr}\s*ssid = "[^"]*";',
            f'const char *ssid = "{WIFI_SSID}";',
            content,
        )
        content = re.sub(
            rf'{char_ptr}\s*password = "[^"]*";',
            f'const char *password = "{WIFI_PASSWORD}";',
            content,
        )
    content = re.sub(
        r'String machineName = "[^"]*";',
        f'String machineName = "{MACHINE_NAME}";',
        content,
    )
    if "String lineName =" in content:
        content = re.sub(
            r'String lineName = "[^"]*";',
            f'String lineName = "{LINE_NAME}";',
            content,
        )
    else:
        content = content.replace(
            f'String machineName = "{MACHINE_NAME}";',
            f'String machineName = "{MACHINE_NAME}";\nString lineName = "{LINE_NAME}";',
        )
    content = re.sub(
        r"const int serverPort = \d+;",
        f"const int serverPort = {server_port};",
        content,
    )
    content = re.sub(
        r"bool useHTTPS = (true|false);",
        f"bool useHTTPS = {use_https};",
        content,
    )
    return content


def update_arduino_code():
    """Write server IP, WiFi, and machine id into batch.ino (for re-flash or IDE open)."""
    candidates = [p for p in _arduino_ino_candidates() if p.exists()]
    if not candidates:
        tried = ", ".join(str(p) for p in _arduino_ino_candidates())
        print(f"⚠️  Arduino file not found. Tried: {tried}")
        return False

    if PUBLIC_URL:
        from urllib.parse import urlparse
        parsed = urlparse(PUBLIC_URL if "://" in PUBLIC_URL else f"https://{PUBLIC_URL}")
        server_ip = parsed.hostname or ""
        use_https = "true" if parsed.scheme == "https" else "false"
        server_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    else:
        server_ip = get_local_ip()
        server_port = SERVER_PORT
        use_https = "false"

    if not server_ip:
        print("⚠️  Cannot update Arduino: set PUBLIC_URL (e.g. https://your-app.up.railway.app)")
        return False

    updated_any = False
    for arduino_file in candidates:
        try:
            with open(arduino_file, "r", encoding="utf-8") as f:
                content = f.read()
            patched = _patch_arduino_source(content, server_ip, server_port, use_https)
            if patched != content:
                with open(arduino_file, "w", encoding="utf-8") as f:
                    f.write(patched)
            print(f"✓ Updated Arduino code ({arduino_file.name}):")
            print(f"  - Server Host: {server_ip}")
            print(f"  - WiFi SSID: {WIFI_SSID}")
            print(f"  - Machine: {MACHINE_NAME}")
            print(f"  - Port: {server_port}")
            print(f"  - HTTPS: {use_https}")
            updated_any = True
        except Exception as e:
            print(f"⚠️  Could not update {arduino_file}: {e}")
    return updated_any


def _esp32_stage_key(state):
    """Stable key the ESP32 uses to detect dashboard stage changes (all machines)."""
    oid = str(state.get("order_id") or "")
    idx = int(state.get("current_machine_index") or 0)
    st = state.get("start_time")
    if not st:
        snap = state.get("paused_stage_snapshot") or {}
        st = snap.get("started_at") or snap.get("paused_at") or ""
    status = str(state.get("status") or "STOPPED").upper()
    machine = str(state.get("current_machine") or "")
    return f"{oid}|{idx}|{machine}|{status}|{st or 'none'}"


def _stage_expected_seconds(line, state):
    """Expected active seconds for the current dashboard stage (ESP32 target timer)."""
    line = str(line).lower()
    idx = int(state.get("current_machine_index") or 0)
    qty = max(1, int(state.get("quantity") or 1))
    eff = get_line_efficiency(line) or 1.0
    machines = get_machines_list(line)
    mins = _current_stage_required_mins(line, state) or 0.0
    if mins <= 0 and machines and 0 <= idx < len(machines):
        mins = round(float(machines[idx][1]) * qty / eff, 2)
    return max(0, int(round(float(mins) * 60)))


def build_machine_config_payload(machine=None):
    """JSON the ESP32 reads from GET /api/machine-config (per-lane stage targets)."""
    payload = {"machine": machine or MACHINE_NAME}
    for line in all_production_lines():
        state = production_state.get(line) or {}
        qty = max(1, int(state.get("quantity") or 1))
        idx = int(state.get("current_machine_index") or 0)
        cur = state.get("current_machine")
        machines_list = get_machines_list(line)
        if not cur and machines_list and 0 <= idx < len(machines_list):
            cur = machines_list[idx][0]
        payload[f"{line}_expected_s"] = _stage_expected_seconds(line, state)
        payload[f"{line}_qty"] = qty
        payload[f"{line}_stage_index"] = idx
        payload[f"{line}_stage_key"] = _esp32_stage_key(state)
        payload[f"{line}_order_id"] = str(state.get("order_id") or "")
        payload[f"{line}_status"] = str(state.get("status") or "STOPPED").upper()
        if cur:
            payload[f"{line}_machine"] = cur
    return payload


def esp32_api_payload(extra=None):
    """Merge lane sync config into any HTTP response the ESP32 consumes."""
    payload = build_machine_config_payload()
    if extra:
        payload.update(extra)
    return payload

# Update Arduino code on server start (non-critical)
try:
    print("🔧 Updating Arduino configuration...")
    update_arduino_code()
except Exception as e:
    print(f"⚠️  Skipping Arduino auto-update: {e}")

app = Flask(__name__)
app.config['SECRET_KEY'] = SECRET_KEY
sock = Sock(app)
# CORS allowlist driven by CORS_ORIGINS env var; defaults to '*' for dev.
CORS(app, resources={r"/*": {"origins": _cors_origins_list}})
socketio = SocketIO(app, cors_allowed_origins=_cors_origins_list, async_mode='eventlet')

def _idle_line_state():
    return {
        "status": "STOPPED",
        "current_machine": None,
        "current_machine_index": 0,
        "batch_id": 0,
        "quantity": 0,
        "quantity_done": 0,
        "start_time": None,
        "run_started_at": None,
        "stage_history": [],
        "material": None,
        "order_id": None,
        "lead_time": None,
        "materials": [],
        "line_timing": None,
        "lane_queue": [],
        "parallel_jobs": [],
        "stage0_job": None,
    }


def reset_all_production_lines():
    """Clear in-memory line state and persist empty lines to storage."""
    global production_state
    for line in ("door", "frame", "arch"):
        production_state[line] = _idle_line_state()
    save_production_state()


LANE_DEPLOY_LOGIC_VERSION = "queue-stage-v7-multi-parallel"


def _lane_queue_order_id(item):
    if isinstance(item, dict):
        return str(item.get("order_id") or "").strip()
    return str(item or "").strip()


def get_lane_queue(line):
    """Order IDs waiting on this lane (supports legacy string or staged dict entries)."""
    raw = production_state.get(line, {}).get("lane_queue") or []
    return [_lane_queue_order_id(x) for x in raw if _lane_queue_order_id(x)]


def get_lane_queue_entries(line):
    """Queued jobs with stage-1 metadata for UI."""
    raw = list(production_state.get(line, {}).get("lane_queue") or [])
    out = []
    machines = get_machines_list(line)
    default_machine = machines[0][0] if machines else None
    for item in raw:
        oid = _lane_queue_order_id(item)
        if not oid:
            continue
        if isinstance(item, dict):
            out.append({
                "order_id": oid,
                "first_machine": item.get("first_machine") or default_machine,
                "stage_index": int(item.get("stage_index") or 0),
                "status": item.get("status") or "STAGED",
            })
        else:
            out.append({
                "order_id": oid,
                "first_machine": default_machine,
                "stage_index": 0,
                "status": "STAGED",
            })
    return out


def lane_queue_stage_cap_mins():
    try:
        return max(1.0, float(factory_config.get("lane_queue_stage_cap_mins", 8) or 8))
    except (TypeError, ValueError):
        return 8.0


def _first_stage_mins_for_line(line, order_id=None):
    machines = get_machines_list(line)
    if not machines:
        return lane_queue_stage_cap_mins()
    qty = 1
    if order_id:
        job = next((j for j in job_queue if str(j.get("order_id")) == str(order_id)), None)
        if job:
            qty = max(1, int(job.get("quantity") or 1))
    eff = get_line_efficiency(line) or 1.0
    raw = round(float(machines[0][1]) * qty / eff, 2)
    return min(lane_queue_stage_cap_mins(), raw)


def _stage0_parallel_stage_mins(line, s0=None, stage_idx=None):
    """Stage duration for a parallel job; Scale Saw uses the capped slot time."""
    machines = get_machines_list(line)
    if not machines:
        return lane_queue_stage_cap_mins()
    idx = int(stage_idx if stage_idx is not None else (s0 or {}).get("current_machine_index") or 0)
    if idx < 0 or idx >= len(machines):
        idx = 0
    qty = max(1, int((s0 or {}).get("quantity") or 1))
    eff = get_line_efficiency(line) or 1.0
    raw = round(float(machines[idx][1]) * qty / eff, 2)
    if idx == 0:
        return min(lane_queue_stage_cap_mins(), raw)
    return raw


def _stage0_slot_required_mins(line, s0=None):
    return _stage0_parallel_stage_mins(line, s0, 0)


def _enrich_stage0_for_client(line, s0):
    if not s0:
        return None
    out = dict(s0)
    machines = get_machines_list(line)
    idx = int(out.get("current_machine_index") or 0)
    if machines:
        idx = max(0, min(idx, len(machines) - 1))
        out["current_machine_index"] = idx
        out["current_machine"] = machines[idx][0]
        out["mins_per_unit"] = float(machines[idx][1])
    out["expected_stage_mins"] = _stage0_parallel_stage_mins(line, out, idx)
    start = out.get("start_time")
    expected = float(out.get("expected_stage_mins") or 0)
    elapsed = _elapsed_mins_since(start) if start else 0.0
    out["stage_elapsed_mins"] = round(elapsed, 2)
    out["stage_remaining_mins"] = round(max(0.0, expected - elapsed), 2) if expected > 0 else 0.0
    out["stage_overdue_mins"] = round(max(0.0, elapsed - expected), 2) if expected > 0 else 0.0
    out["stage_time_complete"] = expected > 0 and elapsed >= expected
    out["can_advance_now"] = can_parallel_advance(line, out)
    next_idx = idx + 1
    if out["stage_time_complete"] and out["can_advance_now"]:
        if has_other_parallel_at_stage(line, next_idx, out.get("order_id")):
            out["can_advance_now"] = False
            out["stage_blocked_reason"] = "stage_busy"
    out["waiting_for_lead"] = bool(out["stage_time_complete"] and not out["can_advance_now"])
    if out["waiting_for_lead"] and not out.get("stage_blocked_reason"):
        out["stage_blocked_reason"] = "lead_job"
    if start and expected > 0:
        t0 = _parse_iso_ts(start)
        if t0:
            out["stage_finish_at"] = (
                t0.replace(tzinfo=None) + timedelta(minutes=expected)
            ).isoformat()
    return out


def estimate_lane_queue_wait_mins(line, queue_index=0):
    """
    Minutes until a queued job can start step 1 on this lane.
    Auto-start returns 0 only when stage 0 is free and the lead has moved past Scale Saw.
    """
    line = str(line).lower()
    cap = lane_queue_stage_cap_mins()
    state = production_state.get(line, {})
    if int(queue_index) == 0 and first_stage_slot_available(line, require_queue=False):
        return 0.0
    timing = state.get("line_timing") or {}
    cur_idx = int(state.get("current_machine_index") or 0)
    st = str(state.get("status") or "").upper()
    head_wait = cap
    if stage_slot_occupied(line, 0):
        p0 = get_parallel_job_at_stage(line, 0)
        if p0 and p0.get("start_time"):
            req = _stage0_parallel_stage_mins(line, p0, 0)
            el = _elapsed_mins_since(p0.get("start_time"))
            head_wait = max(0.0, min(cap, req - el))
        elif st in ("RUNNING", "PAUSED") and cur_idx == 0:
            phases = timing.get("phases") or []
            active = next((p for p in phases if int(p.get("index", -1)) == cur_idx), None)
            if active:
                exp = float(active.get("expected_mins") or 0)
                el = float(active.get("elapsed_mins") or 0)
                head_wait = max(0.0, min(cap, exp - el))
            else:
                req = _current_stage_required_mins(line, state)
                if req:
                    el = float(timing.get("current_stage_elapsed_mins") or 0)
                    head_wait = max(0.0, min(cap, float(req) - el))
    elif st in ("RUNNING", "PAUSED") and cur_idx >= 1:
        head_wait = 0.0
    elif st == "READY":
        head_wait = 0.0
    ahead = 0.0
    entries = get_lane_queue_entries(line)
    for i in range(max(0, int(queue_index))):
        oid = entries[i].get("order_id") if i < len(entries) else None
        ahead += _first_stage_mins_for_line(line, oid)
    return round(head_wait + ahead, 1)


def refresh_lane_queue_estimates(line):
    line = str(line).lower()
    raw = list(production_state.get(line, {}).get("lane_queue") or [])
    updated = []
    for i, item in enumerate(raw):
        oid = _lane_queue_order_id(item)
        if not oid:
            continue
        entry = build_lane_queue_entry(line, oid, queue_index=i)
        updated.append(entry)
    production_state[line]["lane_queue"] = updated


def preferred_idle_lanes_for_job(job, exclude_line=None):
    """Idle lanes where this job can start now (parallel routing)."""
    if not job or not parallel_lanes_enabled():
        return []
    ex = str(exclude_line).lower() if exclude_line else None
    out = []
    for ln in all_production_lines():
        if ex and ln == ex:
            continue
        if line_is_busy_for_deploy(ln):
            continue
        if is_job_on_line(job, ln):
            continue
        if not can_deploy_job_to_line(job, ln):
            continue
        out.append(ln)
    return out


def _sync_stage0_job_mirror(state):
    """Keep legacy stage0_job in sync with parallel_jobs (Scale Saw occupant)."""
    pj = list(state.get("parallel_jobs") or [])
    saw = next(
        (p for p in pj if int(p.get("current_machine_index") or 0) == 0),
        None,
    )
    state["stage0_job"] = saw


def _migrate_line_parallel_state(state):
    """Merge legacy stage0_job into parallel_jobs list."""
    if not state:
        return
    pj = list(state.get("parallel_jobs") or [])
    s0 = state.get("stage0_job")
    if s0 and str(s0.get("order_id") or ""):
        oids = {str(p.get("order_id") or "") for p in pj}
        if str(s0.get("order_id")) not in oids:
            pj.append(dict(s0))
    state["parallel_jobs"] = pj
    _sync_stage0_job_mirror(state)


def get_parallel_jobs(line):
    line = str(line).lower()
    state = production_state.get(line, {})
    _migrate_line_parallel_state(state)
    return list(state.get("parallel_jobs") or [])


def get_parallel_job_ids(line):
    return {
        str(p.get("order_id") or "")
        for p in get_parallel_jobs(line)
        if p.get("order_id")
    }


def get_parallel_job(line, order_id):
    oid = str(order_id or "")
    for p in get_parallel_jobs(line):
        if str(p.get("order_id") or "") == oid:
            return p
    return None


def get_parallel_job_at_stage(line, stage_index):
    idx = int(stage_index)
    for p in get_parallel_jobs(line):
        if int(p.get("current_machine_index") or 0) == idx:
            return p
    return None


def has_parallel_at_stage(line, stage_index):
    idx = int(stage_index)
    return any(
        int(p.get("current_machine_index") or 0) == idx
        and str(p.get("status") or "").upper() == "RUNNING"
        for p in get_parallel_jobs(line)
    )


def has_other_parallel_at_stage(line, stage_index, exclude_order_id=None):
    idx = int(stage_index)
    ex = str(exclude_order_id or "")
    return any(
        int(p.get("current_machine_index") or 0) == idx
        and str(p.get("order_id") or "") != ex
        and str(p.get("status") or "").upper() == "RUNNING"
        for p in get_parallel_jobs(line)
    )


def set_parallel_jobs(line, jobs):
    line = str(line).lower()
    state = production_state.get(line, {})
    state["parallel_jobs"] = list(jobs or [])
    _sync_stage0_job_mirror(state)


def add_parallel_job(line, job_dict):
    line = str(line).lower()
    state = production_state.get(line, {})
    _migrate_line_parallel_state(state)
    oid = str(job_dict.get("order_id") or "")
    pj = [p for p in state.get("parallel_jobs") or [] if str(p.get("order_id") or "") != oid]
    pj.append(dict(job_dict))
    state["parallel_jobs"] = pj
    _sync_stage0_job_mirror(state)


def remove_parallel_job(line, order_id):
    line = str(line).lower()
    state = production_state.get(line, {})
    oid = str(order_id or "")
    pj = [p for p in get_parallel_jobs(line) if str(p.get("order_id") or "") != oid]
    set_parallel_jobs(line, pj)


def get_stage0_job(line):
    return get_parallel_job_at_stage(str(line).lower(), 0)


def stage_slot_occupied(line, stage_index):
    """True when the lead job or a parallel runner occupies this stage index."""
    idx = int(stage_index)
    line = str(line).lower()
    state = production_state.get(line, {})
    st = str(state.get("status") or "").upper()
    if state.get("order_id") and st in ("RUNNING", "PAUSED", "READY"):
        if int(state.get("current_machine_index") or 0) == idx:
            return True
    return has_parallel_at_stage(line, idx)


def first_stage_slot_available(line, require_queue=True):
    """
    True when a queued job can auto-start at stage 0 (Scale Saw).
    The lead job must have cleared stage 0 and no parallel job may occupy it.
    """
    line = str(line).lower()
    state = production_state.get(line, {})
    if stage_slot_occupied(line, 0):
        return False
    if require_queue and not get_lane_queue(line):
        return False
    st = str(state.get("status") or "STOPPED").upper()
    oid = state.get("order_id")
    if not oid or st == "STOPPED":
        return False
    primary_idx = int(state.get("current_machine_index") or 0)
    if primary_idx <= 0:
        return False
    return st in ("RUNNING", "PAUSED")


def _build_stage0_job_at_stage(line, job, stage_index=0):
    machines = get_machines_list(line)
    now = iso_utc_now()
    idx = max(0, min(int(stage_index), len(machines) - 1)) if machines else 0
    s0 = {
        "order_id": str(job.get("order_id")),
        "status": "RUNNING",
        "current_machine": machines[idx][0] if machines else None,
        "current_machine_index": idx,
        "quantity": int(job.get("quantity") or 1),
        "quantity_done": int(job.get("quantity_done") or 0),
        "materials": job.get("materials") or [],
        "material": job.get("material"),
        "start_time": now,
        "run_started_at": now,
        "stage_history": [],
        "decision": job.get("decision"),
    }
    s0["expected_stage_mins"] = _stage0_parallel_stage_mins(line, s0, idx)
    if machines:
        s0["mins_per_unit"] = float(machines[idx][1])
    return s0


def _build_stage0_job_from_queue_job(line, job):
    return _build_stage0_job_at_stage(line, job, 0)


def try_start_stage0_from_lane_queue(line, sync_client=True):
    """Start the head of lane_queue at stage 0 while the lead job is on stage 2+."""
    line = str(line).lower()
    if not first_stage_slot_available(line):
        return False, "Stage-0 slot not available"
    raw_q = list(production_state.get(line, {}).get("lane_queue") or [])
    if not raw_q:
        return False, "Lane queue empty"
    first = raw_q.pop(0)
    production_state[line]["lane_queue"] = raw_q
    oid = _lane_queue_order_id(first)
    job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)
    if not job:
        save_production_state()
        return False, f"Job {oid} not found"
    add_parallel_job(line, _build_stage0_job_from_queue_job(line, job))
    _unmark_job_queued_on_lane(job, line)
    active = list(dict.fromkeys(job_active_lines(job) + [line]))
    job["active_lines"] = active
    job["status"] = "RUNNING"
    try:
        jobs_col.update_one(
            {"order_id": str(oid)},
            {"$set": {"active_lines": active, "status": "RUNNING"}},
        )
    except Exception as e:
        print(f"⚠️ stage0 start persist: {e}")
    refresh_lane_queue_estimates(line)
    save_production_state()
    save_job_queue()
    if sync_client:
        st = production_state[line]
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": st.get("status"),
                "state": build_line_state_for_client(line),
                "timestamp": datetime.now().isoformat(),
            },
        )
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )
    print(f"🚀 Stage-0 auto-start {oid} on {line} (parallel at Scale Saw)", flush=True)
    return True, f"Started {oid} at Scale Saw on {line} (parallel auto-start)"


def try_start_all_stage0_slots(sync_client=False):
    """Promote queued jobs to stage-0 runners wherever the first machine is free."""
    results = []
    for line in all_production_lines():
        reconcile_lane_parallel_jobs(line, try_promote=False)
        if not first_stage_slot_available(line):
            continue
        ok, msg = try_start_stage0_from_lane_queue(line, sync_client=sync_client)
        if ok:
            results.append((line, msg))
    return results


def reconcile_lane_parallel_jobs(line, try_promote=True):
    """
    Keep lane_queue / stage0_job / job queued_lanes in sync.
    Drops queue rows that already run as lead or parallel stage-0; optionally promotes head.
    """
    global job_queue
    line = str(line).lower()
    state = production_state.get(line)
    if not state:
        return False
    changed = False
    primary_oid = str(state.get("order_id") or "")
    running_here = {x for x in (primary_oid,) if x} | get_parallel_job_ids(line)

    raw_q = list(state.get("lane_queue") or [])
    filtered = []
    for item in raw_q:
        oid = _lane_queue_order_id(item)
        if oid and oid in running_here:
            job = next((j for j in job_queue if str(j.get("order_id")) == oid), None)
            if job:
                _unmark_job_queued_on_lane(job, line)
            changed = True
            continue
        filtered.append(item)
    if filtered != raw_q:
        state["lane_queue"] = filtered
        changed = True

    # Only one job at Scale Saw — requeue parallel runners that wrongly share stage 0 with the lead
    lead_idx = int(state.get("current_machine_index") or 0)
    lead_st = str(state.get("status") or "").upper()
    if primary_oid and lead_idx == 0 and lead_st in ("RUNNING", "PAUSED", "READY"):
        machines = get_machines_list(line)
        raw_q = list(state.get("lane_queue") or [])
        q_oids = {_lane_queue_order_id(x) for x in raw_q}
        for p in list(get_parallel_jobs(line)):
            if int(p.get("current_machine_index") or 0) != 0:
                continue
            p_oid = str(p.get("order_id") or "")
            if not p_oid:
                continue
            if p_oid == primary_oid:
                remove_parallel_job(line, p_oid)
                changed = True
                continue
            if p_oid not in q_oids:
                raw_q.insert(
                    0,
                    {
                        "order_id": p_oid,
                        "first_machine": machines[0][0] if machines else "Scale Saw",
                        "stage_index": 0,
                        "status": "QUEUED",
                        "est_wait_mins": 0,
                    },
                )
                q_oids.add(p_oid)
            remove_parallel_job(line, p_oid)
            job = next((j for j in job_queue if str(j.get("order_id")) == p_oid), None)
            if job:
                _mark_job_queued_on_lane(job, line)
            changed = True
        if changed:
            state["lane_queue"] = raw_q

    for p_oid in get_parallel_job_ids(line):
        job = next((j for j in job_queue if str(j.get("order_id")) == p_oid), None)
        if job:
            ql = [x for x in (job.get("queued_lanes") or []) if str(x).lower() != line]
            if ql != (job.get("queued_lanes") or []):
                job["queued_lanes"] = ql
                changed = True

    if try_promote:
        if _maybe_auto_advance_parallel_jobs(line, sync_client=False):
            changed = True
        if auto_start_deployed_jobs_enabled():
            ok, _msg = try_start_queued_parallel_stage(line, sync_client=False)
            if ok:
                changed = True
            if get_lane_queue(line) and first_stage_slot_available(line):
                ok, _msg = try_start_stage0_from_lane_queue(line, sync_client=False)
                if ok:
                    changed = True

    if changed:
        refresh_lane_queue_estimates(line)
        save_production_state()
        save_job_queue()
    return changed


def can_parallel_advance(line, pjob):
    """Lead job must be past the parallel job's next machine before it can advance."""
    if not pjob or str(pjob.get("status") or "").upper() != "RUNNING":
        return False
    p_idx = int(pjob.get("current_machine_index") or 0)
    next_idx = p_idx + 1
    state = production_state.get(str(line).lower(), {})
    oid = state.get("order_id")
    st = str(state.get("status") or "STOPPED").upper()
    if not oid or st not in ("RUNNING", "PAUSED", "READY"):
        return True
    primary_idx = int(state.get("current_machine_index") or 0)
    return primary_idx > next_idx


def can_stage0_advance(line):
    """Backward-compatible: True if any parallel job can advance."""
    for p in get_parallel_jobs(line):
        if can_parallel_advance(line, p):
            return True
    return False


def release_parallel_scale_saw_slot(line, order_id=None, sync_client=True):
    """Scale Saw parallel slot finished — advance job to next stage and free the saw."""
    global job_queue
    line = str(line).lower()
    state = production_state.get(line, {})
    s0 = get_parallel_job_at_stage(line, 0)
    if order_id:
        s0 = get_parallel_job(line, order_id) if int((s0 or {}).get("current_machine_index") or -1) != 0 else s0
    if not s0 or int(s0.get("current_machine_index") or 0) != 0:
        return False
    oid = str(s0.get("order_id") or "")
    job = next((j for j in job_queue if str(j.get("order_id")) == oid), None)
    machines = get_machines_list(line)
    if len(machines) <= 1:
        complete_parallel_job_on_line(line, oid, sync_client=sync_client)
        return True

    if can_parallel_advance(line, s0):
        next_idx = 1
        s0["current_machine"] = machines[next_idx][0]
        s0["current_machine_index"] = next_idx
        s0["start_time"] = iso_utc_now()
        s0["expected_stage_mins"] = _stage0_parallel_stage_mins(line, s0, next_idx)
        s0["mins_per_unit"] = float(machines[next_idx][1])
        add_parallel_job(line, s0)
        msg = f"{oid} → {machines[next_idx][0]}"
    else:
        entry = {
            "order_id": oid,
            "first_machine": machines[1][0],
            "stage_index": 1,
            "status": "AWAITING_STAGE",
            "est_wait_mins": 0,
        }
        raw_q = list(state.get("lane_queue") or [])
        raw_q.insert(0, entry)
        state["lane_queue"] = raw_q
        remove_parallel_job(line, oid)
        if job:
            _mark_job_queued_on_lane(job, line)
        msg = f"{oid} queued for {machines[1][0]}"

    refresh_lane_queue_estimates(line)
    save_production_state()
    save_job_queue()
    try_start_stage0_from_lane_queue(line, sync_client=sync_client)
    try_start_queued_parallel_stage(line, sync_client=sync_client)
    if sync_client:
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": state.get("status"),
                "state": build_line_state_for_client(line),
                "timestamp": datetime.now().isoformat(),
            },
        )
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )
    print(f"✅ Scale Saw slot released on {line} — {msg}", flush=True)
    return True


def release_stage0_scale_saw_slot(line, sync_client=True):
    return release_parallel_scale_saw_slot(line, sync_client=sync_client)


def _auto_advance_parallel_job(line, order_id, sync_client=True):
    """Auto-advance one parallel job to its next pipeline stage."""
    line = str(line).lower()
    state = production_state.get(line, {})
    s0 = get_parallel_job(line, order_id)
    if not s0:
        return False
    s0_idx = int(s0.get("current_machine_index") or 0)
    machines = get_machines_list(line)
    oid = str(s0.get("order_id") or "")
    if s0_idx + 1 < len(machines):
        next_idx = s0_idx + 1
        if has_other_parallel_at_stage(line, next_idx, oid):
            print(
                f"⏸️ Parallel advance blocked on {line}: stage {next_idx} occupied "
                f"({oid} waiting)",
                flush=True,
            )
            return False
        s0["current_machine"] = machines[next_idx][0]
        s0["current_machine_index"] = next_idx
        s0["start_time"] = iso_utc_now()
        s0["expected_stage_mins"] = _stage0_parallel_stage_mins(line, s0, next_idx)
        s0["mins_per_unit"] = float(machines[next_idx][1])
        add_parallel_job(line, s0)
        if oid:
            update_job_lane_progress(
                oid,
                line,
                build_line_timing_summary(line, state),
                stopped=False,
                emit=False,
                recompute_timeline=False,
            )
        msg = f"{oid} → {machines[next_idx][0]}"
    else:
        complete_parallel_job_on_line(line, oid, sync_client=sync_client)
        return True
    refresh_lane_queue_estimates(line)
    save_production_state()
    if sync_client:
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": state.get("status"),
                "state": build_line_state_for_client(line),
                "timestamp": datetime.now().isoformat(),
            },
        )
    print(f"🤖 Parallel auto-advance on {line}: {msg}", flush=True)
    return True


def _auto_advance_stage0_parallel(line, sync_client=True):
    """Backward-compatible wrapper — advances the first parallel job that is overdue."""
    for p in get_parallel_jobs(line):
        oid = p.get("order_id")
        if oid and _auto_advance_parallel_job(line, oid, sync_client=sync_client):
            return True
    return False


def _maybe_auto_advance_parallel_jobs(line, sync_client=True):
    """Release overdue Scale Saw slots and auto-advance all parallel jobs when due."""
    line = str(line).lower()
    changed = False
    for _pass in range(8):
        pass_changed = False
        for pjob in list(get_parallel_jobs(line)):
            if str(pjob.get("status") or "").upper() != "RUNNING":
                continue
            start = pjob.get("start_time")
            if not start:
                continue
            oid = str(pjob.get("order_id") or "")
            s0_idx = int(pjob.get("current_machine_index") or 0)
            required_mins = _stage0_parallel_stage_mins(line, pjob, s0_idx)
            elapsed_mins = _elapsed_mins_since(start)
            if required_mins <= 0 or elapsed_mins < required_mins:
                continue
            if s0_idx == 0:
                if release_parallel_scale_saw_slot(line, oid, sync_client=False):
                    pass_changed = True
            elif can_parallel_advance(line, pjob):
                if _auto_advance_parallel_job(line, oid, sync_client=False):
                    pass_changed = True
                    print(
                        f"🤖 Auto-advanced parallel {oid} on {line} "
                        f"({int(elapsed_mins)}/{int(required_mins)} min at stage {s0_idx + 1})",
                        flush=True,
                    )
        if not pass_changed:
            break
        changed = True
    if changed:
        try_start_stage0_from_lane_queue(line, sync_client=False)
        try_start_queued_parallel_stage(line, sync_client=False)
        refresh_lane_queue_estimates(line)
        save_production_state()
        save_job_queue()
        if sync_client:
            st = production_state.get(line, {})
            socketio.emit(
                "line_update",
                {
                    "line": line,
                    "status": st.get("status"),
                    "state": build_line_state_for_client(line),
                    "timestamp": datetime.now().isoformat(),
                },
            )
            socketio.emit(
                "jobs_imported",
                {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
            )
    return changed


def _maybe_auto_advance_stage0(line, sync_client=True):
    return _maybe_auto_advance_parallel_jobs(line, sync_client=sync_client)


def try_start_queued_parallel_stage(line, sync_client=True):
    """Start queued jobs waiting at stage 2+ when the lead has cleared those machines."""
    line = str(line).lower()
    state = production_state.get(line, {})
    primary_idx = int(state.get("current_machine_index") or 0)
    st = str(state.get("status") or "").upper()
    if not state.get("order_id") or st not in ("RUNNING", "PAUSED"):
        return False, "Lead job not running"
    started = False
    last_msg = "No queued parallel stage ready"
    while True:
        raw_q = list(state.get("lane_queue") or [])
        picked = None
        for i, item in enumerate(raw_q):
            si = int(item.get("stage_index") or 0)
            if si <= 0:
                continue
            if primary_idx <= si:
                continue
            if has_parallel_at_stage(line, si):
                continue
            picked = (i, item, si)
            break
        if not picked:
            break
        i, item, si = picked
        oid = _lane_queue_order_id(item)
        job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)
        if not job:
            raw_q.pop(i)
            state["lane_queue"] = raw_q
            continue
        raw_q.pop(i)
        state["lane_queue"] = raw_q
        add_parallel_job(line, _build_stage0_job_at_stage(line, job, si))
        _unmark_job_queued_on_lane(job, line)
        machines = get_machines_list(line)
        mname = machines[si][0] if machines and si < len(machines) else f"stage {si + 1}"
        print(f"🚀 Parallel resume {oid} on {line} at {mname}", flush=True)
        last_msg = f"Started {oid} parallel at {mname}"
        started = True
    if started:
        refresh_lane_queue_estimates(line)
        save_production_state()
        save_job_queue()
        if sync_client:
            socketio.emit(
                "line_update",
                {
                    "line": line,
                    "status": state.get("status"),
                    "state": build_line_state_for_client(line),
                    "timestamp": datetime.now().isoformat(),
                },
            )
            socketio.emit(
                "jobs_imported",
                {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
            )
        return True, last_msg
    return False, last_msg


def complete_parallel_job_on_line(line, order_id, sync_client=True):
    """Remove a parallel job from this lane when it finishes the pipeline."""
    global job_queue
    line = str(line).lower()
    s0 = get_parallel_job(line, order_id)
    if not s0:
        return
    oid = str(order_id or s0.get("order_id") or "")
    lane_state = production_state.get(line, {})
    pseudo = {**lane_state, **s0, "order_id": oid}
    try:
        p_timing = build_line_timing_summary(line, pseudo)
    except Exception:
        p_timing = {}
    record_lane_completion(
        line, oid, pseudo, timing=p_timing, role="parallel", reason="pipeline_complete"
    )
    remove_parallel_job(line, oid)
    job = next((j for j in job_queue if str(j.get("order_id")) == oid), None)
    if job and parallel_lanes_enabled():
        peers = other_lines_holding_order(oid, line)
        active = [x for x in job_active_lines(job) if str(x) != str(line)]
        job["active_lines"] = active
        if peers:
            job["status"] = strongest_job_status_from_lines(peers)
        elif job_fully_complete_on_all_lanes(oid):
            job["status"] = "FINISHED"
        else:
            job["status"] = "QUEUED"
        try:
            jobs_col.update_one(
                {"order_id": oid},
                {"$set": {"active_lines": active, "status": job.get("status", "QUEUED")}},
            )
        except Exception as e:
            print(f"⚠️ parallel complete persist: {e}")
    refresh_lane_queue_estimates(line)
    save_production_state()
    save_job_queue()
    try_start_stage0_from_lane_queue(line, sync_client=sync_client)
    try_start_queued_parallel_stage(line, sync_client=sync_client)
    if sync_client:
        st = production_state[line]
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": st.get("status"),
                "state": build_line_state_for_client(line),
                "timestamp": datetime.now().isoformat(),
            },
        )
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )


def complete_stage0_job_on_line(line, sync_client=True):
    """Backward-compatible — completes the first parallel job if only one exists."""
    pj = get_parallel_jobs(line)
    if not pj:
        return
    if len(pj) == 1:
        complete_parallel_job_on_line(line, pj[0].get("order_id"), sync_client=sync_client)
        return
    saw = get_parallel_job_at_stage(line, 0)
    if saw:
        complete_parallel_job_on_line(line, saw.get("order_id"), sync_client=sync_client)


def promote_stage0_to_primary(line, sync_client=True):
    """When the lead job leaves the lane, promote the most advanced parallel job."""
    line = str(line).lower()
    pj = get_parallel_jobs(line)
    if not pj:
        return False
    s0 = max(pj, key=lambda p: int(p.get("current_machine_index") or 0))
    oid = s0.get("order_id")
    job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)
    production_state[line]["order_id"] = oid
    production_state[line]["quantity"] = int(s0.get("quantity") or 1)
    production_state[line]["quantity_done"] = int(s0.get("quantity_done") or 0)
    production_state[line]["materials"] = s0.get("materials") or []
    production_state[line]["material"] = s0.get("material")
    production_state[line]["status"] = s0.get("status") or "RUNNING"
    production_state[line]["current_machine"] = s0.get("current_machine")
    production_state[line]["current_machine_index"] = int(s0.get("current_machine_index") or 0)
    production_state[line]["start_time"] = s0.get("start_time")
    production_state[line]["run_started_at"] = s0.get("run_started_at")
    production_state[line]["stage_history"] = list(s0.get("stage_history") or [])
    if s0.get("decision"):
        production_state[line]["decision"] = s0.get("decision")
    remove_parallel_job(line, oid)
    production_state[line]["line_timing"] = build_line_timing_summary(line, production_state[line], job)
    save_production_state()
    if sync_client:
        st = production_state[line]
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": st.get("status"),
                "state": build_line_state_for_client(line),
                "timestamp": datetime.now().isoformat(),
            },
        )
    return True


def do_advance_stage0_job(line, sync_client=True):
    """Parallel jobs advance automatically when their stage timer elapses."""
    line = str(line).lower()
    if not get_parallel_jobs(line):
        return False, "No parallel jobs on this lane"
    return (
        False,
        "Parallel jobs advance automatically when their stage timer elapses",
    )


def build_lane_queue_entry(line, order_id, queue_index=None):
    machines = get_machines_list(line)
    if queue_index is None:
        queue_index = len(get_lane_queue(line))
    est = estimate_lane_queue_wait_mins(line, queue_index)
    return {
        "order_id": str(order_id),
        "first_machine": machines[0][0] if machines else None,
        "stage_index": 0,
        "status": "STAGED",
        "est_wait_mins": est,
    }


def order_ids_in_lane_queues():
    ids = set()
    for ln in all_production_lines():
        for oid in get_lane_queue(ln):
            if oid:
                ids.add(str(oid))
    return ids


def job_queued_on_lane(line, order_id):
    if not order_id:
        return False
    return str(order_id) in get_lane_queue(line)


def is_job_active_on_line(job, line_name):
    """True when this job is the active/staged order on the lane (not merely in lane_queue)."""
    oid = job.get("order_id") if job else None
    if not oid:
        return False
    ln = str(line_name).lower()
    st = production_state.get(ln, {})
    if str(st.get("order_id") or "") != str(oid):
        if str(oid) in get_parallel_job_ids(ln):
            p = get_parallel_job(ln, oid)
            return str(p.get("status") or "").upper() in ("RUNNING", "PAUSED", "READY") if p else False
        return False
    return str(st.get("status") or "").upper() in ("RUNNING", "PAUSED", "READY")


def clear_active_job_from_lane(line, status="STOPPED"):
    """Clear the active job on a lane but keep lane_queue (waiting jobs)."""
    if line not in production_state:
        return
    st = production_state[line]
    st["order_id"] = None
    st["quantity"] = 0
    st["quantity_done"] = 0
    st["materials"] = []
    st["material"] = None
    st["lead_time"] = None
    st["current_machine"] = None
    st["current_machine_index"] = 0
    st["start_time"] = None
    st["run_started_at"] = None
    st["stage_history"] = []
    st["line_timing"] = None
    st["status"] = status
    st.pop("decision", None)
    st.pop("paused_stage_snapshot", None)
    st.pop("stage_elapsed_offset_mins", None)


def clear_line_runtime(line, status="STOPPED"):
    """Reset a lane after a job ends or is cleared (no stale stepper / timing)."""
    if line not in production_state:
        return
    st = production_state[line]
    st["lane_queue"] = []
    st["parallel_jobs"] = []
    st["stage0_job"] = None
    st["order_id"] = None
    st["quantity"] = 0
    st["quantity_done"] = 0
    st["materials"] = []
    st["material"] = None
    st["lead_time"] = None
    st["current_machine"] = None
    st["current_machine_index"] = 0
    st["start_time"] = None
    st["run_started_at"] = None
    st["stage_history"] = []
    st["line_timing"] = None
    st["status"] = status
    st.pop("decision", None)
    st.pop("paused_stage_snapshot", None)
    st.pop("stage_elapsed_offset_mins", None)


def line_is_busy_for_deploy(line):
    """True when a lane cannot accept a new deploy (job running, paused, or staged READY)."""
    st = str(production_state.get(line, {}).get("status") or "STOPPED").upper()
    return st in ("RUNNING", "PAUSED", "READY")


def jobs_waiting_first_deploy():
    """Queue rows not staged on any lane yet (candidates for one-job-per-lane deploy)."""
    out = []
    for job in job_queue:
        st = str(job.get("status") or "QUEUED").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        if not job_active_lines(job):
            out.append(job)
    return out


def _job_sort_key(job):
    ts = job.get("imported_at") or ""
    return (ts, str(job.get("order_id") or ""))


def _pick_from_sorted(job_list, line):
    """Prefer a job whose planner line matches this lane, else FIFO."""
    if not job_list:
        return None
    line_l = str(line).lower()
    for job in job_list:
        if str(job.get("line") or "").lower() == line_l:
            return job
    return job_list[0]


def pick_next_job_for_line(line, exclude_order_ids=None):
    """
    Choose the next queue row for this lane without colliding with a running order.

    1. Prefer QUEUED jobs not on any lane yet (JOB-B → frame while JOB-A runs on door).
    2. Only expand the same order to another lane when no brand-new jobs are waiting.
    exclude_order_ids: order_ids already assigned in the same bulk deploy batch.
    """
    line = str(line).lower()
    exclude_order_ids = {str(x) for x in (exclude_order_ids or set())}
    exclude_order_ids |= order_ids_in_lane_queues()
    busy_order_ids = set()
    for ln in all_production_lines():
        st = production_state.get(ln, {})
        oid = st.get("order_id")
        if not oid:
            continue
        if str(st.get("status") or "").upper() in ("RUNNING", "PAUSED", "READY"):
            busy_order_ids.add(str(oid))

    waiting_new = jobs_waiting_first_deploy()
    allow_same_order_multi_lane = parallel_lanes_enabled() and not waiting_new

    fresh_queued = []
    parallel_expand = []
    other = []

    for job in job_queue:
        if not can_deploy_job_to_line(job, line):
            continue
        st = str(job.get("status") or "QUEUED").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        oid = str(job.get("order_id") or "")
        if oid in exclude_order_ids:
            continue
        if lane_completed_for_order(line, oid):
            continue
        active = job_active_lines(job)

        if st == "QUEUED" and not active:
            fresh_queued.append(job)
        elif (
            allow_same_order_multi_lane
            and oid in busy_order_ids
            and not is_job_on_line(job, line)
        ):
            parallel_expand.append(job)
        elif st == "QUEUED":
            other.append(job)

    fresh_queued.sort(key=_job_sort_key)
    parallel_expand.sort(key=_job_sort_key)
    other.sort(key=_job_sort_key)

    picked = _pick_from_sorted(fresh_queued, line)
    if picked:
        return picked
    picked = _pick_from_sorted(parallel_expand, line)
    if picked:
        return picked
    return _pick_from_sorted(other, line)


def pick_next_job_for_bulk_all_lanes(lanes, exclude_order_ids=None):
    """
    Pick one queue job to fan out across all target lanes.
    Prefers jobs not yet on any lane, then the job that needs the most lanes.
    """
    lanes_l = [str(l).lower() for l in (lanes or [])]
    if not lanes_l:
        return None
    exclude_order_ids = {str(x) for x in (exclude_order_ids or set())}
    candidates = []
    for job in sorted(job_queue, key=_job_sort_key):
        st = str(job.get("status") or "QUEUED").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        oid = str(job.get("order_id") or "")
        if oid in exclude_order_ids:
            continue
        needs_lane = [ln for ln in lanes_l if not is_job_on_line(job, ln)]
        if not needs_lane:
            continue
        if not all(can_deploy_job_to_line(job, ln) for ln in needs_lane):
            continue
        active_count = len(job_active_lines(job))
        candidates.append((job, len(needs_lane), active_count))
    if not candidates:
        return None
    # Brand-new jobs first, then cover the most lanes, then queue order.
    candidates.sort(key=lambda t: (t[2] > 0, -t[1], _job_sort_key(t[0])))
    return candidates[0][0]


def count_jobs_needing_placement(lanes):
    """How many queue rows still need at least one of the target lanes."""
    lanes_l = [str(l).lower() for l in (lanes or [])]
    if not lanes_l:
        return 0
    n = 0
    for job in job_queue:
        st = str(job.get("status") or "QUEUED").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        if any(not is_job_on_line(job, ln) for ln in lanes_l):
            n += 1
    return n


def stage_job_to_lanes(order_id, lanes, sync_client=False, force_target_lane=True):
    """Place one order on every listed lane (idle → start; busy → queue at Scale Saw)."""
    lanes = [str(l).lower() for l in lanes if str(l).lower() in production_state]
    oid = str(order_id)
    idle = [ln for ln in lanes if not line_is_busy_for_deploy(ln)]
    busy = [ln for ln in lanes if line_is_busy_for_deploy(ln)]
    results = []
    any_ok = False
    for line in idle + busy:
        if lane_completed_for_order(line, oid):
            results.append({
                "line": line,
                "success": True,
                "message": f"Job {oid} already finished on {line}",
                "order_id": oid,
                "skipped": True,
            })
            any_ok = True
            continue
        success, msg = stage_job_on_lane(
            line,
            order_id=oid,
            sync_client=sync_client,
            force_target_lane=force_target_lane,
        )
        results.append({
            "line": line,
            "success": success,
            "message": msg,
            "order_id": oid,
        })
        if success:
            any_ok = True
    return results, any_ok


def _mark_job_queued_on_lane(job, line):
    if not job:
        return
    ql = list(job.get("queued_lanes") or [])
    if str(line) not in [str(x) for x in ql]:
        ql.append(str(line))
    job["queued_lanes"] = ql
    try:
        jobs_col.update_one(
            {"order_id": str(job.get("order_id"))},
            {"$set": {"queued_lanes": ql}},
        )
    except Exception as e:
        print(f"⚠️ queued_lanes update: {e}")


def _unmark_job_queued_on_lane(job, line):
    if not job:
        return
    ql = [x for x in (job.get("queued_lanes") or []) if str(x) != str(line)]
    job["queued_lanes"] = ql
    try:
        jobs_col.update_one(
            {"order_id": str(job.get("order_id"))},
            {"$set": {"queued_lanes": ql}},
        )
    except Exception as e:
        print(f"⚠️ queued_lanes clear: {e}")


def enqueue_job_for_lane(line, order_id, sync_client=False):
    """Stage a job at step 1 on this lane's wait list while another job is active."""
    global job_queue
    line = str(line).lower()
    order_id = str(order_id)
    job = next((j for j in job_queue if str(j.get("order_id")) == order_id), None)
    if not job:
        return False, "Job not found in queue"
    if is_job_active_on_line(job, line):
        return False, f"Job {order_id} is already active on line {line}"
    stj = str(job.get("status") or "QUEUED").strip().upper()
    if stj in ("FINISHED", "CANCELLED"):
        return False, f"Job {order_id} cannot be queued (status {stj})"
    raw_q = list(production_state.get(line, {}).get("lane_queue") or [])
    if order_id in get_lane_queue(line):
        reconcile_lane_parallel_jobs(line, try_promote=True)
        if get_stage0_job(line) and str(get_stage0_job(line).get("order_id") or "") == order_id:
            return True, f"Job {order_id} already running at Scale Saw on {line} (parallel)"
        entry = build_lane_queue_entry(line, order_id)
        fm = entry.get("first_machine") or "step 1"
        if auto_start_deployed_jobs_enabled():
            ok, start_msg = try_start_stage0_from_lane_queue(line, sync_client=sync_client)
            if ok:
                return True, start_msg
        return True, f"Job {order_id} already queued on {line} (step 1: {fm})"
    entry = build_lane_queue_entry(line, order_id)
    raw_q.append(entry)
    production_state[line]["lane_queue"] = raw_q
    _mark_job_queued_on_lane(job, line)
    if str(job.get("line") or "") == "":
        job["line"] = line
    save_production_state()
    save_job_queue()
    refresh_lane_queue_estimates(line)
    if auto_start_deployed_jobs_enabled():
        ok, start_msg = try_start_stage0_from_lane_queue(line, sync_client=sync_client)
        if ok:
            return True, start_msg
    wait_mins = entry.get("est_wait_mins")
    wait_hint = ""
    if wait_mins is not None:
        try:
            w = float(wait_mins)
            wait_hint = " · starting now" if w <= 0 else f" · est. wait {int(math.ceil(w))} min"
        except (TypeError, ValueError):
            pass
    if sync_client:
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": production_state[line].get("status"),
                "state": {
                    **production_state[line],
                    "all_machines": get_all_machines(line),
                },
                "timestamp": datetime.now().isoformat(),
            },
        )
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )
    pos = len(get_lane_queue(line))
    fm = entry.get("first_machine") or "step 1"
    return (
        True,
        f"Job {order_id} queued on {line} at step 1 ({fm}, #{pos} waiting){wait_hint}",
    )


def try_deploy_from_lane_queue(line, sync_client=True):
    """Promote the next lane-local queued job to READY on the floor (stage index 0)."""
    line = str(line).lower()
    if line_is_busy_for_deploy(line):
        return False, f"Line {line} busy"
    raw_q = list(production_state.get(line, {}).get("lane_queue") or [])
    if not raw_q:
        return False, "Lane queue empty"
    first = raw_q.pop(0)
    production_state[line]["lane_queue"] = raw_q
    next_oid = _lane_queue_order_id(first)
    job = next((j for j in job_queue if str(j.get("order_id")) == str(next_oid)), None)
    if job:
        _unmark_job_queued_on_lane(job, line)
    save_production_state()
    return do_deploy_job(line, order_id=next_oid, sync_client=sync_client)


def advance_lane_after_job_done(line, sync_client=True, exclude_order_id=None):
    """After the active job leaves the lane, run the next queued job or auto-pull."""
    ex = {str(exclude_order_id)} if exclude_order_id else set()
    ok, msg = try_deploy_from_lane_queue(line, sync_client=sync_client)
    if ok:
        return ok, msg
    return try_auto_pull_next_job(line, exclude_order_ids=ex)


def requeue_lane_queue_jobs(line):
    """Put all lane-queue jobs back to global QUEUED (used on full lane clear)."""
    global job_queue
    for oid in list(get_lane_queue(line)):
        job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)
        if job:
            _unmark_job_queued_on_lane(job, line)
            active = [x for x in job_active_lines(job) if str(x) != str(line)]
            job["active_lines"] = active
            if not active:
                job["status"] = "QUEUED"
            try:
                jobs_col.update_one(
                    {"order_id": str(oid)},
                    {
                        "$set": {
                            "status": job.get("status", "QUEUED"),
                            "active_lines": active,
                            "queued_lanes": job.get("queued_lanes") or [],
                        }
                    },
                )
            except Exception as e:
                print(f"⚠️ requeue_lane_queue_jobs: {e}")
    production_state[line]["lane_queue"] = []


def detach_job_from_line(line, requeue_if_orphan=True):
    """Remove this lane from a job's active_lines when the lane is cleared or reset."""
    global job_queue
    if line not in production_state:
        return
    oid = production_state[line].get("order_id")
    if not oid:
        return
    job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)
    others = other_lines_holding_order(oid, line)
    if job:
        active = [x for x in job_active_lines(job) if str(x) != str(line)]
        job["active_lines"] = active
        if others:
            agg = strongest_job_status_from_lines(others)
            job["status"] = agg
            try:
                jobs_col.update_one(
                    {"order_id": str(oid)},
                    {"$set": {"active_lines": active, "status": agg}},
                )
            except Exception as e:
                print(f"⚠️ detach_job_from_line persist (parallel): {e}")
        elif requeue_if_orphan:
            job["status"] = "QUEUED"
            try:
                jobs_col.update_one(
                    {"order_id": str(oid)},
                    {"$set": {"status": "QUEUED", "active_lines": active}},
                )
            except Exception as e:
                print(f"⚠️ detach_job_from_line re-queue: {e}")
    clear_active_job_from_lane(line, status="STOPPED")
    advance_lane_after_job_done(line, sync_client=True, exclude_order_id=oid)


def try_auto_pull_next_job(line, exclude_order_ids=None):
    """Deploy the next queued job when auto-pull is enabled in factory config."""
    if not factory_config.get("auto_pull_next_job", False):
        return False, "auto_pull_next_job disabled"
    if line_is_busy_for_deploy(line):
        return False, f"Line {line} busy — auto-pull skipped"
    load_job_queue()
    success, msg = do_deploy_job(
        line, sync_client=True, exclude_order_ids=exclude_order_ids
    )
    if success:
        print(f"🚀 Auto-Pull on {line}: {msg}", flush=True)
    else:
        print(f"⏭️ Auto-Pull on {line}: {msg}", flush=True)
    return success, msg


def try_auto_pull_all_idle_lanes(exclude_line=None, exclude_order_ids=None):
    """When auto-pull is on, stage the next queue job onto every idle lane (parallel orders)."""
    if not factory_config.get("auto_pull_next_job", False):
        return []
    load_job_queue()
    ex = {str(x) for x in (exclude_order_ids or set())}
    results = []
    for ln in all_production_lines():
        if ln == exclude_line:
            continue
        if line_is_busy_for_deploy(ln):
            continue
        if not pick_next_job_for_line(ln, exclude_order_ids=ex):
            continue
        ok, msg = do_deploy_job(ln, sync_client=False, exclude_order_ids=ex)
        if ok:
            results.append((ln, msg))
            print(f"🚀 Auto-Pull idle lane {ln}: {msg}", flush=True)
    if results:
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("auto-pull-idle")
    return results


# Multi-Line State
production_state = {
    "door": _idle_line_state(),
    "frame": _idle_line_state(),
    "arch": _idle_line_state(),
}

quarterly_reports = []

# Logic Functions
def calculate_quantity(prev_time, prev_machine, machines_list):
    prev_machine = str(prev_machine).strip().lower()
    for name, time in machines_list:
        if name.lower() == prev_machine:
            per_unit = float(time) or 1.0
            return max(0, math.floor(float(prev_time) / per_unit))
    return 0


def _parse_iso_ts(ts):
    if not ts:
        return None
    try:
        return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except Exception:
        return None


def iso_utc_now():
    """UTC timestamp with Z suffix for dashboard clients (avoids GMT+3 mis-parse)."""
    return (
        datetime.now(timezone.utc)
        .replace(tzinfo=None)
        .isoformat(timespec="milliseconds")
        + "Z"
    )


def to_client_iso(ts):
    """Mark naive server datetimes as UTC for browsers."""
    if not ts:
        return ts
    s = str(ts).strip()
    if not s:
        return ts
    if s.endswith("Z"):
        return s
    if len(s) > 10 and (s[10:].find("+") >= 0 or s[10:].find("-") >= 0):
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            if dt.tzinfo:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt.isoformat(timespec="milliseconds") + "Z"
        except Exception:
            pass
    return f"{s}Z"


def _normalize_client_state_timestamps(st_out):
    """API/socket payloads: all instants are explicit UTC."""
    if not isinstance(st_out, dict):
        return st_out
    for key in ("start_time", "run_started_at"):
        if st_out.get(key):
            st_out[key] = to_client_iso(st_out[key])
    lt = st_out.get("line_timing")
    if isinstance(lt, dict) and lt.get("updated_at"):
        lt["updated_at"] = to_client_iso(lt["updated_at"])
    for h in st_out.get("stage_history") or []:
        for hk in ("started_at", "ended_at"):
            if h.get(hk):
                h[hk] = to_client_iso(h[hk])
    for pj in st_out.get("parallel_jobs") or []:
        if pj.get("start_time"):
            pj["start_time"] = to_client_iso(pj["start_time"])
        if pj.get("stage_finish_at"):
            pj["stage_finish_at"] = to_client_iso(pj["stage_finish_at"])
    snap = st_out.get("paused_stage_snapshot")
    if isinstance(snap, dict):
        for sk in ("started_at", "paused_at"):
            if snap.get(sk):
                snap[sk] = to_client_iso(snap[sk])
    return st_out


def _elapsed_mins_since(ts):
    t0 = _parse_iso_ts(ts)
    if not t0:
        return 0.0
    return max(0.0, (datetime.now() - t0.replace(tzinfo=None)).total_seconds() / 60.0)


def _machine_mins_per_unit(machines_list, machine_name):
    name_l = str(machine_name or "").strip().lower()
    for name, mins in machines_list:
        if str(name).strip().lower() == name_l:
            return float(mins) or 0.0
    return 0.0


def recover_stage_offset_mins(state):
    """Best-effort elapsed on the current stage before resume (snapshot, offset, or legacy history)."""
    try:
        existing = float(state.get("stage_elapsed_offset_mins") or 0)
    except (TypeError, ValueError):
        existing = 0.0
    if existing > 0:
        return round(existing, 2)
    snap = state.get("paused_stage_snapshot") or {}
    if snap:
        return round(float(snap.get("elapsed_mins") or 0), 2)
    cur_idx = int(state.get("current_machine_index") or 0)
    for h in reversed(list(state.get("stage_history") or [])):
        if int(h.get("index", -1)) == cur_idx:
            return round(float(h.get("elapsed_mins") or 0), 2)
    return 0.0


def prune_spurious_stage_history(state):
    """
    Drop stage_history rows for the index we are still on (legacy PAUSE called close_current_stage).
    Preserves their elapsed time into stage_elapsed_offset_mins when missing.
    """
    cur_idx = int(state.get("current_machine_index") or -1)
    st = str(state.get("status") or "").upper()
    if cur_idx < 0 or st not in ("RUNNING", "PAUSED", "READY"):
        return False
    history = list(state.get("stage_history") or [])
    if not history:
        return False
    removed = [h for h in history if int(h.get("index", -1)) == cur_idx]
    kept = [h for h in history if int(h.get("index", -1)) != cur_idx]
    if not removed:
        return False
    if not float(state.get("stage_elapsed_offset_mins") or 0) and not state.get("paused_stage_snapshot"):
        try:
            state["stage_elapsed_offset_mins"] = round(
                float(removed[-1].get("elapsed_mins") or 0),
                2,
            )
        except (TypeError, ValueError):
            pass
    state["stage_history"] = kept
    return True


def capture_pause_snapshot(line, state):
    """Freeze the current stage on pause without marking it completed."""
    prune_spurious_stage_history(state)
    if not state.get("current_machine"):
        return
    elapsed = 0.0
    if state.get("start_time"):
        elapsed = round(_elapsed_mins_since(state["start_time"]), 2)
    elapsed = round(
        elapsed + float(state.get("stage_elapsed_offset_mins") or 0),
        2,
    )
    state["paused_stage_snapshot"] = {
        "machine": state["current_machine"],
        "index": int(state.get("current_machine_index") or 0),
        "started_at": state.get("start_time"),
        "paused_at": datetime.now().isoformat(),
        "elapsed_mins": elapsed,
    }
    state["start_time"] = None
    state.pop("stage_elapsed_offset_mins", None)


def close_current_stage(line, state):
    """Record the active machine stage into stage_history before advance or stop."""
    snap = state.get("paused_stage_snapshot")
    if snap and state.get("current_machine"):
        machines_list = get_machines_list(line)
        per_unit = _machine_mins_per_unit(machines_list, snap.get("machine"))
        expected = round(per_unit * max(1, int(state.get("quantity") or 1)), 2)
        elapsed = float(snap.get("elapsed_mins") or 0)
        entry = {
            "machine": snap.get("machine"),
            "index": int(snap.get("index") or 0),
            "started_at": snap.get("started_at"),
            "ended_at": datetime.now().isoformat(),
            "elapsed_mins": elapsed,
            "expected_mins": expected,
            "quantity_in_stage": min(
                calculate_quantity(elapsed, snap.get("machine"), machines_list),
                max(0, int(state.get("quantity") or 1)),
            ),
        }
        history = list(state.get("stage_history") or [])
        history.append(entry)
        state["stage_history"] = history
        state.pop("paused_stage_snapshot", None)
        state.pop("stage_elapsed_offset_mins", None)
        return

    if not state.get("current_machine") or not state.get("start_time"):
        return
    machines_list = get_machines_list(line)
    elapsed = round(_elapsed_mins_since(state["start_time"]), 2)
    elapsed = round(
        elapsed + float(state.get("stage_elapsed_offset_mins") or 0),
        2,
    )
    per_unit = _machine_mins_per_unit(machines_list, state["current_machine"])
    expected = round(per_unit * max(1, int(state.get("quantity") or 1)), 2)
    qty_in_stage = calculate_quantity(elapsed, state["current_machine"], machines_list)
    entry = {
        "machine": state["current_machine"],
        "index": int(state.get("current_machine_index") or 0),
        "started_at": state["start_time"],
        "ended_at": datetime.now().isoformat(),
        "elapsed_mins": elapsed,
        "expected_mins": expected,
        "quantity_in_stage": min(qty_in_stage, max(0, int(state.get("quantity") or 1))),
    }
    history = list(state.get("stage_history") or [])
    history.append(entry)
    state["stage_history"] = history
    state.pop("stage_elapsed_offset_mins", None)


def estimate_quantity_done_from_stages(state, line):
    """Best-effort units completed on this line from finished stages + current stage."""
    qty_total = max(0, int(state.get("quantity") or 0))
    if qty_total <= 0:
        return 0
    if "quantity_done" in state and state.get("quantity_done") is not None:
        try:
            return max(0, min(qty_total, int(state["quantity_done"])))
        except Exception:
            pass
    machines_list = get_machines_list(line)
    cur_idx = int(state.get("current_machine_index") or 0)
    completed_stages = [
        h for h in (state.get("stage_history") or [])
        if int(h.get("index", -1)) < cur_idx
    ]
    machines_count = len(machines_list) or 1
    if not completed_stages and state.get("start_time") and state.get("current_machine"):
        elapsed = _elapsed_mins_since(state["start_time"])
        per_stage = calculate_quantity(elapsed, state["current_machine"], machines_list)
        idx = int(state.get("current_machine_index") or 0)
        frac = (idx + min(per_stage / max(qty_total, 1), 1.0)) / machines_count
        return max(0, min(qty_total, int(math.floor(qty_total * frac))))
    if completed_stages:
        last_idx = max(int(s.get("index") or 0) for s in completed_stages)
        if last_idx >= machines_count - 1:
            return qty_total
        frac = (last_idx + 1) / machines_count
        return max(0, min(qty_total, int(math.floor(qty_total * frac))))
    return 0


def _repair_stage_start_time(line, state):
    """
    Keep per-stage start_time after advance. Arduino batch timing can leave start_time
    from an earlier stage; PAUSE/RESUME then freezes that into stage_elapsed_offset_mins.
    """
    if str(state.get("status") or "").upper() != "RUNNING":
        return False
    cur_idx = int(state.get("current_machine_index") or 0)
    if cur_idx <= 0 or not state.get("start_time"):
        return False
    st_start = _parse_iso_ts(state.get("start_time"))
    if not st_start:
        return False
    st_start = st_start.replace(tzinfo=None)
    history = list(state.get("stage_history") or [])
    prev_ends = []
    for h in history:
        if int(h.get("index", -1)) >= cur_idx:
            continue
        t_end = _parse_iso_ts(h.get("ended_at"))
        if t_end:
            prev_ends.append(t_end.replace(tzinfo=None))
    if not prev_ends:
        return False
    last_end = max(prev_ends)
    if st_start >= last_end:
        return False
    state["start_time"] = iso_utc_now()
    state.pop("stage_elapsed_offset_mins", None)
    state.pop("paused_stage_snapshot", None)
    print(
        f"🔧 Repaired {line} stage-{cur_idx + 1} start_time "
        f"(was before prior stage ended {last_end.isoformat()})",
        flush=True,
    )
    return True


def build_line_timing_summary(line, state, job=None):
    """Per-lane actual/remaining minutes and phase breakdown for UI + job record."""
    prune_spurious_stage_history(state)
    _repair_stage_start_time(line, state)
    machines_list = get_machines_list(line)
    qty = max(1, int(state.get("quantity") or 1))
    eff = get_line_efficiency(line) or 1.0
    history = list(state.get("stage_history") or [])
    paused_snap = state.get("paused_stage_snapshot") or {}
    lane_paused = str(state.get("status") or "").upper() == "PAUSED"
    actual_mins = round(sum(float(h.get("elapsed_mins") or 0) for h in history), 2)
    if lane_paused and paused_snap:
        actual_mins = round(
            actual_mins + float(paused_snap.get("elapsed_mins") or 0),
            2,
        )
    elif state.get("start_time") and state.get("status") == "RUNNING":
        offset = float(state.get("stage_elapsed_offset_mins") or 0)
        actual_mins = round(
            actual_mins + offset + _elapsed_mins_since(state["start_time"]),
            2,
        )
    if state.get("run_started_at"):
        run_elapsed = round(_elapsed_mins_since(state["run_started_at"]), 2)
    else:
        run_elapsed = actual_mins
    qty_done = estimate_quantity_done_from_stages(state, line)
    qty_remaining = max(0, qty - qty_done)
    rem_mins = remaining_time(
        state.get("current_machine"),
        qty_remaining if qty_remaining > 0 else qty,
        machines_list,
    )
    rem_mins_adj = round(rem_mins / eff, 2) if rem_mins else 0.0
    expected_total = round(sum(float(m[1]) for m in machines_list) * qty / eff, 2)
    phases = []
    cur_idx = int(state.get("current_machine_index") or 0)
    offset_mins = float(state.get("stage_elapsed_offset_mins") or 0)
    lane_status = str(state.get("status") or "").upper()
    for i, (name, mins_per) in enumerate(machines_list):
        hist = next((h for h in history if int(h.get("index", -1)) == i), None)
        on_current = i == cur_idx
        stage_finished = hist is not None and not on_current
        status = "waiting"
        if lane_paused and on_current:
            status = "paused"
        elif on_current and lane_status == "RUNNING":
            status = "active"
        elif on_current and lane_status == "READY":
            status = "ready"
        elif stage_finished or (cur_idx >= 0 and i < cur_idx):
            status = "completed"
        if status == "paused":
            phase_elapsed = float(paused_snap.get("elapsed_mins") or 0)
        elif stage_finished and hist:
            phase_elapsed = float(hist.get("elapsed_mins") or 0)
        elif on_current and state.get("start_time") and lane_status == "RUNNING":
            phase_elapsed = round(offset_mins + _elapsed_mins_since(state["start_time"]), 2)
        else:
            phase_elapsed = 0.0
        phases.append({
            "machine": name,
            "index": i,
            "status": status,
            "mins_per_unit": float(mins_per),
            "expected_mins": _stage_expected_mins(line, i, qty=qty, eff=eff),
            "elapsed_mins": phase_elapsed,
            "quantity_in_stage": int(hist.get("quantity_in_stage") or 0) if hist and stage_finished else 0,
        })
    current_stage_elapsed = 0.0
    current_stage_remaining = 0.0
    if lane_paused and paused_snap:
        current_stage_elapsed = float(paused_snap.get("elapsed_mins") or 0)
    elif lane_status == "RUNNING" and cur_idx >= 0:
        active_phase = next((p for p in phases if p.get("index") == cur_idx), None)
        if active_phase:
            current_stage_elapsed = float(active_phase.get("elapsed_mins") or 0)
            exp = float(active_phase.get("expected_mins") or 0)
            current_stage_remaining = max(0.0, exp - current_stage_elapsed)
    return {
        "line": line,
        "order_id": state.get("order_id"),
        "quantity": qty,
        "quantity_done": qty_done,
        "quantity_remaining": qty_remaining,
        "actual_mins": actual_mins,
        "run_elapsed_mins": run_elapsed,
        "remaining_mins": rem_mins_adj,
        "expected_total_mins": expected_total,
        "current_machine": state.get("current_machine"),
        "current_machine_index": cur_idx,
        "stage_elapsed_offset_mins": round(offset_mins, 2),
        "current_stage_elapsed_mins": round(current_stage_elapsed, 2),
        "current_stage_remaining_mins": round(current_stage_remaining, 2),
        "phases": phases,
        "efficiency_factor": round(eff, 3),
        "updated_at": iso_utc_now(),
    }


def repair_loaded_lane_state():
    """Fix legacy pause rows in stage_history and refresh line_timing for the UI."""
    changed = False
    for line in all_production_lines():
        st = production_state[line]
        if prune_spurious_stage_history(st):
            changed = True
            if st.get("order_id"):
                st["line_timing"] = build_line_timing_summary(line, st)
    if changed:
        save_production_state()


repair_loaded_lane_state()


def _lane_progress_entry_stopped(entry):
    if not entry:
        return True
    if entry.get("stopped_at"):
        return True
    return str(entry.get("status") or "").lower() == "stopped"


def lanes_for_order_timing_aggregate(job):
    """
    Lanes that count toward order-level remaining time.

    Only lines that currently hold this order on the shop floor are summed.
    Stale lane_progress rows (e.g. frame/arch after a door-only run) are excluded
    so order total matches what operators see on the active lane (~2h not ~7h).
    """
    oid = str(job.get("order_id") or "")
    if not oid:
        return []
    live = [
        ln
        for ln in all_production_lines()
        if str(production_state.get(ln, {}).get("order_id") or "") == oid
    ]
    if live:
        return live
    lp = job.get("lane_progress") or {}
    active = job_active_lines(job)
    return [
        ln
        for ln in active
        if ln in lp and not _lane_progress_entry_stopped(lp.get(ln))
    ]


def rebuild_order_timing_totals(job):
    """Recompute order_timing totals from lane_progress using active lanes only."""
    lane_progress = dict(job.get("lane_progress") or {})
    counting = lanes_for_order_timing_aggregate(job)
    if not counting and lane_progress:
        counting = [
            ln
            for ln in lane_progress
            if not _lane_progress_entry_stopped(lane_progress.get(ln))
        ]
    total_actual = round(
        sum(float((lane_progress.get(ln) or {}).get("actual_mins") or 0) for ln in counting),
        2,
    )
    total_remaining = round(
        sum(float((lane_progress.get(ln) or {}).get("remaining_mins") or 0) for ln in counting),
        2,
    )
    job["order_timing"] = {
        "lanes": lane_progress,
        "counting_lanes": counting,
        "total_actual_mins": total_actual,
        "total_remaining_mins": total_remaining,
        "total_estimated_mins": round(total_actual + total_remaining, 2),
        "updated_at": iso_utc_now(),
    }
    return job["order_timing"]


def update_job_lane_progress(order_id, line, timing_summary, stopped=False, emit=True, recompute_timeline=True):
    """Persist per-lane timing on the job and optionally refresh AI timeline fields."""
    global job_queue
    job = next((j for j in job_queue if str(j.get("order_id")) == str(order_id)), None)
    if not job:
        return None
    lane_progress = dict(job.get("lane_progress") or {})
    entry = dict(timing_summary)
    if stopped:
        entry["stopped_at"] = datetime.now().isoformat()
        entry["status"] = "stopped"
        entry["remaining_mins"] = 0
    lane_progress[str(line)] = entry
    job["lane_progress"] = lane_progress
    rebuild_order_timing_totals(job)
    qty = max(1, int(job.get("quantity") or 1))
    done_vals = [int((lane_progress.get(ln) or {}).get("quantity_done") or 0) for ln in lane_progress]
    job["quantity_done"] = max(done_vals) if done_vals else 0
    if recompute_timeline:
        try:
            mats = job.get("materials") if isinstance(job.get("materials"), list) else []
            tl = compute_planner_timeline(qty, mats, job.get("line") or "", exclude_order_id=job.get("order_id"))
            mat_names = tl.pop("material_names", [])
            adv = build_job_advisor(
                line=tl.get("line", "door"),
                quantity=tl["quantity"],
                material_names=mat_names,
                has_material_lead=tl["has_material_lead"],
                bottleneck_material=tl.get("job_bottleneck_material") or "Material",
                production_clear_work_days=tl["current_finish_work_days"],
                production_clear_calendar_days=tl["current_finish_calendar_days"],
                material_ready_calendar_days=tl["material_ready_calendar_days"],
                start_calendar_days=tl.get("new_order_start_calendar_days") or tl["new_order_start_days"],
                finish_calendar_days=tl.get("expected_finish_calendar_days") or tl["expected_finish_days"],
                processing_calendar_days=tl["processing_days"],
                shop_floor_bottleneck_line=tl["shop_floor_bottleneck_line"],
                shop_fully_idle=tl["shop_fully_idle"],
            )
            job["live_timeline"] = {**tl, "advisor": adv, "decision": adv.get("decision", "")}
            job["start_days"] = tl.get("new_order_start_days")
            job["finish_days"] = tl.get("expected_finish_days")
            job["decision"] = adv.get("decision", job.get("decision"))
        except Exception as e:
            print(f"⚠️ refresh job estimates: {e}")
    if emit:
        try:
            jobs_col.update_one(
                {"order_id": str(order_id)},
                {"$set": {
                    "lane_progress": job["lane_progress"],
                    "order_timing": job["order_timing"],
                    "quantity_done": job.get("quantity_done", 0),
                    "live_timeline": job.get("live_timeline"),
                    "start_days": job.get("start_days"),
                    "finish_days": job.get("finish_days"),
                    "decision": job.get("decision"),
                }},
            )
        except Exception as e:
            print(f"⚠️ persist lane_progress: {e}")
        save_job_queue()
        socketio.emit("jobs_imported", {"jobs": enrich_jobs_for_client(job_queue)})
    return job


def record_lane_completion(line, order_id, state, timing=None, role="lead", reason="pipeline_complete"):
    """Persist when a job finishes (or is ended) on one production lane — used for reports."""
    global job_queue
    line = str(line).lower()
    oid = str(order_id or "")
    if not oid or not state:
        return None
    timing = dict(timing or state.get("line_timing") or {})
    if not timing.get("line") and state.get("order_id"):
        try:
            timing = build_line_timing_summary(line, state)
        except Exception:
            timing = timing or {}
    job = next((j for j in job_queue if str(j.get("order_id")) == oid), None)
    mats = (job.get("materials") if job else None) or state.get("materials") or []
    mat_names = ", ".join(
        [m.get("name", "") for m in mats if isinstance(m, dict) and m.get("name")]
    )
    if not mat_names:
        mat_names = str((job or {}).get("material") or state.get("material") or "")
    machines = get_machines_list(line)
    stages_total = len(machines) if machines else 0
    stages_done = len(state.get("stage_history") or [])
    qty = max(1, int(state.get("quantity") or (job or {}).get("quantity") or 1))
    qty_done = int(timing.get("quantity_done") or state.get("quantity_done") or 0)
    if str(reason) == "pipeline_complete":
        qty_done = max(qty_done, qty)
    doc = {
        "id": str(uuid.uuid4()),
        "order_id": oid,
        "line": line,
        "role": str(role),
        "quantity": qty,
        "quantity_done": qty_done,
        "actual_mins": round(
            float(timing.get("actual_mins") or timing.get("run_elapsed_mins") or 0), 2
        ),
        "expected_mins": round(float(timing.get("expected_total_mins") or 0), 2),
        "stages_completed": stages_done,
        "stages_total": stages_total,
        "started_at": to_client_iso(state.get("run_started_at") or state.get("start_time")),
        "finished_at": to_client_iso(iso_utc_now()),
        "completion_reason": str(reason),
        "job_status_after": str((job or {}).get("status") or ""),
        "materials_summary": mat_names[:500],
    }
    try:
        lane_completions_col.insert_one(doc)
    except Exception as e:
        print(f"⚠️ record_lane_completion: {e}")
        return None
    out = {k: v for k, v in doc.items() if k != "_id"}
    print(f"📋 Lane completion logged: {oid} on {line} ({reason})", flush=True)
    socketio.emit("lane_completion", out)
    return out


def recompute_live_timeline_for_order(order_id):
    """Re-run planner timeline once for a job (used after bulk lane actions)."""
    job = next((j for j in job_queue if str(j.get("order_id")) == str(order_id)), None)
    if not job:
        return
    try:
        mats = job.get("materials") if isinstance(job.get("materials"), list) else []
        qty = max(1, int(job.get("quantity") or 1))
        tl = compute_planner_timeline(qty, mats, job.get("line") or "", exclude_order_id=job.get("order_id"))
        mat_names = tl.pop("material_names", [])
        adv = build_job_advisor(
            line=tl.get("line", "door"),
            quantity=tl["quantity"],
            material_names=mat_names,
            has_material_lead=tl["has_material_lead"],
            bottleneck_material=tl.get("job_bottleneck_material") or "Material",
            production_clear_work_days=tl["current_finish_work_days"],
            production_clear_calendar_days=tl["current_finish_calendar_days"],
            material_ready_calendar_days=tl["material_ready_calendar_days"],
            start_calendar_days=tl.get("new_order_start_calendar_days") or tl["new_order_start_days"],
            finish_calendar_days=tl.get("expected_finish_calendar_days") or tl["expected_finish_days"],
            processing_calendar_days=tl["processing_days"],
            shop_floor_bottleneck_line=tl["shop_floor_bottleneck_line"],
            shop_fully_idle=tl["shop_fully_idle"],
        )
        job["live_timeline"] = {**tl, "advisor": adv, "decision": adv.get("decision", "")}
        job["start_days"] = tl.get("new_order_start_days")
        job["finish_days"] = tl.get("expected_finish_days")
        job["decision"] = adv.get("decision", job.get("decision"))
    except Exception as e:
        print(f"⚠️ recompute_live_timeline_for_order {order_id}: {e}")


def finish_bulk_lane_action(action_label="bulk"):
    """After bulk deploy/start/advance: recompute + client sync in background (HTTP returns first)."""

    def _followup():
        t0 = time.time()
        order_ids = set()
        for line in all_production_lines():
            reconcile_lane_parallel_jobs(line, try_promote=True)
            oid = production_state.get(line, {}).get("order_id")
            if oid:
                order_ids.add(str(oid))
            for p in get_parallel_jobs(line):
                if p.get("order_id"):
                    order_ids.add(str(p["order_id"]))
        lane_log(f"{action_label} followup: recompute {len(order_ids)} order(s)")
        for oid in order_ids:
            recompute_live_timeline_for_order(oid)
        save_production_state()
        save_job_queue()
        emit_full_client_sync()
        lane_log(f"{action_label} followup done in {time.time() - t0:.2f}s")

    try:
        eventlet.spawn(_followup)
    except Exception:
        lane_log(f"{action_label} followup: spawn failed, running inline")
        _followup()


def finalize_line_stop(line, event_data=None):
    """Close the current stage, snapshot timing, and update job estimates before line reset."""
    if line not in production_state:
        return None
    state = production_state[line]
    order_id = state.get("order_id")
    if not order_id:
        return None
    if state.get("start_time") or state.get("paused_stage_snapshot"):
        close_current_stage(line, state)
        state["start_time"] = None
    if event_data:
        try:
            esp_done = int(event_data.get("planned_quantity") or 0)
            if esp_done > 0:
                state["quantity_done"] = min(int(state.get("quantity") or esp_done), esp_done)
        except Exception:
            pass
    timing = build_line_timing_summary(line, state)
    state["line_timing"] = timing
    state["quantity_done"] = timing["quantity_done"]
    job = update_job_lane_progress(order_id, line, timing, stopped=True)
    socketio.emit("job_progress", {
        "order_id": order_id,
        "line": line,
        "lane_progress": job.get("lane_progress") if job else {},
        "order_timing": job.get("order_timing") if job else {},
        "timing": timing,
    })
    return timing


def remaining_time(current_machine, quantity, machines_list):
    if not current_machine: return 0
    current_machine = str(current_machine).strip().lower()
    total = 0
    start = False
    for name, time in machines_list:
        if name.lower() == current_machine:
            start = True
        if start:
            total += time * quantity
    return total

def calculate_days(minutes):
    hours = minutes / 60
    return math.ceil(hours / get_work_hours())

def add_weekends(days):
    """Legacy name: map work-days → calendar days using the configured work week."""
    return count_calendar_days_for_work_days(days)


def uses_business_days_timeline():
    """When true, timeline counts are factory business days (no weekend stretch)."""
    return bool(factory_config.get("timeline_uses_business_days", True))


def work_days_to_calendar_days(work_days):
    """Calendar-day span for N work-days (respects working_weekdays + holidays)."""
    return count_calendar_days_for_work_days(work_days)


def timeline_display_days(work_days):
    """Days integer shown in UI labels (business vs calendar unit)."""
    wd = max(0, float(work_days))
    if uses_business_days_timeline():
        return int(math.ceil(wd))
    return count_calendar_days_for_work_days(wd)


def timeline_day_unit_label():
    return "business" if uses_business_days_timeline() else "calendar"


def minutes_to_work_day_fraction(minutes: float) -> float:
    """How many factory work-days (fractional) these minutes represent."""
    hpd = float(get_work_hours()) or 1.0
    if minutes <= 0:
        return 0.0
    return float(minutes) / (60.0 * hpd)


def processing_minutes_to_calendar_days(processing_mins: float) -> int:
    """Timeline days after start; no extra band if under one full work-day."""
    wd = minutes_to_work_day_fraction(processing_mins)
    if wd <= 0:
        return 0
    if wd < 1.0:
        return 0
    return work_days_to_calendar_days(int(math.ceil(wd)))

def get_line_efficiency(line_name):
    """Calculate the average efficiency for a specific line using MongoDB data"""
    try:
        cursor = events_col.find(
            {"event": "END", "line": line_name.lower(), "efficiency_percent": {"$gt": 0}},
            {"efficiency_percent": 1}
        ).sort([("timestamp", pymongo.DESCENDING)]).limit(10)
        
        efficiencies = [doc.get("efficiency_percent", 0) for doc in cursor]
        
        if efficiencies:
            avg_eff = sum(efficiencies) / len(efficiencies)
            avg_eff = max(50.0, min(150.0, avg_eff))
            return avg_eff / 100.0
    except Exception as e:
        print(f"Error calculating line efficiency: {e}")

    return 1.0

def active_line_remaining_mins(line_name):
    """Minutes left on a line's current run only (not the job queue)."""
    state = production_state.get(line_name, {})
    return remaining_time(
        state.get("current_machine"),
        state.get("quantity") or 0,
        get_machines_list(line_name),
    )


def shop_active_remaining_mins():
    """Slowest line by active (in-progress) work only — excludes queued orders."""
    totals = []
    for line_name in ("door", "frame", "arch"):
        eff = get_line_efficiency(line_name) or 1.0
        totals.append(active_line_remaining_mins(line_name) / eff)
    return max(totals) if totals else 0.0


def pending_queue_jobs(exclude_order_id=None):
    jobs = []
    for job in job_queue:
        st = str(job.get("status") or "").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        oid = job.get("order_id")
        if exclude_order_id and oid and str(oid) == str(exclude_order_id):
            continue
        jobs.append(job)
    return jobs


def queue_is_effectively_empty(exclude_order_id=None):
    return len(pending_queue_jobs(exclude_order_id)) == 0


def count_committed_orders(exclude_order_id=None):
    """Distinct order_ids on the floor or in the queue (not finished/cancelled)."""
    ids = set()
    for job in pending_queue_jobs(exclude_order_id):
        oid = job.get("order_id")
        if oid is not None and str(oid).strip() != "":
            ids.add(str(oid))
    for line_name in ("door", "frame", "arch"):
        oid = production_state.get(line_name, {}).get("order_id")
        if oid is not None and str(oid).strip() != "":
            if exclude_order_id and str(oid) == str(exclude_order_id):
                continue
            ids.add(str(oid))
    return len(ids)


def get_queue_backlog(line_name, exclude_order_id=None):
    """Total queued processing minutes for this line's machine path.

    Serial flow: only jobs pinned to ``line`` (``job['line']``) count.

    Parallel lanes: each queued job contributes this line's machine minutes. If the job
    already has ``active_lines``, only those lanes get backlog (partial deploy). If
    ``active_lines`` is empty, the full product path is assumed on every line until deploy
    pins lanes. Jobs already staged on a line are skipped so we do not double-count with
    ``remaining_time``.
    """
    global job_queue
    total_mins = 0
    machines_list = get_machines_list(line_name)
    if not machines_list:
        return 0

    for job in job_queue:
        st = str(job.get("status") or "").strip().upper()
        if st in ("FINISHED", "CANCELLED"):
            continue
        oid = job.get("order_id")
        if exclude_order_id and oid and str(oid) == str(exclude_order_id):
            continue
        if oid and str(production_state.get(line_name, {}).get("order_id") or "") == str(oid):
            continue
        if oid and job_queued_on_lane(line_name, oid):
            continue
        qty = int(job.get("quantity", 1))
        line_mins = sum(t * qty for _, t in machines_list)
        if parallel_lanes_enabled():
            lanes = job.get("active_lines")
            if isinstance(lanes, list) and len(lanes) > 0:
                if str(line_name) not in [str(x) for x in lanes]:
                    continue
            total_mins += line_mins
            continue
        jline = str(job.get("line") or "").lower().strip()
        if jline == line_name.lower():
            total_mins += line_mins
    return total_mins


def max_reference_queue_quantity():
    """Largest qty among queued/staged jobs for GET /api/predictions default (aligns with planner scale)."""
    m = 1
    for j in job_queue:
        st = str(j.get("status") or "").strip().upper()
        if st not in ("QUEUED", "READY"):
            continue
        try:
            m = max(m, int(j.get("quantity") or 1))
        except (TypeError, ValueError):
            continue
    return max(1, m)


# CSV functionality replaced by MongoDB

# Telemetry-only ESP32 events — never mutate dashboard lane state
_ESP32_TELEMETRY_EVENTS = frozenset({
    "BOOT", "ONLINE", "STATUS", "STAGE_TARGET", "UNKNOWN", "PROCUREMENT",
})


def _map_esp32_status(status):
    status_map = {
        "RUNNING": "RUNNING",
        "PAUSED": "PAUSED",
        "RESUME": "RUNNING",
        "STOPPED": "STOPPED",
        "COMPLETED": "FINISHED",
        "FINISHED": "FINISHED",
        "START": "RUNNING",
        "END": "FINISHED",
        "PROCUREMENT": "PAUSED",
        "WAITING": "WAITING",
        "IDLE": "IDLE",
    }
    return status_map.get(str(status or "").upper(), str(status or "").upper())


def _apply_esp32_line_event(line, event, mapped_status, batch_id, machine, data):
    """
    Apply ESP32 button/telemetry to server lane state.
    Dashboard-managed jobs use the same command path as the UI (without echoing back to ESP32).
    """
    line = str(line).lower()
    if line not in production_state:
        return None
    state = production_state[line]
    event = str(event or "UNKNOWN").upper()
    dashboard_job = bool(state.get("order_id"))
    prev_status = str(state.get("status") or "").upper()

    backend_machine = state.get("current_machine", "")
    if backend_machine and (
        str(machine or "").lower() == line
        or str(machine or "").lower() == "wood_line_1"
        or machine == MACHINE_NAME
    ):
        machine = backend_machine

    # Pure telemetry — log only, keep dashboard clocks untouched
    if event in _ESP32_TELEMETRY_EVENTS:
        if dashboard_job:
            return prev_status
        if event == "BOOT":
            return prev_status or "STOPPED"
        state["batch_id"] = batch_id
        return mapped_status

    # Map physical button events to dashboard commands when a job is deployed
    cmd = None
    if event == "START" or (event == "RESUME" and mapped_status == "RUNNING"):
        if prev_status == "PAUSED":
            cmd = "RESUME"
        elif prev_status == "READY" or not dashboard_job:
            cmd = "START"
        elif dashboard_job and prev_status in ("RUNNING", "PAUSED"):
            cmd = None  # duplicate START while job already active
    elif event == "PAUSE" or mapped_status == "PAUSED":
        if prev_status == "RUNNING":
            cmd = "PAUSE"
    elif event == "END" or mapped_status == "FINISHED":
        cmd = "END"

    if cmd and dashboard_job:
        ok, msg = do_apply_dashboard_command(line, cmd, sync_client=True, queue_for_esp32=False)
        if not ok and cmd != "END":
            print(f"⚠️ ESP32 {event} on {line}: {msg}", flush=True)
        return str(production_state[line].get("status") or prev_status).upper()

    # Legacy / no deployed job — mirror ESP32 state directly
    if mapped_status == "PAUSED" and prev_status == "RUNNING":
        _repair_stage_start_time(line, state)
        capture_pause_snapshot(line, state)
        state["status"] = "PAUSED"
    elif mapped_status == "RUNNING" and prev_status == "PAUSED":
        state["stage_elapsed_offset_mins"] = recover_stage_offset_mins(state)
        prune_spurious_stage_history(state)
        state.pop("paused_stage_snapshot", None)
        state["status"] = "RUNNING"
        state["start_time"] = iso_utc_now()
    elif mapped_status in ("RUNNING", "PAUSED", "FINISHED", "READY", "STOPPED"):
        state["status"] = mapped_status

    state["batch_id"] = batch_id
    if backend_machine or not dashboard_job:
        state["current_machine"] = machine

    if event == "START" and (prev_status == "READY" or not dashboard_job):
        now_iso = iso_utc_now()
        state["start_time"] = now_iso
        state.pop("stage_elapsed_offset_mins", None)
        state.pop("paused_stage_snapshot", None)
        if not state.get("run_started_at"):
            state["run_started_at"] = now_iso
        state["quantity_done"] = state.get("quantity_done") or 0

    if event == "END" or mapped_status == "FINISHED":
        state["status"] = "FINISHED"
        finalize_line_stop(line, data)
        complete_job_on_line(line)

    if state.get("order_id"):
        state["line_timing"] = build_line_timing_summary(line, state)

    return str(state.get("status") or mapped_status).upper()


@app.route('/data', methods=['POST', 'OPTIONS'])
def receive_data():
    global esp32_last_seen, esp32_connection_count, esp32_last_batch_id
    
    if request.method == 'OPTIONS':
        return '', 200
    
    try:
        data = request.json
        if not data:
            return jsonify({"success": False, "error": "No JSON received"}), 400
        
        # New Logic: Handle Button ID
        button_id = data.get('button_id')
        if button_id in BUTTON_MAP:
            mapping = BUTTON_MAP[button_id]
            line = mapping['line']
            action = mapping['action']
            
            # Update State
            production_state[line]['status'] = action
            if 'machine' in data:
                production_state[line]['current_machine'] = data['machine']
            
            if action == 'START':
                production_state[line]['batch_id'] += 1
                production_state[line]['start_time'] = iso_utc_now()
            
            print(f"🔘 Button {button_id} pressed: Line={line}, Action={action}, Machine={production_state[line]['current_machine']}")
            
            # Broadcast update
            socketio.emit('line_update', {
                'line': line,
                'status': action,
                'state': build_line_state_for_client(line),
                'timestamp': datetime.now().isoformat()
            })
            
            return jsonify({"success": True, "line": line, "action": action}), 200

        # ESP32 rich telemetry logic
        event = data.get('event', 'UNKNOWN')
        batch_id = data.get('batch_id', 0)
        status = data.get('status', 'UNKNOWN').upper()
        machine = data.get('machine', MACHINE_NAME)
        line = data.get('line', LINE_NAME).lower()
        
        esp32_last_seen = datetime.now()
        esp32_connection_count += 1
        esp32_last_batch_id = batch_id

        mapped_status = _map_esp32_status(status)

        if line in production_state:
            mapped_status = _apply_esp32_line_event(
                line, event, mapped_status, batch_id, machine, data
            ) or mapped_status

            print(f"📊 ESP32 Update: Line={line}, Machine={machine}, Event={event}, Status={mapped_status}")

            line_state_out = build_line_state_for_client(line)

            socketio.emit('line_update', {
                'line': line,
                'status': production_state[line].get('status') or mapped_status,
                'state': line_state_out,
                'data': data,
                'timestamp': datetime.now().isoformat()
            })

            if mapped_status in ("FINISHED", "READY", "RUNNING", "PAUSED"):
                save_job_queue()
                save_production_state()
                socketio.emit('jobs_imported', {"jobs": job_queue})
        
        # Save to MongoDB events collection
        event_doc = {**data}
        event_doc['status'] = mapped_status
        if 'timestamp' not in event_doc:
            event_doc['timestamp'] = datetime.now().isoformat()
        event_doc['source'] = data.get('source', 'Arduino')
        
        try:
            events_col.insert_one(event_doc)
        except Exception as e:
            print(f"❌ Error saving event to MongoDB: {e}")
            
        socketio.emit('new_data', {'event': event, 'batch_id': batch_id, 'data': data})
        return jsonify(esp32_api_payload({
            "success": True,
            "message": "Telemetry saved",
            "line": line,
            "event": event,
        })), 200
        
    except Exception as e:
        print(f"✗ Error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500

def quarterly_report_task():
    """Background task to snapshot state every 15 minutes"""
    while True:
        time.sleep(15 * 60) # 15 minutes
        report = {
            "timestamp": datetime.now().isoformat(),
            "door": production_state["door"].copy(),
            "frame": production_state["frame"].copy(),
            "arch": production_state["arch"].copy()
        }
        quarterly_reports.append(report)
        socketio.emit('quarterly_report', report)
        print(f"📊 Quarterly report generated at {report['timestamp']}")

# Start reporting thread
threading.Thread(target=quarterly_report_task, daemon=True).start()

@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint"""
    return jsonify({
        "status": "ok",
        "service": "ESP32 Batch Tracker",
        "websocket": "enabled",
        "storage": db_storage_mode if "db_storage_mode" in globals() else "unknown",
        "uptime": "running",
    }), 200

def do_apply_dashboard_command(line, command, sync_client=True, queue_for_esp32=True):
    """Apply START/PAUSE/RESUME/END on the server and refresh lane finish estimates."""
    global pending_commands
    command = str(command or "").upper()
    if line not in production_state:
        return False, f"Invalid line: {line}"
    valid_commands = ("START", "PAUSE", "RESUME", "END")
    if command not in valid_commands:
        return False, f"Invalid command: {command}"

    state = production_state[line]
    if queue_for_esp32:
        pending_commands[line] = command

    if command == "START":
        if state.get("status") == "PAUSED":
            command = "RESUME"
        elif state.get("status") != "READY":
            return False, f"Line {line} is not READY ({state.get('status')})"
        else:
            now_iso = iso_utc_now()
            state["status"] = "RUNNING"
            state["start_time"] = now_iso
            state.pop("stage_elapsed_offset_mins", None)
            state.pop("paused_stage_snapshot", None)
            if not state.get("run_started_at"):
                state["run_started_at"] = now_iso
    if command == "RESUME":
        if state.get("status") != "PAUSED":
            return False, f"Line {line} is not PAUSED ({state.get('status')})"
        state["stage_elapsed_offset_mins"] = recover_stage_offset_mins(state)
        prune_spurious_stage_history(state)
        state.pop("paused_stage_snapshot", None)
        state["status"] = "RUNNING"
        state["start_time"] = iso_utc_now()
        pj = list(get_parallel_jobs(line))
        for p in pj:
            if str(p.get("status") or "").upper() == "PAUSED":
                p["status"] = "RUNNING"
                p["start_time"] = iso_utc_now()
        if pj:
            set_parallel_jobs(line, pj)
    elif command == "PAUSE":
        if state.get("status") != "RUNNING":
            return False, f"Line {line} is not RUNNING ({state.get('status')})"
        capture_pause_snapshot(line, state)
        state["status"] = "PAUSED"
        pj = list(get_parallel_jobs(line))
        for p in pj:
            if str(p.get("status") or "").upper() == "RUNNING" and p.get("start_time"):
                p["status"] = "PAUSED"
                p["stage_elapsed_offset_mins"] = round(_elapsed_mins_since(p.get("start_time")), 2)
        if pj:
            set_parallel_jobs(line, pj)
    elif command == "END":
        if not state.get("order_id"):
            return False, f"No active job on {line}"
        st = state.get("status")
        if st in ("RUNNING", "PAUSED", "READY"):
            state["status"] = "FINISHED"
            finalize_line_stop(line)
            complete_job_on_line(line)

    if state.get("order_id") and command != "END":
        timing = build_line_timing_summary(line, state)
        state["line_timing"] = timing
        update_job_lane_progress(
            state["order_id"],
            line,
            timing,
            stopped=False,
            emit=sync_client,
            recompute_timeline=sync_client,
        )

    save_production_state()
    save_job_queue()
    if sync_client:
        st_out = {**state, "all_machines": get_all_machines(line)}
        if state.get("order_id"):
            st_out["line_timing"] = build_line_timing_summary(line, state)
        socketio.emit(
            "line_update",
            {
                "line": line,
                "status": state.get("status"),
                "state": st_out,
                "timestamp": datetime.now().isoformat(),
            },
        )
    return True, f"{command} applied on {line}"


@app.route('/api/command', methods=['POST'])
def set_command():
    """Set a command for ESP32 to execute (also applied on server for timing)."""
    try:
        data = request.json or {}
        command = data.get("command", "").upper()
        line = data.get("line", "door").lower()

        if line not in pending_commands:
            return jsonify({"error": f"Invalid line: {line}"}), 400

        success, msg = do_apply_dashboard_command(line, command)

        socketio.emit(
            "command_sent",
            {
                "command": command,
                "line": line,
                "timestamp": datetime.now().isoformat(),
            },
        )
        print(f"📤 Command for {line}: {command} — {msg}")

        try:
            events_col.insert_one({
                "timestamp": datetime.now().isoformat(),
                "line": line,
                "event": "COMMAND",
                "status": command,
                "source": "Website",
            })
        except Exception as e:
            print(f"❌ Error logging command to MongoDB: {e}")

        if not success:
            return jsonify({"error": msg, "command": command, "line": line}), 400

        return jsonify({
            "success": True,
            "command": command,
            "line": line,
            "message": msg,
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/machine-config', methods=['GET'])
@app.route('/api/esp32/config', methods=['GET'])
def machine_config():
    """Per-lane expected stage duration and quantity for ESP32 (batch.ino fetchMachineConfig)."""
    machine = request.args.get("machine", MACHINE_NAME)
    return jsonify(build_machine_config_payload(machine)), 200


@app.route('/api/command', methods=['GET'])
def get_command():
    """Get pending command for ESP32 (ESP32 polls this)"""
    global pending_commands
    
    line = request.args.get('line', 'all').lower()
    
    if line == 'all':
        active_commands = {l: cmd for l, cmd in pending_commands.items() if cmd}
        if active_commands:
            for l in active_commands:
                pending_commands[l] = None
            unique_cmds = set(active_commands.values())
            # Same command on all factory lanes -> ESP32 unifiedPlayAll() via line=all
            if (
                len(unique_cmds) == 1
                and set(active_commands.keys()) == set(all_production_lines())
            ):
                cmd = unique_cmds.pop()
                return jsonify(esp32_api_payload({"line": "all", "command": cmd})), 200
            return jsonify(esp32_api_payload({"commands": active_commands})), 200
        return jsonify(esp32_api_payload({"commands": {}})), 200
    
    if line in pending_commands and pending_commands[line]:
        command = pending_commands[line]
        pending_commands[line] = None # Clear after retrieval
        return jsonify(esp32_api_payload({"line": line, "command": command})), 200
    
    return jsonify(esp32_api_payload({"command": None})), 200

@app.route('/api/command/clear', methods=['POST'])
def clear_command():
    """Clear any pending command"""
    global pending_commands
    data = request.json
    line = data.get('line', 'door').lower()
    
    if line in pending_commands:
        pending_commands[line] = None
        return jsonify({"success": True, "message": f"Command cleared for {line}"}), 200
    
    # Clear all if no line specified
    for l in pending_commands:
        pending_commands[l] = None
    return jsonify({"success": True, "message": "All commands cleared"}), 200

@app.route('/api/server/status', methods=['GET'])
def server_status():
    """Get server status and information"""
    esp32_seen_text = format_esp32_last_seen_text()
    local_ip = get_local_ip()
    db_connected = False
    try:
        jobs_col.count_documents({})
        db_connected = True
    except Exception:
        pass

    try:
        import os
        import psutil

        process = psutil.Process(os.getpid())
        return jsonify({
            "status": "running",
            "storage": db_storage_mode if "db_storage_mode" in globals() else "unknown",
            "cpu_percent": process.cpu_percent(interval=0.1),
            "memory_mb": round(process.memory_info().rss / 1024 / 1024, 2),
            "db_connected": db_connected,
            "esp32_online": esp32_last_seen is not None and (datetime.now() - esp32_last_seen).total_seconds() < 30,
            "esp32_last_seen": esp32_seen_text,
            "jobs_count": jobs_col.count_documents({}) if db_connected else 0,
            "events_count": events_col.count_documents({}) if db_connected else 0,
            "config": {
                "server_host": SERVER_HOST,
                "server_port": SERVER_PORT,
                "local_ip": local_ip,
                "data_endpoint": f"http://{local_ip}:{SERVER_PORT}/data",
                "wifi_ssid": WIFI_SSID,
                "machine_name": MACHINE_NAME,
            },
        }), 200
    except Exception as e:
        return jsonify({
            "status": "running",
            "websocket": "enabled",
            "storage": db_storage_mode if "db_storage_mode" in globals() else "unknown",
            "db_connected": db_connected,
            "error": str(e),
            "esp32_online": esp32_last_seen is not None and (datetime.now() - esp32_last_seen).total_seconds() < 30,
            "esp32_last_seen": esp32_seen_text,
            "esp32_connection_count": esp32_connection_count,
            "config": {
                "server_host": SERVER_HOST,
                "server_port": SERVER_PORT,
                "local_ip": local_ip,
                "data_endpoint": f"http://{local_ip}:{SERVER_PORT}/data",
            },
        }), 200

@app.route('/api/test', methods=['GET', 'POST'])
def test_endpoint():
    """Test endpoint for ESP32 connectivity"""
    import socket
    client_ip = request.remote_addr
    method = request.method
    
    local_ip = get_local_ip()
    
    response_data = {
        "success": True,
        "message": "Server is reachable!",
        "method": method,
        "client_ip": client_ip,
        "server_time": datetime.now().isoformat(),
        "endpoint": "/api/test",
        "config": {
            "server_host": SERVER_HOST,
            "server_port": SERVER_PORT,
            "local_ip": local_ip,
            "data_endpoint": f"http://{local_ip}:{SERVER_PORT}/data",
            "wifi_ssid": WIFI_SSID,
            "machine_name": MACHINE_NAME
        }
    }
    
    if method == 'POST':
        response_data["received_data"] = request.json if request.json else request.get_data(as_text=True)
    
    print(f"✓ Test endpoint accessed by {client_ip} via {method}")
    return jsonify(response_data), 200

@app.route('/api/state', methods=['GET'])
def get_full_state():
    """Get the full live production state for all lines (in-memory, reconciled)."""
    refresh_runtime_from_db(reload_lines=False)
    for ln in all_production_lines():
        reconcile_lane_parallel_jobs(ln, try_promote=True)
    save_production_state()
    return jsonify({
        ln: build_line_state_for_client(ln) for ln in all_production_lines()
    }), 200

@app.route('/api/esp32-status', methods=['GET'])
def esp32_status():
    """Get ESP32 connection status"""
    global esp32_last_seen, esp32_connection_count, esp32_last_batch_id
    
    status = "disconnected"
    time_since_last = None
    
    if esp32_last_seen:
        time_diff = (datetime.now() - esp32_last_seen).total_seconds()
        if time_diff < 300:  # 5 minutes
            status = "connected"
        elif time_diff < 3600:  # 1 hour
            status = "recently_connected"
        else:
            status = "disconnected"
        time_since_last = time_diff
    
    return jsonify({
        "status": status,
        "last_seen": esp32_last_seen.isoformat() if esp32_last_seen else None,
        "time_since_last_seconds": time_since_last,
        "total_connections": esp32_connection_count,
        "last_batch_id": esp32_last_batch_id
    }), 200

def _stage_expected_mins(line, stage_index, qty=None, eff=None, state=None):
    """Stage target minutes from Settings (factory_config machines), matching the UI stepper."""
    machines = get_machines_list(line)
    if not machines:
        return 0.0
    idx = int(stage_index)
    if idx < 0 or idx >= len(machines):
        idx = 0
    if qty is None and state:
        qty = max(1, int(state.get("quantity") or 1))
    else:
        qty = max(1, int(qty or 1))
    if eff is None:
        eff = get_line_efficiency(line) or 1.0
    raw = round(float(machines[idx][1]) * qty / float(eff), 2)
    if idx == 0:
        return min(lane_queue_stage_cap_mins(), raw)
    return raw


def _current_stage_required_mins(line, state):
    """Minutes configured for the active machine stage (from Settings)."""
    if not state.get("current_machine"):
        return None
    idx = int(state.get("current_machine_index") or 0)
    mins = _stage_expected_mins(line, idx, state=state)
    return mins if mins > 0 else None


def auto_start_deployed_lanes(lanes=None, sync_client=False):
    """START every READY lane and promote lane-queue heads to parallel stage-0 runners."""
    if not auto_start_deployed_jobs_enabled():
        return []
    target = [str(l).lower() for l in (lanes or all_production_lines())]
    results = []
    for line in target:
        if production_state.get(line, {}).get("status") == "READY":
            ok, msg = do_apply_dashboard_command(line, "START", sync_client=sync_client)
            if ok:
                results.append((line, msg))
    for line in target:
        ok, msg = try_start_stage0_from_lane_queue(line, sync_client=sync_client)
        if ok:
            results.append((line, msg))
    return results


def run_lane_orchestration_tick():
    """
    Background tick: auto-start READY / queued stage-0 jobs.
    Bulk deploy only runs when explicitly triggered (Deploy Next), not every 15s.
    """
    if not factory_config.get("auto_pull_next_job", False):
        return False
    load_job_queue()

    lanes = all_production_lines()
    any_change = False

    auto_results = auto_start_deployed_lanes(lanes, sync_client=False)
    if auto_results:
        any_change = True
        for _line, msg in auto_results:
            print(f"🤖 Auto-start {_line}: {msg}", flush=True)

    stage0_results = try_start_all_stage0_slots(sync_client=False)
    if stage0_results:
        any_change = True

    if any_change:
        for ln in lanes:
            refresh_lane_queue_estimates(ln)
        refresh_all_active_lane_timings()
        save_production_state()
        save_job_queue()
        emit_full_client_sync()

    return any_change


def automation_loop():
    """Auto-orchestrate deploy/start, auto-advance RUNNING lanes when stage time elapses."""
    disabled = (os.getenv("DISABLE_AUTO_ADVANCE") or "").strip().lower() in ("1", "true", "yes")
    if disabled:
        print("🤖 Auto-advance disabled (DISABLE_AUTO_ADVANCE)", flush=True)
        return
    print("🤖 Auto-orchestration engine started (deploy, start, advance)", flush=True)
    while True:
        try:
            eventlet.sleep(15)
            run_lane_orchestration_tick()
            for line in all_production_lines():
                try:
                    _maybe_auto_advance_parallel_jobs(line, sync_client=True)
                except Exception as e:
                    print(f"❌ Auto-advance parallel error on {line}: {e}", flush=True)
                state = production_state.get(line)
                if not state or state.get("status") != "RUNNING":
                    continue
                if not state.get("current_machine") or not state.get("start_time"):
                    continue
                try:
                    required_mins = _current_stage_required_mins(line, state)
                    if not required_mins or required_mins <= 0:
                        continue
                    elapsed_mins = _elapsed_mins_since(state["start_time"])
                    if elapsed_mins >= required_mins:
                        machine = state.get("current_machine")
                        print(
                            f"🤖 Auto-advance {line}: {machine} "
                            f"({int(elapsed_mins)}/{int(required_mins)} min)",
                            flush=True,
                        )
                        do_advance_job(line, sync_client=True)
                except Exception as e:
                    print(f"❌ Auto-advance error on {line}: {e}", flush=True)
        except Exception as e:
            print(f"❌ Auto-advance loop error: {e}", flush=True)

@sock.route('/ws')
def handle_ws(ws):
    """Handle plain WebSocket connection from ESP32"""
    print('ESP32 connected via plain WebSocket')
    while True:
        try:
            message = ws.receive()
            if not message:
                break
            
            data = json.loads(message)
            print(f"📩 WS Received: {data}")
            
            # Use existing logic to process data
            with app.test_request_context('/data', method='POST', json=data):
                response = receive_data()
                print(f"✅ WS Response sent: {response[0].get_data(as_text=True)}")
                
        except Exception as e:
            print(f"❌ WS Error: {e}")
            break
    print('ESP32 disconnected from plain WebSocket')

@socketio.on('connect')
def handle_connect():
    """Handle WebSocket connection"""
    print('Client connected via WebSocket')
    emit('connected', {'message': 'Connected to ESP32 Batch Tracker'})

@socketio.on('disconnect')
def handle_disconnect():
    """Handle WebSocket disconnection"""
    print('Client disconnected from WebSocket')

@socketio.on('request_update')
def handle_request_update():
    """Handle client request for data update"""
    try:
        # Jobs only — do not reload line state from disk (would rewind in-memory progress).
        refresh_runtime_from_db(reload_lines=False)

        # Send stats
        stats = calculate_stats()
        emit('stats_update', stats)
        
        # Send production line states from live memory
        for line in ['door', 'frame', 'arch']:
            _maybe_auto_advance_parallel_jobs(line, sync_client=False)
            reconcile_lane_parallel_jobs(line, try_promote=True)
            st_out = build_line_state_for_client(line)
            emit('line_update', {
                'line': line,
                'status': production_state[line]['status'],
                'state': st_out,
                'timestamp': datetime.now().isoformat()
            })
            
        # Send job queue
        emit('jobs_imported', {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)})
    except Exception as e:
        emit('error', {'message': str(e)})

def calculate_stats():
    """Calculate current statistics from persisted events (MongoDB or local JSON)."""
    _empty = {
        "total_batches": 0,
        "total_runtime": 0,
        "total_runtime_formatted": "00:00:00",
        "avg_efficiency": 0,
        "avg_production_rate": 0,
        "total_pauses": 0,
        "avg_duration": 0,
        "avg_duration_formatted": "00:00",
        "best_efficiency": 0,
        "worst_efficiency": 0,
        "total_events": 0,
    }
    try:
        total_batches = events_col.count_documents({"event": "END"})
    except Exception as e:
        print(f"⚠️ calculate_stats: {e}")
        return _empty
    total_events = events_col.count_documents({})
    
    pipeline = [
        {"$match": {"event": "END"}},
        {"$group": {
            "_id": None,
            "total_runtime": {"$sum": {"$toInt": "$batch_duration_s"}},
            "avg_efficiency": {"$avg": {"$toDouble": "$efficiency_percent"}},
            "avg_production_rate": {"$avg": {"$toDouble": "$production_rate_per_hour"}},
            "avg_duration": {"$avg": {"$toInt": "$batch_duration_s"}},
            "total_pauses": {"$sum": {"$toInt": "$pause_count"}},
            "best_efficiency": {"$max": {"$toDouble": "$efficiency_percent"}},
            "worst_efficiency": {"$min": {"$toDouble": "$efficiency_percent"}}
        }}
    ]
    
    res = list(events_col.aggregate(pipeline))
    stats = res[0] if res else {}
    
    total_runtime = stats.get("total_runtime", 0)
    avg_efficiency = stats.get("avg_efficiency", 0)
    avg_production_rate = stats.get("avg_production_rate", 0)
    avg_duration = stats.get("avg_duration", 0)
    total_pauses = stats.get("total_pauses", 0)
    best_efficiency = stats.get("best_efficiency", 0)
    worst_efficiency = stats.get("worst_efficiency", 0)
    
    return {
        "total_batches": total_batches,
        "total_runtime": total_runtime,
        "total_runtime_formatted": format_time(total_runtime),
        "avg_efficiency": round(avg_efficiency, 2),
        "avg_production_rate": round(avg_production_rate, 2),
        "total_pauses": total_pauses,
        "avg_duration": round(avg_duration, 0),
        "avg_duration_formatted": format_time(int(avg_duration)),
        "best_efficiency": round(best_efficiency, 2),
        "worst_efficiency": round(worst_efficiency, 2),
        "total_events": total_events
    }

@app.route('/api/data', methods=['GET'])
def get_data():
    """Get all batch data from MongoDB"""
    try:
        cursor = events_col.find({}, {"_id": 0})
        data = list(cursor)
        return jsonify({"data": data, "count": len(data)}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/batches', methods=['GET'])
def get_batches():
    """Get completed batches summary from MongoDB"""
    try:
        cursor = events_col.find({"event": "END", "batch_id": {"$ne": ""}}, {"_id": 0}).sort([("batch_id", pymongo.DESCENDING)])
        batch_list = []
        for doc in cursor:
            batch_list.append({
                'batch_id': doc.get('batch_id'),
                'timestamp': doc.get('timestamp'),
                'duration_s': int(doc.get('batch_duration_s', 0) or 0),
                'duration_formatted': doc.get('batch_duration_formatted', '00:00'),
                'active_runtime_s': int(doc.get('active_runtime_s', 0) or 0),
                'efficiency': float(doc.get('efficiency_percent', 0) or 0),
                'pause_count': int(doc.get('pause_count', 0) or 0),
                'production_rate': float(doc.get('production_rate_per_hour', 0) or 0)
            })
        
        return jsonify({"batches": batch_list, "count": len(batch_list)}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """Get overall statistics from MongoDB"""
    try:
        stats = calculate_stats()
        return jsonify(stats), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500
@app.route('/api/predictions', methods=['GET'])
def get_predictions():
    """Calculate predictions based on current state and Material Lead Times"""
    try:
        refresh_runtime_from_db(reload_lines=False)
        # Reference qty: explicit ?quantity= overrides; else largest QUEUED/READY qty (not 1).
        raw_q = request.args.get("quantity")
        if raw_q is not None and str(raw_q).strip() != "":
            qty_new = max(1, int(raw_q))
            reference_quantity_basis = "query"
        else:
            qty_new = max_reference_queue_quantity()
            reference_quantity_basis = "max_queued"

        # 1. Current Order Remaining & Queue Backlog
        # Use actual quantity; don't synthesize a phantom batch (was defaulting to 10).
        door_rem = remaining_time(production_state["door"]["current_machine"], production_state["door"]["quantity"] or 0, get_machines_list("door"))
        frame_rem = remaining_time(production_state["frame"]["current_machine"], production_state["frame"]["quantity"] or 0, get_machines_list("frame"))
        arch_rem = remaining_time(production_state["arch"]["current_machine"], production_state["arch"]["quantity"] or 0, get_machines_list("arch"))
        
        door_total = (door_rem + get_queue_backlog("door")) / get_line_efficiency("door")
        frame_total = (frame_rem + get_queue_backlog("frame")) / get_line_efficiency("frame")
        arch_total = (arch_rem + get_queue_backlog("arch")) / get_line_efficiency("arch")
        _line_totals = {"door": door_total, "frame": frame_total, "arch": arch_total}
        shop_floor_bottleneck_line = max(_line_totals, key=lambda k: _line_totals[k])

        remaining_current_mins = max(door_total, frame_total, arch_total)
        current_days_capacity = calculate_days(remaining_current_mins)
        stats = calculate_stats()
        factory_eff = float(stats.get("avg_efficiency") or 0)
        
        # 2. Supply Lag (Absolute Bottleneck across Active & Queued jobs)
        max_material_lead = 0
        bottleneck_material = "None"
        
        material_leads = get_material_leads()
        has_active_material = False
        
        all_relevant_jobs = jobs_for_material_timeline()

        for job in all_relevant_jobs:
            mats = job.get('materials', [])
            if not mats:
                mat = job.get('material')
                lead = job.get('lead_time')
                if mat or lead:
                    mats = [{"name": mat, "lead_time": lead}]
            
            # Use import time for dynamic calculation
            import_time_str = job.get('imported_at')
            elapsed_days = 0
            if import_time_str:
                try:
                    import_time = datetime.fromisoformat(import_time_str)
                    elapsed_days = (datetime.now() - import_time).days
                except: pass

            for m in mats:
                mat_name = m.get('name', '')
                custom_lead = m.get('lead_time')
                
                defined_lead = 0
                if custom_lead is not None and str(custom_lead).strip() != "":
                    try: defined_lead = int(custom_lead)
                    except: pass
                elif mat_name and str(mat_name).lower() != 'none':
                    for known_mat, lead in material_leads.items():
                        if known_mat.lower() in mat_name.lower() or mat_name.lower() in known_mat.lower():
                            defined_lead = max(defined_lead, lead)
                
                # Dynamic lead = Total Lead - Time Already Passed
                remaining_lead = max(0, defined_lead - elapsed_days)
                
                if remaining_lead > max_material_lead:
                    max_material_lead = remaining_lead
                    bottleneck_material = mat_name or "Custom Lead"
                
        has_active_material = max_material_lead > 0

        material_lead_rows = []
        for job in all_relevant_jobs:
            oid = job.get("order_id")
            for row in build_material_lead_rows(job):
                material_lead_rows.append({**row, "order_id": oid})
        
        # 3. Timeline — current order finish = shop pipeline OR material, whichever is later.
        production_clear_work = current_days_capacity
        production_clear_calendar = work_days_to_calendar_days(production_clear_work)
        material_ready_calendar = max(0, int(max_material_lead))
        shop_start_work = calculate_days(shop_active_remaining_mins())
        shop_start_calendar = work_days_to_calendar_days(shop_start_work)
        queue_empty = queue_is_effectively_empty()

        if not has_active_material:
            start_calendar = shop_start_calendar
        elif material_ready_calendar > shop_start_calendar:
            start_calendar = material_ready_calendar
        else:
            start_calendar = shop_start_calendar

        # 4. New order processing (bottleneck across the three lines for this quantity)
        door_proc = (sum(t * qty_new for _, t in get_machines_list("door")) / get_line_efficiency("door"))
        frame_proc = (sum(t * qty_new for _, t in get_machines_list("frame")) / get_line_efficiency("frame"))
        arch_proc = (sum(t * qty_new for _, t in get_machines_list("arch")) / get_line_efficiency("arch"))
        
        processing_total_mins = max(door_proc, frame_proc, arch_proc)
        processing_work_days = round(minutes_to_work_day_fraction(processing_total_mins), 4)
        processing_calendar = count_calendar_days_for_work_days(processing_work_days)

        shop_fully_idle = (
            shop_start_work <= 0
            and queue_empty
            and not has_active_material
        )
        if shop_fully_idle:
            processing_calendar = 0

        committed_order_count = count_committed_orders()

        (
            current_finish_work,
            current_finish_calendar,
            start_work_days,
            finish_work_days,
        ) = resolve_timeline_finish_and_new_order(
            production_clear_work,
            production_clear_calendar,
            material_ready_calendar,
            has_active_material,
            processing_work_days,
            committed_order_count,
            shop_fully_idle,
        )
        hide_new_order = zero_new_order_timeline_fields(committed_order_count)
        if hide_new_order:
            start_work_days = 0.0
            finish_work_days = 0.0
        finish_calendar = count_calendar_days_for_work_days(finish_work_days)

        processing_under_one_work_day_flag = (
            not shop_fully_idle
            and processing_work_days > 0
            and processing_work_days < 1.0
        )

        # Per-lane "next order can start" even while current isn't finished.
        lane_total_mins = {"door": door_total, "frame": frame_total, "arch": arch_total}
        lane_next_available_work_days = {
            ln: round(minutes_to_work_day_fraction(max(0.0, float(m) or 0.0)), 4)
            for ln, m in lane_total_mins.items()
        }
        lane_next_available_days = {
            ln: timeline_display_days(wd) for ln, wd in lane_next_available_work_days.items()
        }
        best_lane_for_new_order = min(lane_total_mins, key=lambda k: lane_total_mins[k]) if lane_total_mins else "door"

        advisor = build_global_advisor(
            has_active_material=has_active_material,
            bottleneck_material=bottleneck_material or "Unknown",
            production_clear_work_days=production_clear_work,
            production_clear_calendar_days=production_clear_calendar,
            material_ready_calendar_days=material_ready_calendar,
            start_calendar_days=count_calendar_days_for_work_days(start_work_days),
            finish_calendar_days=finish_calendar,
            processing_calendar_days=processing_calendar,
            reference_quantity=qty_new,
            work_hours_per_day=float(get_work_hours()),
            factory_efficiency_pct=factory_eff,
            shop_floor_bottleneck_line=shop_floor_bottleneck_line,
            line_total_mins=dict(_line_totals),
            bottleneck_remaining_mins=remaining_current_mins,
            shop_fully_idle=shop_fully_idle,
            reference_quantity_basis=reference_quantity_basis,
        )
        if isinstance(advisor.get("labels"), dict):
            advisor["labels"]["reference_quantity_basis"] = reference_quantity_basis
        advisor = maybe_llm_polish_advisor(advisor)

        pipeline_bound_work = max(
            float(production_clear_work),
            float(material_ready_calendar) if has_active_material else 0.0,
        )
        predictions_payload = attach_schedule_metadata({
            "timeline_day_unit": timeline_day_unit_label(),
            "committed_order_count": committed_order_count,
            "production_clear_work_days": round(float(production_clear_work), 4),
            "pipeline_bound_work_days": round(pipeline_bound_work, 4),
            "current_finish_days": timeline_display_days(current_finish_work),
            "current_finish_work_days": round(current_finish_work, 4),
            "current_finish_calendar_days": current_finish_calendar,
            "current_finish_business_days": current_finish_calendar,
            "material_lead_time": max_material_lead,
            "material_ready_calendar_days": material_ready_calendar,
            "material_ready_business_days": material_ready_calendar,
            "material_lead_rows": material_lead_rows,
            "bottleneck_material": bottleneck_material if max_material_lead > 0 else None,
            "new_order_start_days": 0 if hide_new_order else timeline_display_days(start_work_days),
            "new_order_start_work_days": 0.0 if hide_new_order else round(start_work_days, 4),
            "expected_finish_days": 0 if hide_new_order else timeline_display_days(finish_work_days),
            "expected_finish_work_days": 0.0 if hide_new_order else round(finish_work_days, 4),
            "show_new_order_timeline": not hide_new_order,
            "processing_days": processing_calendar,
            "reference_quantity": qty_new,
            "reference_quantity_basis": reference_quantity_basis,
            "factory_efficiency": round(factory_eff, 2),
            "line_remaining_mins": {"door": door_rem, "frame": frame_rem, "arch": arch_rem},
            "line_total_mins": dict(lane_total_mins),
            "lane_next_available_mins": {
                ln: round(max(0.0, float(m) or 0.0), 1) for ln, m in lane_total_mins.items()
            },
            "lane_next_available_work_days": dict(lane_next_available_work_days),
            "lane_next_available_days": dict(lane_next_available_days),
            "best_lane_for_new_order": best_lane_for_new_order,
            "bottleneck_remaining_mins": round(remaining_current_mins, 1),
            "new_order_processing_mins": round(max(door_proc, frame_proc, arch_proc), 1),
            "processing_work_days": processing_work_days,
            "processing_under_one_work_day": processing_under_one_work_day_flag,
            "shop_floor_bottleneck_line": shop_floor_bottleneck_line,
            "shop_fully_idle": shop_fully_idle,
            "shop_floor_clear_now": shop_start_work <= 0 and queue_empty,
            "decision": advisor.get("decision", ""),
            "case": advisor.get("case", ""),
            "advisor": advisor,
            "last_calculation": datetime.now().isoformat(),
        })
        return jsonify(predictions_payload), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def _normalize_planner_line(line_val):
    if not line_val:
        return ""
    lv = str(line_val).lower()
    if "door" in lv:
        return "door"
    if "frame" in lv:
        return "frame"
    if "arch" in lv or "architrave" in lv:
        return "arch"
    return ""


def _auto_assign_planner_line():
    best_line = "door"
    lowest_backlog = float("inf")
    for l in ["door", "frame", "arch"]:
        line_state = production_state.get(l, {})
        cur_m = line_state.get("current_machine")
        cur_q = line_state.get("quantity") or 0
        m_list = get_machines_list(l)
        rem_mins = remaining_time(cur_m, cur_q, m_list)
        q_mins = get_queue_backlog(l)
        eff = get_line_efficiency(l)
        tot_mins = (rem_mins + q_mins) / (eff if eff > 0 else 1)
        if tot_mins < lowest_backlog:
            lowest_backlog = tot_mins
            best_line = l
    return best_line


def compute_planner_timeline(qty, materials, line_raw, exclude_order_id=None):
    """
    Shop-floor + material timeline for one planner context (draft or queued job).
    Matches POST /api/analyze-job math so GET /api/jobs can attach the same numbers
    after the queue changes (stale Mongo decision/start_days/finish_days are not used for display).
    """
    qty = max(1, int(qty))
    if not isinstance(materials, list):
        materials = []
    line = _normalize_planner_line(line_raw)
    if not line:
        line = _auto_assign_planner_line()

    backlogs = []
    active_totals = []
    _bt_line_totals = {}
    for l in ["door", "frame", "arch"]:
        line_state = production_state.get(l, {})
        l_cur_m = line_state.get("current_machine")
        l_cur_q = line_state.get("quantity") or 0
        l_m_list = get_machines_list(l)
        l_eff = get_line_efficiency(l)
        l_rem = remaining_time(l_cur_m, l_cur_q, l_m_list)
        l_que = get_queue_backlog(l, exclude_order_id=exclude_order_id)
        tot = (l_rem + l_que) / (l_eff if l_eff > 0 else 1)
        active_tot = l_rem / (l_eff if l_eff > 0 else 1)
        backlogs.append(tot)
        active_totals.append(active_tot)
        _bt_line_totals[l] = tot

    shop_floor_bottleneck_line = max(_bt_line_totals, key=lambda k: _bt_line_totals[k])
    total_backlog_mins_max = max(backlogs) if backlogs else 0
    shop_active_mins = max(active_totals) if active_totals else 0.0
    current_days_capacity = calculate_days(total_backlog_mins_max)
    shop_start_work = calculate_days(shop_active_mins)
    total_backlog_mins = total_backlog_mins_max
    queue_empty = queue_is_effectively_empty(exclude_order_id)

    max_material_lead = 0
    job_bottleneck_material = ""
    config_materials = factory_config.get("materials", {})
    for m in materials:
        mat_name = (m.get("name") or "").strip()
        custom_lead = m.get("lead_time")
        current_max = 0
        label = mat_name or "Material"
        if custom_lead is not None and custom_lead != "":
            try:
                current_max = int(custom_lead)
            except Exception:
                pass
        elif mat_name and mat_name.lower() != "none":
            for known_mat, lead in config_materials.items():
                if known_mat.lower() in mat_name.lower() or mat_name.lower() in known_mat.lower():
                    if lead > current_max:
                        current_max = lead
                        label = known_mat
        if current_max > max_material_lead:
            max_material_lead = current_max
            job_bottleneck_material = label
        elif current_max == max_material_lead and current_max > 0:
            job_bottleneck_material = job_bottleneck_material or label

    production_clear_work = current_days_capacity
    production_clear_calendar = work_days_to_calendar_days(production_clear_work)
    material_ready_calendar = max(0, int(max_material_lead))
    has_material_lead = max_material_lead > 0
    shop_start_calendar = work_days_to_calendar_days(shop_start_work)

    if not has_material_lead:
        start_calendar = shop_start_calendar
    elif material_ready_calendar > shop_start_calendar:
        start_calendar = material_ready_calendar
    else:
        start_calendar = shop_start_calendar

    door_proc = sum(t * qty for _, t in get_machines_list("door")) / get_line_efficiency("door")
    frame_proc = sum(t * qty for _, t in get_machines_list("frame")) / get_line_efficiency("frame")
    arch_proc = sum(t * qty for _, t in get_machines_list("arch")) / get_line_efficiency("arch")

    processing_mins_adjusted = max(door_proc, frame_proc, arch_proc)
    processing_work_days = round(minutes_to_work_day_fraction(processing_mins_adjusted), 4)
    processing_calendar = count_calendar_days_for_work_days(processing_work_days)

    shop_fully_idle = (
        shop_start_work <= 0
        and queue_empty
        and not has_material_lead
    )
    if shop_fully_idle:
        processing_calendar = 0

    committed_order_count = count_committed_orders(exclude_order_id)

    (
        current_finish_work,
        current_finish_calendar,
        start_work_days,
        finish_work_days,
    ) = resolve_timeline_finish_and_new_order(
        production_clear_work,
        production_clear_calendar,
        material_ready_calendar,
        has_material_lead,
        processing_work_days,
        committed_order_count,
        shop_fully_idle,
    )
    hide_new_order = zero_new_order_timeline_fields(committed_order_count)
    if hide_new_order:
        start_work_days = 0.0
        finish_work_days = 0.0
    finish_calendar = count_calendar_days_for_work_days(finish_work_days)

    processing_under_one_work_day_flag = (
        not shop_fully_idle
        and processing_work_days > 0
        and processing_work_days < 1.0
    )

    expected_finish_wall_mins = int(
        round(total_backlog_mins) + round(processing_mins_adjusted)
    )

    material_names = [
        str(m.get("name")).strip()
        for m in materials
        if isinstance(m, dict) and str(m.get("name") or "").strip()
    ]

    payload = {
        "timeline_day_unit": timeline_day_unit_label(),
        "line": line,
        "quantity": qty,
        "committed_order_count": committed_order_count,
        "current_finish_days": timeline_display_days(current_finish_work),
        "current_finish_work_days": round(current_finish_work, 4),
        "current_finish_calendar_days": current_finish_calendar,
        "current_finish_business_days": current_finish_calendar,
        "material_lead_time": max_material_lead,
        "material_ready_calendar_days": material_ready_calendar,
        "new_order_start_days": 0 if hide_new_order else timeline_display_days(start_work_days),
        "new_order_start_work_days": 0.0 if hide_new_order else round(start_work_days, 4),
        "expected_finish_days": 0 if hide_new_order else timeline_display_days(finish_work_days),
        "expected_finish_work_days": 0.0 if hide_new_order else round(finish_work_days, 4),
        "show_new_order_timeline": not hide_new_order,
        "expected_finish_mins": expected_finish_wall_mins,
        "backlog_bottleneck_mins": round(total_backlog_mins, 1),
        "new_order_processing_mins": round(processing_mins_adjusted, 1),
        "processing_work_days": processing_work_days,
        "processing_under_one_work_day": processing_under_one_work_day_flag,
        "processing_days": processing_calendar,
        "shop_floor_bottleneck_line": shop_floor_bottleneck_line,
        "shop_fully_idle": shop_fully_idle,
        "shop_floor_clear_now": shop_start_work <= 0 and queue_empty,
        "has_material_lead": has_material_lead,
        "job_bottleneck_material": job_bottleneck_material,
        "material_names": material_names,
        "material_lead_rows": build_material_lead_rows(
            {"materials": materials, "imported_at": datetime.now().isoformat()}
        ),
    }
    return attach_schedule_metadata(payload)


def enrich_jobs_for_client(jobs_list):
    """Attach live_timeline (same math as /api/analyze-job) so the queue matches the summary banner."""
    out = []
    for job in jobs_list:
        jd = dict(job)
        st = str(jd.get("status") or "").upper()
        if st in ("QUEUED", "READY", "RUNNING", "PAUSED"):
            mats = jd.get("materials")
            if not isinstance(mats, list):
                mats = []
            if len(mats) == 0 and jd.get("material"):
                mats = [{"name": jd.get("material")}]
            try:
                tl = compute_planner_timeline(
                    int(jd.get("quantity") or 1),
                    mats,
                    jd.get("line") or "",
                    exclude_order_id=jd.get("order_id"),
                )
                tl_pub = dict(tl)
                mat_names = tl_pub.pop("material_names", [])
                adv = build_job_advisor(
                    line=tl_pub.get("line", "door"),
                    quantity=tl_pub["quantity"],
                    material_names=mat_names,
                    has_material_lead=tl_pub["has_material_lead"],
                    bottleneck_material=tl_pub.get("job_bottleneck_material") or "Material",
                    production_clear_work_days=tl_pub["current_finish_work_days"],
                    production_clear_calendar_days=tl_pub["current_finish_calendar_days"],
                    material_ready_calendar_days=tl_pub["material_ready_calendar_days"],
                    start_calendar_days=tl_pub["new_order_start_days"],
                    finish_calendar_days=tl_pub["expected_finish_days"],
                    processing_calendar_days=tl_pub["processing_days"],
                    shop_floor_bottleneck_line=tl_pub["shop_floor_bottleneck_line"],
                    shop_fully_idle=tl_pub["shop_fully_idle"],
                )
                jd["live_timeline"] = {
                    **tl_pub,
                    "advisor": adv,
                    "decision": adv.get("decision", ""),
                }
            except Exception as e:
                jd["live_timeline_error"] = str(e)
        if jd.get("lane_progress") or jd.get("order_timing"):
            rebuild_order_timing_totals(jd)
        out.append(jd)
    return out


@app.route('/api/lines/quantity-done', methods=['POST'])
def set_line_quantity_done():
    """Manually set units completed on a line (dashboard)."""
    try:
        data = request.json or {}
        line = str(data.get('line', 'door')).lower()
        qty_done = int(data.get('quantity_done', 0))
        if line not in production_state:
            return jsonify({"error": "Invalid line"}), 400
        state = production_state[line]
        if not state.get('order_id'):
            return jsonify({"error": "No active job on this line"}), 400
        total = max(0, int(state.get('quantity') or 0))
        state['quantity_done'] = max(0, min(total, qty_done))
        timing = build_line_timing_summary(line, state)
        state['line_timing'] = timing
        job = update_job_lane_progress(state['order_id'], line, timing, stopped=False)
        save_production_state()
        socketio.emit('line_update', {
            'line': line,
            'status': state['status'],
            'state': {**state, 'all_machines': get_all_machines(line), 'line_timing': timing},
            'timestamp': datetime.now().isoformat(),
        })
        socketio.emit('jobs_imported', {"jobs": enrich_jobs_for_client(job_queue)})
        return jsonify({"success": True, "line_timing": timing, "job": job}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/analyze-job', methods=['POST'])
def analyze_job():
    """Analyze a new hypothetical job"""
    try:
        refresh_runtime_from_db(reload_lines=False)
        data = request.json or {}
        qty = int(data.get("quantity", 1))
        materials = data.get("materials", [])
        if data.get("material"):
            materials = [{"name": data.get("material")}]

        res = compute_planner_timeline(qty, materials, data.get("line") or "")
        material_names = res.pop("material_names", [])
        line = res.get("line", "door")

        advisor = build_job_advisor(
            line=line,
            quantity=res["quantity"],
            material_names=material_names,
            has_material_lead=res["has_material_lead"],
            bottleneck_material=res.get("job_bottleneck_material") or "Material",
            production_clear_work_days=res["current_finish_work_days"],
            production_clear_calendar_days=res["current_finish_calendar_days"],
            material_ready_calendar_days=res["material_ready_calendar_days"],
            start_calendar_days=res["new_order_start_days"],
            finish_calendar_days=res["expected_finish_days"],
            processing_calendar_days=res["processing_days"],
            shop_floor_bottleneck_line=res["shop_floor_bottleneck_line"],
            shop_fully_idle=res["shop_fully_idle"],
        )
        advisor = maybe_llm_polish_advisor(advisor)

        try:
            stats = calculate_stats()
            factory_eff = float(stats.get("avg_efficiency") or 0)
        except Exception:
            factory_eff = 0.0

        return jsonify(
            {
                **res,
                "decision": advisor.get("decision", ""),
                "case": advisor.get("case", ""),
                "advisor": advisor,
                "reference_quantity": res.get("quantity", qty),
                "reference_quantity_basis": "planner_form",
                "factory_efficiency": round(factory_eff, 2),
            }
        ), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/add-job', methods=['POST'])
def add_job():
    """Add a single job to the queue"""
    global job_queue
    try:
        data = request.json
        line = data.get('line', '').lower()
        if 'door' in line: line = 'door'
        elif 'frame' in line: line = 'frame'
        elif 'arch' in line: line = 'arch'
        else: line = ''
        
        # Auto-assign if line is empty
        if not line:
            best_line = 'door'
            lowest_backlog = float('inf')
            for l in ['door', 'frame', 'arch']:
                cur_m = production_state[l].get('current_machine')
                cur_q = production_state[l].get('quantity') or 0
                m_list = get_machines_list(l)
                rem_mins = remaining_time(cur_m, cur_q, m_list)
                q_mins = get_queue_backlog(l)
                eff = get_line_efficiency(l)
                tot_mins = (rem_mins + q_mins) / (eff if eff > 0 else 1)
                if tot_mins < lowest_backlog:
                    lowest_backlog = tot_mins
                    best_line = l
            line = best_line
            
        order_id = data.get('order_id')
        if not order_id or str(order_id).strip() == "":
            order_id = f"JOB-{int(time.time() * 1000) % 1000000}"

        materials = data.get('materials', [])
        # For legacy compatibility, join material names
        material_summary = ", ".join([m.get('name', '') for m in materials if m.get('name')])

        job = {
            "order_id": order_id,
            "line": line,
            "quantity": int(data.get('quantity', 1)),
            "materials": materials,
            "material": material_summary, # Legacy summary
            "machine": data.get('machine', ''),
            "imported_at": datetime.now().isoformat(),
            "status": "QUEUED",
            # Persist analyzer output so the queue can display Timeline Advice.
            "decision": data.get('decision'),
            "start_days": data.get('start_days'),
            "finish_days": data.get('finish_days'),
        }
        

                
        # Save to MongoDB
        try:
            jobs_col.insert_one(job)
            load_job_queue() # Refresh global queue
        except Exception as e:
            print(f"❌ Error saving job to MongoDB: {e}")
                
        socketio.emit('jobs_imported', {"count": 1, "jobs": job_queue})

        if factory_config.get("auto_pull_next_job", False):
            run_lane_orchestration_tick()

        return jsonify({"success": True, "message": "Job added to queue", "job": {**job, "_id": str(job.get("_id", ""))} if "_id" in job else job}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/export', methods=['GET'])
def export_csv():
    """Export event data from MongoDB as CSV"""
    try:
        import io
        import csv
        from flask import send_file
        
        cursor = events_col.find({}, {"_id": 0})
        output = io.StringIO()
        writer = csv.writer(output)
        
        # Get headers from first document if exists
        first = events_col.find_one({}, {"_id": 0})
        if first:
            headers = list(first.keys())
            writer.writerow(headers)
            for doc in cursor:
                writer.writerow([doc.get(h, "") for h in headers])
        
        output.seek(0)
        return send_file(
            io.BytesIO(output.getvalue().encode()),
            as_attachment=True,
            download_name=f'batch_data_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv',
            mimetype='text/csv'
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/export', methods=['GET'])
def export_jobs():
    """Export job orders as CSV or Excel.

    Query params:
      - format: 'csv' (default) or 'xlsx'
      - scope:  'active' (default, current queue) or 'all' (includes finished jobs from DB)
    """
    global job_queue
    try:
        import io
        from flask import send_file

        fmt = (request.args.get('format', 'csv') or 'csv').lower()
        scope = (request.args.get('scope', 'active') or 'active').lower()

        if scope == 'all':
            rows = list(jobs_col.find({}, {"_id": 0}))
        else:
            rows = list(job_queue)

        if not rows:
            return jsonify({"error": "No jobs to export"}), 400

        # Normalize/flatten records for nicer spreadsheet output.
        normalized = []
        for j in rows:
            materials = j.get('materials') or []
            material_names = ", ".join([m.get('name', '') for m in materials if isinstance(m, dict) and m.get('name')]) or j.get('material', '')
            material_leads = ", ".join([
                str(m.get('lead_time')) for m in materials
                if isinstance(m, dict) and m.get('lead_time') is not None
            ])
            normalized.append({
                "Order ID": j.get('order_id', ''),
                "Production Line": j.get('line', ''),
                "Quantity": j.get('quantity', 0),
                "Materials": material_names,
                "Material Lead Times (days)": material_leads,
                "Status": j.get('status', ''),
                "Decision / Advice": j.get('decision', '') or '',
                "Start (days)": j.get('start_days', ''),
                "Finish (days)": j.get('finish_days', ''),
                "Imported At": j.get('imported_at', ''),
                "Machine": j.get('machine', ''),
            })

        df = pd.DataFrame(normalized)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")

        if fmt in ('xlsx', 'excel'):
            buf = io.BytesIO()
            with pd.ExcelWriter(buf, engine='openpyxl') as writer:
                df.to_excel(writer, index=False, sheet_name='Job Orders')
                # Auto-fit column widths.
                ws = writer.sheets['Job Orders']
                for idx, col in enumerate(df.columns, start=1):
                    max_len = max(
                        [len(str(col))] +
                        [len(str(v)) if v is not None else 0 for v in df[col].tolist()]
                    )
                    ws.column_dimensions[ws.cell(row=1, column=idx).column_letter].width = min(max_len + 2, 60)
            buf.seek(0)
            return send_file(
                buf,
                as_attachment=True,
                download_name=f'job_orders_{ts}.xlsx',
                mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
            )

        # Default to CSV.
        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)
        return send_file(
            buf,
            as_attachment=True,
            download_name=f'job_orders_{ts}.csv',
            mimetype='text/csv'
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/lane-completions', methods=['GET'])
def list_lane_completions():
    """Recent per-lane job finishes for the dashboard table and reports."""
    try:
        limit = min(500, max(1, int(request.args.get("limit", 100))))
        line_filter = (request.args.get("line") or "").strip().lower()
        filt = {}
        if line_filter and line_filter in all_production_lines():
            filt["line"] = line_filter
        rows = list(
            lane_completions_col.find(filt, {"_id": 0})
            .sort([("finished_at", -1)])
            .limit(limit)
        )
        return jsonify({"count": len(rows), "completions": rows})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/lane-completions/export', methods=['GET'])
def export_lane_completions():
    """Export lane completion log as CSV or Excel."""
    try:
        import io
        from flask import send_file

        fmt = (request.args.get("format", "xlsx") or "xlsx").lower()
        line_filter = (request.args.get("line") or "").strip().lower()
        filt = {}
        if line_filter and line_filter in all_production_lines():
            filt["line"] = line_filter
        rows = list(
            lane_completions_col.find(filt, {"_id": 0}).sort([("finished_at", -1)])
        )
        if not rows:
            return jsonify({"error": "No lane completions to export yet"}), 400

        normalized = []
        for r in rows:
            normalized.append({
                "Order ID": r.get("order_id", ""),
                "Lane": str(r.get("line", "")).upper(),
                "Role": r.get("role", ""),
                "Quantity": r.get("quantity", 0),
                "Quantity Done": r.get("quantity_done", 0),
                "Actual (mins)": r.get("actual_mins", 0),
                "Expected (mins)": r.get("expected_mins", 0),
                "Stages Done": r.get("stages_completed", 0),
                "Stages Total": r.get("stages_total", 0),
                "Started At": r.get("started_at", ""),
                "Finished At": r.get("finished_at", ""),
                "Completion": r.get("completion_reason", ""),
                "Job Status After": r.get("job_status_after", ""),
                "Materials": r.get("materials_summary", ""),
            })
        df = pd.DataFrame(normalized)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        if fmt in ("xlsx", "excel"):
            buf = io.BytesIO()
            with pd.ExcelWriter(buf, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name="Lane Completions")
            buf.seek(0)
            return send_file(
                buf,
                as_attachment=True,
                download_name=f"lane_completions_{ts}.xlsx",
                mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)
        return send_file(
            buf,
            as_attachment=True,
            download_name=f"lane_completions_{ts}.csv",
            mimetype="text/csv",
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def _lane_status_for_export(line, order_id, completions_by_order):
    """Floor status for unified export (mirrors dashboard lane chips)."""
    line = str(line).lower()
    oid = str(order_id or "")
    state = production_state.get(line, {})
    if str(state.get("order_id") or "") == oid:
        return str(state.get("status") or "RUNNING").upper()
    for c in completions_by_order.get(oid, []):
        if str(c.get("line") or "").lower() == line:
            return "FINISHED"
    return "IDLE"


def _derive_export_job_status(job, completions_by_order):
    oid = str(job.get("order_id") or "")
    base = str(job.get("status") or "QUEUED").upper()
    lane_states = [
        _lane_status_for_export(ln, oid, completions_by_order) for ln in all_production_lines()
    ]
    if base == "CANCELLED":
        return base
    if all(s == "FINISHED" for s in lane_states):
        return "FINISHED"
    if any(s == "PAUSED" for s in lane_states):
        return "PAUSED"
    if any(s == "RUNNING" for s in lane_states):
        return "RUNNING"
    if any(s == "READY" for s in lane_states):
        return "READY"
    if any(s == "FINISHED" for s in lane_states):
        return "IN PROGRESS"
    if base == "FINISHED":
        return "IN PROGRESS"
    return base or "QUEUED"


def get_completed_lanes_for_order(order_id):
    """Lanes that have a logged completion for this order."""
    oid = str(order_id or "")
    out = set()
    try:
        for c in lane_completions_col.find({"order_id": oid}, {"line": 1, "_id": 0}):
            ln = str(c.get("line") or "").lower()
            if ln:
                out.add(ln)
    except Exception as e:
        print(f"⚠️ get_completed_lanes_for_order: {e}")
    return out


def job_fully_complete_on_all_lanes(order_id):
    """True only when door, frame, and arch each have a completion log."""
    done = get_completed_lanes_for_order(order_id)
    return all(ln in done for ln in all_production_lines())


def lane_completed_for_order(line, order_id):
    """True when this order already finished on this lane (do not redeploy to step 1)."""
    if not order_id:
        return False
    return str(line).lower() in get_completed_lanes_for_order(order_id)


def ensure_partial_jobs_in_queue():
    """Put partially finished jobs back in the active queue for deploy to remaining lanes."""
    global job_queue
    try:
        by_oid = {}
        for c in lane_completions_col.find({}, {"order_id": 1, "line": 1, "_id": 0}):
            oid = str(c.get("order_id") or "")
            ln = str(c.get("line") or "").lower()
            if oid and ln:
                by_oid.setdefault(oid, set()).add(ln)
        for oid, lanes_done in by_oid.items():
            if len(lanes_done) >= len(all_production_lines()):
                continue
            if any(str(j.get("order_id")) == oid for j in job_queue):
                j = next(j for j in job_queue if str(j.get("order_id")) == oid)
                if str(j.get("status") or "").upper() == "FINISHED":
                    j["status"] = "QUEUED"
                    try:
                        jobs_col.update_one(
                            {"order_id": oid},
                            {"$set": {"status": "QUEUED"}},
                        )
                    except Exception:
                        pass
                continue
            job = jobs_col.find_one({"order_id": oid}, {"_id": 0})
            if not job:
                continue
            job["status"] = "QUEUED"
            job_queue.append(job)
            try:
                jobs_col.update_one(
                    {"order_id": oid},
                    {"$set": {"status": "QUEUED"}},
                )
            except Exception:
                pass
    except Exception as e:
        print(f"⚠️ ensure_partial_jobs_in_queue: {e}")


@app.route('/api/production-log/export', methods=['GET'])
def export_production_log():
    """Unified production table export (queue + lane completions, one row per job)."""
    global job_queue
    try:
        import io
        from flask import send_file

        load_job_queue()
        fmt = (request.args.get("format", "xlsx") or "xlsx").lower()
        completions = list(
            lane_completions_col.find({}, {"_id": 0}).sort([("finished_at", -1)])
        )
        completions_by_order = {}
        for c in completions:
            oid = str(c.get("order_id") or "")
            completions_by_order.setdefault(oid, []).append(c)

        by_oid = {}
        for j in job_queue:
            oid = str(j.get("order_id") or "")
            if oid:
                by_oid[oid] = dict(j)
        for oid, comps in completions_by_order.items():
            if oid not in by_oid and comps:
                c0 = comps[0]
                by_oid[oid] = {
                    "order_id": oid,
                    "quantity": c0.get("quantity"),
                    "quantity_done": c0.get("quantity_done"),
                    "imported_at": "",
                    "status": "FINISHED",
                }

        normalized = []
        for oid, job in by_oid.items():
            comps = completions_by_order.get(oid, [])
            last_fin = max((c.get("finished_at") or "") for c in comps) if comps else ""
            status = _derive_export_job_status(job, completions_by_order)
            row = {
                "Order ID": oid,
                "Status": status,
                "Quantity": job.get("quantity", 0),
                "Quantity Done": job.get("quantity_done", ""),
                "Door": _lane_status_for_export("door", oid, completions_by_order),
                "Frame": _lane_status_for_export("frame", oid, completions_by_order),
                "Arch": _lane_status_for_export("arch", oid, completions_by_order),
                "Imported At": job.get("imported_at", ""),
                "Last Finished At": last_fin,
            }
            normalized.append(row)

        if not normalized:
            return jsonify({"error": "No production jobs to export"}), 400

        df = pd.DataFrame(normalized)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        if fmt in ("xlsx", "excel"):
            buf = io.BytesIO()
            with pd.ExcelWriter(buf, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name="Production Log")
            buf.seek(0)
            return send_file(
                buf,
                as_attachment=True,
                download_name=f"production_log_{ts}.xlsx",
                mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)
        return send_file(
            buf,
            as_attachment=True,
            download_name=f"production_log_{ts}.csv",
            mimetype="text/csv",
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def _quarter_bounds(year: int, quarter: int):
    """Return (start_dt, end_dt_exclusive) for a calendar quarter."""
    if quarter < 1 or quarter > 4:
        raise ValueError("Quarter must be 1-4")
    start_month = (quarter - 1) * 3 + 1
    start = datetime(year, start_month, 1)
    if quarter == 4:
        end = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, start_month + 3, 1)
    return start, end


@app.route('/api/reports/quarterly', methods=['GET'])
def export_quarterly_report():
    """Export a quarterly factory report as CSV (zip) or Excel (multi-sheet).

    Query params:
      - year:    e.g. 2026 (defaults to current year)
      - quarter: 1-4      (defaults to current quarter)
      - format:  'xlsx' (default) or 'csv'
    """
    try:
        import io
        from flask import send_file

        now = datetime.now()
        year = int(request.args.get('year', now.year))
        quarter = int(request.args.get('quarter', (now.month - 1) // 3 + 1))
        fmt = (request.args.get('format', 'xlsx') or 'xlsx').lower()

        start_dt, end_dt = _quarter_bounds(year, quarter)
        start_iso = start_dt.isoformat()
        end_iso = end_dt.isoformat()

        # --- 1. Jobs in this quarter (by imported_at) ---
        job_docs = list(jobs_col.find(
            {"imported_at": {"$gte": start_iso, "$lt": end_iso}},
            {"_id": 0}
        ))
        jobs_rows = []
        for j in job_docs:
            mats = j.get('materials') or []
            mat_names = ", ".join([m.get('name', '') for m in mats if isinstance(m, dict) and m.get('name')]) or j.get('material', '')
            jobs_rows.append({
                "Order ID": j.get('order_id', ''),
                "Line": j.get('line', ''),
                "Quantity": j.get('quantity', 0),
                "Materials": mat_names,
                "Status": j.get('status', ''),
                "Decision": j.get('decision', '') or '',
                "Start (days)": j.get('start_days', ''),
                "Finish (days)": j.get('finish_days', ''),
                "Imported At": j.get('imported_at', ''),
            })
        jobs_df = pd.DataFrame(jobs_rows)

        # --- 2. Events / production activity in this quarter ---
        event_docs = list(events_col.find(
            {"timestamp": {"$gte": start_iso, "$lt": end_iso}},
            {"_id": 0}
        ).sort([("timestamp", pymongo.ASCENDING)]))
        events_df = pd.DataFrame(event_docs)

        # --- 3. Completed batches in this quarter ---
        completed = [d for d in event_docs if d.get('event') == 'END']
        batches_rows = []
        for d in completed:
            batches_rows.append({
                "Batch ID": d.get('batch_id', ''),
                "Line": d.get('line', ''),
                "Timestamp": d.get('timestamp', ''),
                "Duration (s)": int(float(d.get('batch_duration_s') or 0)),
                "Duration": d.get('batch_duration_formatted', ''),
                "Active Runtime (s)": int(float(d.get('active_runtime_s') or 0)),
                "Efficiency (%)": float(d.get('efficiency_percent') or 0),
                "Production Rate (/hr)": float(d.get('production_rate_per_hour') or 0),
                "Pause Count": int(float(d.get('pause_count') or 0)),
            })
        batches_df = pd.DataFrame(batches_rows)

        # --- 3b. Per-lane job completions in this quarter ---
        completion_docs = list(lane_completions_col.find(
            {"finished_at": {"$gte": start_iso, "$lt": end_iso}},
            {"_id": 0},
        ).sort([("finished_at", pymongo.ASCENDING)]))
        lane_completion_rows = []
        for r in completion_docs:
            lane_completion_rows.append({
                "Order ID": r.get("order_id", ""),
                "Lane": str(r.get("line", "")).upper(),
                "Role": r.get("role", ""),
                "Quantity": r.get("quantity", 0),
                "Quantity Done": r.get("quantity_done", 0),
                "Actual (mins)": r.get("actual_mins", 0),
                "Expected (mins)": r.get("expected_mins", 0),
                "Stages Done": r.get("stages_completed", 0),
                "Stages Total": r.get("stages_total", 0),
                "Started At": r.get("started_at", ""),
                "Finished At": r.get("finished_at", ""),
                "Completion": r.get("completion_reason", ""),
                "Job Status After": r.get("job_status_after", ""),
            })
        lane_completions_df = pd.DataFrame(lane_completion_rows)

        # --- 4. Summary aggregates ---
        total_jobs = len(jobs_rows)
        finished_jobs = sum(1 for r in jobs_rows if (r.get('Status') or '').upper() == 'FINISHED')
        queued_jobs = sum(1 for r in jobs_rows if (r.get('Status') or '').upper() == 'QUEUED')
        total_units = sum(int(r.get('Quantity') or 0) for r in jobs_rows)
        total_batches = len(batches_rows)
        avg_efficiency = round(sum(r['Efficiency (%)'] for r in batches_rows) / total_batches, 2) if total_batches else 0
        total_runtime_s = sum(r['Duration (s)'] for r in batches_rows)
        total_pauses = sum(r['Pause Count'] for r in batches_rows)

        summary_df = pd.DataFrame([
            {"Metric": "Quarter", "Value": f"Q{quarter} {year}"},
            {"Metric": "Period Start", "Value": start_dt.strftime("%Y-%m-%d")},
            {"Metric": "Period End", "Value": (end_dt - timedelta(days=1)).strftime("%Y-%m-%d")},
            {"Metric": "Total Job Orders", "Value": total_jobs},
            {"Metric": "Finished Jobs", "Value": finished_jobs},
            {"Metric": "Queued Jobs", "Value": queued_jobs},
            {"Metric": "Total Units Planned", "Value": total_units},
            {"Metric": "Total Completed Batches", "Value": total_batches},
            {"Metric": "Lane Completions Logged", "Value": len(lane_completion_rows)},
            {"Metric": "Average Efficiency (%)", "Value": avg_efficiency},
            {"Metric": "Total Active Runtime (s)", "Value": total_runtime_s},
            {"Metric": "Total Pauses", "Value": total_pauses},
            {"Metric": "Generated At", "Value": datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
        ])

        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        base_name = f"quarterly_report_Q{quarter}_{year}_{ts}"

        if fmt == 'csv':
            # CSV format: zip multiple files together.
            import zipfile
            zbuf = io.BytesIO()
            with zipfile.ZipFile(zbuf, 'w', zipfile.ZIP_DEFLATED) as zf:
                def _add(df_, name):
                    sbuf = io.StringIO()
                    if df_ is not None and not df_.empty:
                        df_.to_csv(sbuf, index=False)
                    else:
                        sbuf.write("(no data)\n")
                    zf.writestr(f"{name}.csv", sbuf.getvalue())
                _add(summary_df, "summary")
                _add(jobs_df, "jobs")
                _add(batches_df, "batches")
                _add(lane_completions_df, "lane_completions")
                _add(events_df, "events")
            zbuf.seek(0)
            return send_file(
                zbuf,
                as_attachment=True,
                download_name=f'{base_name}.zip',
                mimetype='application/zip'
            )

        # Default: single multi-sheet Excel workbook.
        buf = io.BytesIO()
        with pd.ExcelWriter(buf, engine='openpyxl') as writer:
            summary_df.to_excel(writer, index=False, sheet_name='Summary')
            (jobs_df if not jobs_df.empty else pd.DataFrame([{"info": "No jobs this quarter"}])).to_excel(
                writer, index=False, sheet_name='Job Orders'
            )
            (batches_df if not batches_df.empty else pd.DataFrame([{"info": "No completed batches this quarter"}])).to_excel(
                writer, index=False, sheet_name='Completed Batches'
            )
            (lane_completions_df if not lane_completions_df.empty else pd.DataFrame([{"info": "No lane completions this quarter"}])).to_excel(
                writer, index=False, sheet_name='Lane Completions'
            )
            (events_df if not events_df.empty else pd.DataFrame([{"info": "No events this quarter"}])).to_excel(
                writer, index=False, sheet_name='Events'
            )
            for sheet_name, df_ in [
                ('Summary', summary_df),
                ('Job Orders', jobs_df),
                ('Completed Batches', batches_df),
                ('Lane Completions', lane_completions_df),
                ('Events', events_df),
            ]:
                if df_ is None or df_.empty:
                    continue
                ws = writer.sheets[sheet_name]
                for idx, col in enumerate(df_.columns, start=1):
                    try:
                        max_len = max(
                            [len(str(col))] +
                            [len(str(v)) if v is not None else 0 for v in df_[col].tolist()]
                        )
                        ws.column_dimensions[ws.cell(row=1, column=idx).column_letter].width = min(max_len + 2, 60)
                    except Exception:
                        pass

        buf.seek(0)
        return send_file(
            buf,
            as_attachment=True,
            download_name=f'{base_name}.xlsx',
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )
    except ValueError as ve:
        return jsonify({"error": str(ve)}), 400
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/template', methods=['GET'])
def download_template():
    """Generate and return a sample CSV template for bulk job imports"""
    try:
        import io
        import pandas as pd
        from flask import send_file
        
        # Create a sample dataframe
        data = {
            'Order ID': ['JOB-001', 'JOB-002'],
            'Production Line': ['door', 'frame'],
            'Quantity': [25, 50],
            'Material': ['Solid chipboard 38mm', 'Softwood 45mm'],
            'Lead Time': [14, 7]
        }
        df = pd.DataFrame(data)
        
        # Save to buffer
        buf = io.BytesIO()
        df.to_csv(buf, index=False)
        buf.seek(0)
        
        return send_file(
            buf,
            as_attachment=True,
            download_name='ai_job_template.csv',
            mimetype='text/csv'
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/recent', methods=['GET'])
def get_recent():
    """Get recent activity from MongoDB"""
    try:
        limit = int(request.args.get('limit', 50))
        cursor = events_col.find({}, {"_id": 0}).sort([("timestamp", pymongo.DESCENDING)]).limit(limit)
        data = list(cursor)
        return jsonify({"data": data, "count": len(data)}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/trends', methods=['GET'])
def get_trends():
    """Get trends from MongoDB"""
    try:
        cursor = events_col.find({"event": "END"}, {"_id": 0})
        trends = []
        for doc in cursor:
            trends.append({
                'date': doc.get('timestamp', '').split('T')[0],
                'batch_id': doc.get('batch_id'),
                'efficiency': float(doc.get('efficiency_percent', 0) or 0),
                'production_rate': float(doc.get('production_rate_per_hour', 0) or 0),
                'duration': int(doc.get('batch_duration_s', 0) or 0)
            })
        return jsonify({"trends": trends, "count": len(trends)}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/delete', methods=['POST'])
def delete_job():
    """Remove a job from the queue"""
    global job_queue
    try:
        data = request.json
        order_id = data.get('order_id')
        if not order_id:
            return jsonify({"error": "Order ID required"}), 400
            
        res = jobs_col.delete_one({"order_id": str(order_id)})
        load_job_queue()

        cleared = []
        for ln in list(production_state.keys()):
            if str(production_state[ln].get("order_id") or "") == str(order_id):
                production_state[ln].update(
                    {
                        "order_id": None,
                        "quantity": 0,
                        "materials": [],
                        "material": "",
                        "lead_time": None,
                        "current_machine": None,
                        "current_machine_index": 0,
                        "status": "STOPPED",
                        "start_time": None,
                    }
                )
                cleared.append(ln)

        if cleared:
            save_production_state()
            for ln in cleared:
                socketio.emit(
                    "line_update",
                    {
                        "line": ln,
                        "status": "STOPPED",
                        "state": {
                            **production_state[ln],
                            "all_machines": get_all_machines(ln),
                        },
                        "timestamp": datetime.now().isoformat(),
                    },
                )

        if res.deleted_count > 0:
            socketio.emit('jobs_imported', {"count": 1, "jobs": job_queue})
            return jsonify({"success": True, "message": f"Job {order_id} removed"}), 200
        else:
            return jsonify({"error": "Job not found"}), 404
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/edit', methods=['POST'])
def edit_job():
    """Modify a job in the queue"""
    global job_queue
    try:
        data = request.json
        order_id = data.get('order_id')
        if not order_id:
            return jsonify({"error": "Order ID required"}), 400
            
        update_fields = {}
        if 'quantity' in data: update_fields['quantity'] = int(data['quantity'])
        if 'material' in data: update_fields['material'] = data['material']
        if 'lead_time' in data: update_fields['lead_time'] = data['lead_time']
        if 'line' in data: update_fields['line'] = data['line']
        
        res = jobs_col.update_one({"order_id": str(order_id)}, {"$set": update_fields})
        
        if res.matched_count > 0:
            load_job_queue()
            socketio.emit('jobs_imported', {"count": 1, "jobs": job_queue})
            return jsonify({"success": True, "message": "Job updated"}), 200
        else:
            return jsonify({"error": "Job not found"}), 404
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/update-status', methods=['POST'])
def update_job_status():
    """Manually update a job's status in the queue"""
    global job_queue
    try:
        data = request.json
        order_id = data.get('order_id')
        new_status = data.get('status', 'QUEUED').upper()
        
        for job in job_queue:
            if str(job.get('order_id')) == str(order_id):
                job['status'] = new_status
                break
        
        res = jobs_col.update_one({"order_id": str(order_id)}, {"$set": {"status": new_status}})
        
        if res.matched_count > 0:
            load_job_queue()
            socketio.emit('jobs_imported', {"count": 0, "jobs": job_queue})
            return jsonify({"success": True}), 200
        else:
            return jsonify({"error": "Job not found"}), 404
    except Exception as e:
        return jsonify({"error": str(e)}), 500

def can_deploy_job_to_line(job, line_name):
    """Whether this queue row may be assigned to line_name (parallel lanes allow READY on another line)."""
    st = str(job.get("status") or "QUEUED").strip().upper()
    if is_job_on_line(job, line_name):
        return False
    if st in ("FINISHED", "CANCELLED"):
        return False
    if not parallel_lanes_enabled():
        if st not in ("QUEUED", "READY"):
            return False
        if st == "QUEUED":
            return (not job.get("line")) or (str(job.get("line")) == str(line_name))
        return True
    # Parallel: any non-finished job can attach to another lane if not already on this lane
    return True

def complete_job_on_line(line):
    global production_state, job_queue
    state = production_state[line]
    order_id = state.get('order_id')
    
    if not order_id:
        return

    if not state.get('line_timing'):
        finalize_line_stop(line)

    timing = state.get("line_timing") or build_line_timing_summary(line, state)
    machines = get_machines_list(line)
    last_idx = max(0, len(machines) - 1) if machines else 0
    cur_idx = int(state.get("current_machine_index") or 0)
    reason = "pipeline_complete" if cur_idx >= last_idx else "manual_end"
    record_lane_completion(
        line, order_id, state, timing=timing, role="lead", reason=reason
    )

    print(f"🏁 Completing job {order_id} on line {line}")

    if parallel_lanes_enabled():
        peers = other_lines_holding_order(order_id, line)
        job = next((j for j in job_queue if str(j.get("order_id")) == str(order_id)), None)

        clear_active_job_from_lane(line, status="STOPPED")

        if job:
            active = [x for x in job_active_lines(job) if str(x) != str(line)]
            job["active_lines"] = active
            if peers:
                agg = strongest_job_status_from_lines(peers)
                job["status"] = agg
                try:
                    jobs_col.update_one(
                        {"order_id": str(order_id)},
                        {"$set": {"active_lines": active, "status": agg}},
                    )
                except Exception as e:
                    print(f"⚠️ parallel complete job update: {e}")
            elif job_fully_complete_on_all_lanes(order_id):
                job["status"] = "FINISHED"
                try:
                    jobs_col.update_one(
                        {"order_id": str(order_id)},
                        {"$set": {"active_lines": active, "status": "FINISHED"}},
                    )
                except Exception as e:
                    print(f"⚠️ parallel finish job: {e}")
            else:
                job["status"] = "QUEUED"
                try:
                    jobs_col.update_one(
                        {"order_id": str(order_id)},
                        {"$set": {"active_lines": active, "status": "QUEUED"}},
                    )
                except Exception as e:
                    print(f"⚠️ partial lane complete re-queue: {e}")

        if get_parallel_jobs(line):
            promote_stage0_to_primary(line, sync_client=True)
            try_start_stage0_from_lane_queue(line, sync_client=True)
            try_start_queued_parallel_stage(line, sync_client=True)
        else:
            advance_lane_after_job_done(
                line, sync_client=True, exclude_order_id=order_id
            )

        for pl in peers:
            socketio.emit(
                "line_update",
                {
                    "line": pl,
                    "status": production_state[pl]["status"],
                    "state": {
                        **production_state[pl],
                        "all_machines": get_all_machines(pl),
                    },
                    "timestamp": datetime.now().isoformat(),
                },
            )
        socketio.emit("jobs_imported", {"jobs": job_queue})
    else:
        next_l = get_next_line(line)
        if next_l:
            if production_state[next_l]['status'] in ['STOPPED', 'FINISHED']:
                print(f"🚀 Auto-Flow: Moving job {order_id} from {line} to {next_l}")
                next_machines = get_machines_list(next_l)
                next_total_mins = sum(m[1] for m in next_machines) * state.get('quantity', 1)

                production_state[next_l].update({
                    'order_id': order_id,
                    'quantity': state.get('quantity', 1),
                    'materials': state.get('materials', []),
                    'material': state.get('material', ''),
                    'status': 'READY',
                    'current_machine': get_all_machines(next_l)[0] if next_machines else "",
                    'current_machine_index': 0,
                    'lead_time': f"{next_total_mins} mins"
                })
                socketio.emit('line_update', {
                    'line': next_l,
                    'status': 'READY',
                    'state': {**production_state[next_l], 'all_machines': get_all_machines(next_l)},
                    'timestamp': datetime.now().isoformat()
                })
                for job in job_queue:
                    if job['order_id'] == order_id:
                        job['line'] = next_l
                        job['status'] = 'READY'
                        break
            else:
                print(f"⏸️ Next line {next_l} is busy. Queuing job {order_id} for {next_l}.")
                for job in job_queue:
                    if job['order_id'] == order_id:
                        job['line'] = next_l
                        job['status'] = 'QUEUED'
                        break
                socketio.emit('jobs_imported', {"jobs": job_queue})
        else:
            for job in job_queue:
                if job['order_id'] == order_id:
                    job["status"] = "FINISHED"
                    break

        clear_active_job_from_lane(line, status="STOPPED")
        load_job_queue()
        advance_lane_after_job_done(
            line, sync_client=sync_client, exclude_order_id=order_id
        )

    load_job_queue()
    try_auto_pull_all_idle_lanes(
        exclude_line=line, exclude_order_ids={str(order_id)}
    )

    save_production_state()
    save_job_queue()
    state = production_state[line]
    socketio.emit('line_update', {
        'line': line,
        'status': state['status'],
        'state': build_line_state_for_client(line),
        'timestamp': datetime.now().isoformat()
    })

def release_ready_line_for_deploy(line):
    """
    READY = job staged on the line but production not started. If the user deploys
    again (or the UI shows an empty queue while Mongo still has READY), free the
    line: put the staged job back to QUEUED and reset to STOPPED. Only RUNNING
    and PAUSED are treated as truly busy after this.
    """
    global production_state, job_queue
    if line not in production_state:
        return
    st = production_state[line]
    if st.get("status") != "READY":
        return

    oid = st.get("order_id")
    job = None
    if oid:
        job = next((j for j in job_queue if str(j.get("order_id")) == str(oid)), None)

    others = other_lines_holding_order(oid, line) if oid else []

    if oid and job:
        active = [x for x in job_active_lines(job) if str(x) != str(line)]
        job["active_lines"] = active
        if others:
            agg = strongest_job_status_from_lines(others)
            job["status"] = agg
            try:
                jobs_col.update_one(
                    {"order_id": str(oid)},
                    {"$set": {"active_lines": active, "status": agg}},
                )
            except Exception as e:
                print(f"⚠️ release_ready persist (parallel): {e}")
        else:
            job["status"] = "QUEUED"
            try:
                jobs_col.update_one(
                    {"order_id": str(oid)},
                    {"$set": {"status": "QUEUED", "active_lines": active}},
                )
            except Exception as e:
                print(f"⚠️ Could not persist re-queue for job {oid}: {e}")
    elif oid and not job:
        print(
            f"⚠️ Line {line} was READY with order {oid} but job not in memory queue; clearing line."
        )

    clear_active_job_from_lane(line, status="STOPPED")

    save_production_state()
    st = production_state[line]
    socketio.emit(
        "line_update",
        {
            "line": line,
            "status": "STOPPED",
            "state": {**st, "all_machines": get_all_machines(line)},
            "timestamp": datetime.now().isoformat(),
        },
    )
    socketio.emit("jobs_imported", {"count": 0, "jobs": enrich_jobs_for_client(job_queue)})


def stage_job_on_lane(line, order_id=None, sync_client=False, exclude_order_ids=None, force_target_lane=False):
    """
    Assign one queue job to a lane.
    Idle lane -> READY at first machine. Busy lane -> lane_queue (or stage-0 auto-start).
    force_target_lane: when True, never redirect to a different lane (used for deploy-all fan-out).
    """
    line = str(line).lower()
    load_job_queue()
    job = None
    if order_id:
        job = next((j for j in job_queue if str(j.get("order_id")) == str(order_id)), None)
        if not job:
            return False, "Job not found in queue"
    else:
        job = pick_next_job_for_line(line, exclude_order_ids=exclude_order_ids)
    if not job:
        return False, "No jobs available in queue for this lane"
    oid = str(job.get("order_id"))
    if lane_completed_for_order(line, oid):
        return False, f"Job {oid} already finished on {line}"
    if is_job_active_on_line(job, line):
        return False, f"Job {oid} is already active on line {line}"
    if job_queued_on_lane(line, oid):
        entry = build_lane_queue_entry(line, oid)
        fm = entry.get("first_machine") or "step 1"
        reconcile_lane_parallel_jobs(line, try_promote=True)
        if get_stage0_job(line) and str(get_stage0_job(line).get("order_id") or "") == oid:
            return True, f"Job {oid} already running at Scale Saw on {line} (parallel)"
        if auto_start_deployed_jobs_enabled():
            ok, start_msg = try_start_stage0_from_lane_queue(line, sync_client=sync_client)
            if ok:
                return True, start_msg
        return True, f"Job {oid} already queued on {line} (step 1: {fm})"
    if line_is_busy_for_deploy(line):
        if not force_target_lane:
            alts = preferred_idle_lanes_for_job(job, exclude_line=line)
            if alts:
                alt = alts[0]
                ok, msg = do_deploy_job(
                    alt,
                    order_id=oid,
                    sync_client=sync_client,
                    exclude_order_ids=exclude_order_ids,
                )
                if ok:
                    return True, f"Job {oid} started on {alt} (parallel; {line} busy)"
                return ok, msg
        return enqueue_job_for_lane(line, oid, sync_client=sync_client)
    return do_deploy_job(
        line,
        order_id=oid,
        sync_client=sync_client,
        exclude_order_ids=exclude_order_ids,
    )


def do_deploy_job(line, order_id=None, sync_client=True, exclude_order_ids=None):
    global job_queue, pending_commands, production_state

    release_ready_line_for_deploy(line)

    job = None
    if order_id:
        job = next((j for j in job_queue if str(j.get('order_id')) == str(order_id)), None)
        if not job:
            return False, "Job not found in queue"
        if lane_completed_for_order(line, order_id):
            return False, f"Job {order_id} already finished on {line} (use another lane)"
        if is_job_active_on_line(job, line):
            return False, f"Job {order_id} is already active on line {line}"
        stj = str(job.get("status") or "QUEUED").strip().upper()
        if parallel_lanes_enabled():
            if stj in ("FINISHED", "CANCELLED"):
                return False, f"Job {order_id} cannot be deployed (status {stj})"
        else:
            if stj not in ("QUEUED", "READY", "RUNNING", "PAUSED"):
                return False, f"Job {order_id} is not available (status {stj})"
    else:
        job = pick_next_job_for_line(line, exclude_order_ids=exclude_order_ids)
        if not job and not parallel_lanes_enabled():
            job = next(
                (
                    j
                    for j in job_queue
                    if j.get("status") == "QUEUED"
                    and (not j.get("line") or j.get("line") == line)
                ),
                None,
            )

    if not job:
        return False, "No jobs available in queue for this lane"

    if line_is_busy_for_deploy(line):
        return enqueue_job_for_lane(line, job["order_id"], sync_client=sync_client)

    max_lead = 0
    for m in job.get('materials', []):
        m_name = m.get('name', '')
        m_lead = m.get('lead_time')
        curr_lead = 0
        if m_lead:
            try: curr_lead = int(m_lead)
            except: pass
        elif m_name:
            config_materials = factory_config.get('materials', {})
            for km, l in config_materials.items():
                if km.lower() in m_name.lower() or m_name.lower() in km.lower():
                    curr_lead = max(curr_lead, l)
        max_lead = max(max_lead, curr_lead)

    machines = get_machines_list(line)
    mins_per_unit = sum(m[1] for m in machines)
    total_mins = mins_per_unit * job.get('quantity', 1)
    
    production_state[line]['order_id'] = job['order_id']
    production_state[line]['quantity'] = job.get('quantity', 1)
    production_state[line]['quantity_done'] = int(job.get('quantity_done') or 0)
    production_state[line]['materials'] = job.get('materials', [])
    production_state[line]['material'] = job.get('material', '')
    production_state[line]['lead_time'] = f"{total_mins} mins"
    production_state[line]['status'] = 'READY'
    production_state[line]['run_started_at'] = None
    production_state[line]['start_time'] = None
    production_state[line]['stage_history'] = []
    production_state[line]['line_timing'] = build_line_timing_summary(line, production_state[line], job)
    if machines:
        production_state[line]['current_machine'] = machines[0][0]
        production_state[line]['current_machine_index'] = 0
    update_job_lane_progress(
        job['order_id'],
        line,
        production_state[line]['line_timing'],
        stopped=False,
        emit=sync_client,
        recompute_timeline=sync_client,
    )

    job['status'] = 'READY'
    if not job.get("line"):
        job["line"] = line
    active = list(job.get("active_lines") or [])
    if str(line) not in [str(x) for x in active]:
        active.append(line)
    job["active_lines"] = active

    try:
        jobs_col.update_one(
            {"order_id": str(job["order_id"])},
            {"$set": {"active_lines": active, "line": line, "status": "READY"}},
        )
    except Exception as e:
        print(f"⚠️ deploy job mongo update: {e}")

    save_job_queue()
    save_production_state()

    started_msg = ""
    if auto_start_deployed_jobs_enabled():
        ok, _start_msg = do_apply_dashboard_command(line, "START", sync_client=sync_client)
        if ok:
            started_msg = " and started"

    if sync_client:
        socketio.emit('line_update', {
            'line': line,
            'status': production_state[line]['status'],
            'state': {**production_state[line], 'all_machines': get_all_machines(line)},
            'timestamp': datetime.now().isoformat()
        })
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )
    return True, f"Job {job['order_id']} deployed to {line}{started_msg}"


@app.route('/api/lines/clear', methods=['POST'])
def clear_lanes():
    """Hard-reset selected lanes to idle (does not delete queue jobs)."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/clear lanes={lanes} body={body!r}")
    results = []
    any_ok = False
    try:
        for line in lanes:
            had = production_state[line].get("order_id")
            requeue_lane_queue_jobs(line)
            detach_job_from_line(line, requeue_if_orphan=True)
            production_state[line]["lane_queue"] = []
            results.append({
                "line": line,
                "success": True,
                "message": f"Cleared{f' (was {had})' if had else ''}",
            })
            any_ok = True
        save_production_state()
        save_job_queue()
        finish_bulk_lane_action("clear")
        socketio.emit(
            "jobs_imported",
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )
        lane_log(f"clear lanes HTTP 200 in {time.time() - t0:.2f}s")
        return jsonify({"success": any_ok, "results": results}), 200
    except Exception as e:
        lane_log(f"clear lanes ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


def _bulk_deploy_idle_lanes(lanes, sync_client=False):
    """
    Deploy the next queue job onto every selected lane (parallel fan-out).
    Idle lanes start immediately; busy lanes queue / parallel stage-0 auto-start.
    """
    load_job_queue()
    lanes = [str(l).lower() for l in lanes if str(l).lower() in production_state]
    assigned = set()
    if not lanes:
        return [], assigned, False

    if parallel_lanes_enabled():
        job = pick_next_job_for_bulk_all_lanes(lanes, exclude_order_ids=assigned)
        if not job:
            results = [{
                "line": ln,
                "success": False,
                "message": "No jobs available to assign to all selected lanes",
                "skipped": True,
            } for ln in lanes]
            return results, assigned, False
        oid = str(job.get("order_id"))
        lane_log(f"  deploy-all fan-out {oid} -> {lanes}")
        results, any_ok = stage_job_to_lanes(oid, lanes, sync_client=sync_client, force_target_lane=True)
        if any_ok:
            assigned.add(oid)
        return results, assigned, any_ok

    assigned |= order_ids_in_lane_queues()
    results = []
    any_ok = False
    for line in lanes:
        st_before = production_state.get(line, {}).get("status")
        lane_log(f"  deploy {line} (status={st_before}) …")
        job = pick_next_job_for_line(line, exclude_order_ids=assigned)
        if not job:
            results.append({
                "line": line,
                "success": False,
                "message": "No jobs available in queue for this lane",
                "skipped": True,
            })
            lane_log(f"  deploy {line} no job available")
            continue
        success, msg = stage_job_on_lane(
            line,
            order_id=job.get("order_id"),
            sync_client=sync_client,
            exclude_order_ids=assigned,
        )
        results.append({
            "line": line,
            "success": success,
            "message": msg,
            "order_id": job.get("order_id"),
        })
        lane_log(f"  deploy {line} -> success={success} msg={msg}")
        if success:
            any_ok = True
            jid = job.get("order_id")
            if jid:
                assigned.add(str(jid))
    return results, assigned, any_ok


@app.route('/api/lines/deploy-all', methods=['POST'])
def deploy_all_lines():
    """Deploy the next queue job to every selected lane (same job on door, frame, arch)."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(
        f"POST /api/lines/deploy-all lanes={lanes} "
        f"content_type={request.content_type!r} body={body!r} queue_jobs={len(job_queue)}"
    )
    try:
        order_id = body.get("order_id")
        if order_id and parallel_lanes_enabled():
            lane_log(f"  deploy-all explicit order_id={order_id} -> {lanes}")
            results, any_ok = stage_job_to_lanes(order_id, lanes, sync_client=False)
            assigned = [str(order_id)] if any_ok else []
        else:
            results, assigned, any_ok = _bulk_deploy_idle_lanes(lanes, sync_client=False)
        auto_start_deployed_lanes(lanes, sync_client=False)
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("deploy-all")
        status = 200 if any_ok else 400
        lane_log(
            f"deploy-all responding HTTP {status} in {time.time() - t0:.2f}s "
            f"any_ok={any_ok} assigned={list(assigned)} results={results}"
        )
        return jsonify({"success": any_ok, "results": results, "assigned_orders": list(assigned)}), status
    except Exception as e:
        lane_log(f"deploy-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": []}), 500


@app.route('/api/lines/deploy-start-all', methods=['POST'])
def deploy_start_all_lines():
    """Deploy next job per idle lane, then START every READY lane in the selection."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/deploy-start-all lanes={lanes} body={body!r}")
    deploy_results = []
    start_results = []
    any_ok = False
    try:
        deploy_results, assigned, deploy_ok = _bulk_deploy_idle_lanes(lanes, sync_client=False)
        any_ok = deploy_ok
        arduino_updated = update_arduino_code()
        for line, msg in auto_start_deployed_lanes(lanes, sync_client=False):
            start_results.append({
                "line": line,
                "success": True,
                "message": msg,
                "order_id": production_state[line].get("order_id"),
            })
            any_ok = True
        for line in lanes:
            if any(r.get("line") == line for r in start_results):
                continue
            st = production_state[line].get("status")
            start_results.append({
                "line": line,
                "success": False,
                "message": f"Skipped ({st or 'idle'})",
                "order_id": production_state[line].get("order_id"),
            })
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("deploy-start-all")
        status = 200 if any_ok else 400
        lane_log(
            f"deploy-start-all HTTP {status} in {time.time() - t0:.2f}s "
            f"deploy_ok={deploy_ok} assigned={list(assigned)}"
        )
        return jsonify({
            "success": any_ok,
            "deploy_results": deploy_results,
            "start_results": start_results,
            "assigned_orders": list(assigned),
            "arduino_updated": arduino_updated,
            "machine_config": build_machine_config_payload(),
        }), status
    except Exception as e:
        lane_log(f"deploy-start-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({
            "success": False,
            "error": str(e),
            "deploy_results": deploy_results,
            "start_results": start_results,
        }), 500


@app.route('/api/lines/start-all', methods=['POST'])
def start_all_lines():
    """START on selected READY lanes only."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/start-all lanes={lanes} body={body!r}")
    arduino_updated = update_arduino_code()
    if arduino_updated:
        lane_log("start-all: batch.ino synced with server IP / WiFi / machine name")
    results = []
    any_ok = False
    try:
        for line in lanes:
            st = production_state[line].get("status")
            if st == "READY":
                success, msg = do_apply_dashboard_command(line, "START", sync_client=False)
            else:
                success, msg = False, f"Skipped ({st or 'idle'})"
            results.append({"line": line, "success": success, "message": msg})
            lane_log(f"  start {line} (status={st}) -> success={success} msg={msg}")
            if success:
                any_ok = True
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("start-all")
        status = 200 if any_ok else 400
        lane_log(f"start-all HTTP {status} in {time.time() - t0:.2f}s any_ok={any_ok}")
        return jsonify({
            "success": any_ok,
            "results": results,
            "arduino_updated": arduino_updated,
            "machine_config": build_machine_config_payload(),
        }), status
    except Exception as e:
        lane_log(f"start-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


@app.route('/api/lines/resume-all', methods=['POST'])
def resume_all_lines():
    """Resume selected PAUSED lanes only."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/resume-all lanes={lanes} body={body!r}")
    results = []
    any_ok = False
    try:
        for line in lanes:
            st = production_state[line].get("status")
            if st == "PAUSED":
                success, msg = do_apply_dashboard_command(line, "RESUME", sync_client=False)
            else:
                success, msg = False, f"Skipped ({st or 'idle'})"
            results.append({"line": line, "success": success, "message": msg})
            lane_log(f"  resume {line} (status={st}) -> success={success} msg={msg}")
            if success:
                any_ok = True
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("resume-all")
        status = 200 if any_ok else 400
        lane_log(f"resume-all HTTP {status} in {time.time() - t0:.2f}s any_ok={any_ok}")
        return jsonify({"success": any_ok, "results": results}), status
    except Exception as e:
        lane_log(f"resume-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


@app.route('/api/lines/pause-all', methods=['POST'])
def pause_all_lines():
    """Pause selected RUNNING lanes only."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/pause-all lanes={lanes} body={body!r}")
    results = []
    any_ok = False
    try:
        for line in lanes:
            st = production_state[line].get("status")
            if st == "RUNNING":
                success, msg = do_apply_dashboard_command(line, "PAUSE", sync_client=False)
            else:
                success, msg = False, f"Skipped ({st or 'idle'})"
            results.append({"line": line, "success": success, "message": msg})
            lane_log(f"  pause {line} (status={st}) -> success={success} msg={msg}")
            if success:
                any_ok = True
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("pause-all")
        status = 200 if any_ok else 400
        lane_log(f"pause-all HTTP {status} in {time.time() - t0:.2f}s any_ok={any_ok}")
        return jsonify({"success": any_ok, "results": results}), status
    except Exception as e:
        lane_log(f"pause-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


@app.route('/api/lines/end-all', methods=['POST'])
def end_all_lines():
    """End selected active lanes (RUNNING/PAUSED/READY)."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/end-all lanes={lanes} body={body!r}")
    results = []
    any_ok = False
    try:
        for line in lanes:
            st = production_state[line].get("status")
            if st in ("RUNNING", "PAUSED", "READY"):
                success, msg = do_apply_dashboard_command(line, "END", sync_client=False)
            else:
                success, msg = False, f"Skipped ({st or 'idle'})"
            results.append({"line": line, "success": success, "message": msg})
            lane_log(f"  end {line} (status={st}) -> success={success} msg={msg}")
            if success:
                any_ok = True
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("end-all")
        status = 200 if any_ok else 400
        lane_log(f"end-all HTTP {status} in {time.time() - t0:.2f}s any_ok={any_ok}")
        return jsonify({"success": any_ok, "results": results}), status
    except Exception as e:
        lane_log(f"end-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


@app.route('/api/lines/advance-all', methods=['POST'])
def advance_all_lines():
    """Advance selected RUNNING lanes to the next machine stage."""
    t0 = time.time()
    body = request.get_json(silent=True) or {}
    lanes = lines_from_request_body()
    lane_log(f"POST /api/lines/advance-all lanes={lanes} body={body!r}")
    results = []
    any_ok = False
    try:
        for line in lanes:
            if production_state[line].get("status") != "RUNNING":
                results.append({
                    "line": line,
                    "success": False,
                    "message": f"Skipped ({production_state[line].get('status') or 'idle'})",
                })
                lane_log(f"  advance {line} skipped (not RUNNING)")
                continue
            success, msg = do_advance_job(line, sync_client=False)
            results.append({"line": line, "success": success, "message": msg})
            lane_log(f"  advance {line} -> success={success} msg={msg}")
            if success:
                any_ok = True
        refresh_all_active_lane_timings()
        finish_bulk_lane_action("advance-all")
        status = 200 if any_ok else 400
        lane_log(f"advance-all HTTP {status} in {time.time() - t0:.2f}s any_ok={any_ok}")
        return jsonify({"success": any_ok, "results": results}), status
    except Exception as e:
        lane_log(f"advance-all ERROR: {e}\n{traceback.format_exc()}")
        return jsonify({"success": False, "error": str(e), "results": results}), 500


@app.route('/api/jobs/deploy', methods=['POST'])
def deploy_job():
    """Move a job from queue to active production state"""
    try:
        data = request.json
        line = data.get('line', 'door')
        order_id = data.get('order_id')
        success, msg = stage_job_on_lane(line, order_id=order_id, sync_client=True)
        if success:
            return jsonify({"success": True, "message": msg}), 200
        else:
            status = 404 if "No jobs" in msg else 400
            return jsonify({"error": msg}), status
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/activity/delete', methods=['POST'])
def delete_activity():
    """Delete a record from the activity CSV"""
    try:
        data = request.json
        batch_id = data.get('batch_id')
        timestamp = data.get('timestamp')
        
        query = {}
        if batch_id: query['batch_id'] = str(batch_id)
        elif timestamp: query['timestamp'] = timestamp
        else: return jsonify({"error": "Batch ID or Timestamp required"}), 400
            
        res = events_col.delete_one(query)
        if res.deleted_count > 0:
            return jsonify({"success": True, "message": "Record deleted"}), 200
        else:
            return jsonify({"error": "Record not found"}), 404
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/clear', methods=['POST'])
def clear_queue():
    """Wipe the entire job queue (jobs collection only)."""
    global job_queue
    try:
        jobs_col.delete_many({})
        load_job_queue()
        socketio.emit('jobs_imported', {"count": 0, "jobs": job_queue})
        return jsonify({"success": True, "message": "Queue cleared"}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/admin/reset-all', methods=['POST'])
def reset_all_data():
    """
    Clear jobs, activity events, and line state (MongoDB or local_data/*.json).
    Does not change factory_config.json. ESP32 batch counters are on the device (EEPROM), not here.
    """
    global job_queue, esp32_last_seen, esp32_connection_count, esp32_last_batch_id
    try:
        jobs_col.delete_many({})
        events_col.delete_many({})
        state_col.delete_many({})
        reset_all_production_lines()
        job_queue = []
        esp32_last_seen = None
        esp32_connection_count = 0
        esp32_last_batch_id = None
        for line in pending_commands:
            pending_commands[line] = None
        socketio.emit('jobs_imported', {"count": 0, "jobs": job_queue})
        for line in ("door", "frame", "arch"):
            socketio.emit(
                'line_update',
                {
                    'line': line,
                    'status': 'STOPPED',
                    'state': {**production_state[line], 'all_machines': get_all_machines(line)},
                    'timestamp': datetime.now().isoformat(),
                },
            )
        return jsonify({
            "success": True,
            "message": "All server data cleared (jobs, logs, line state). Factory config unchanged.",
            "storage": db_storage_mode,
        }), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/activity/clear-logs', methods=['POST'])
def clear_logs():
    """Wipe the activity log CSV"""
    try:
        events_col.delete_many({})
        return jsonify({"success": True, "message": "Logs cleared"}), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/config', methods=['GET', 'POST'])
def handle_config():
    global factory_config
    if request.method == 'POST':
        factory_config = request.json
        save_factory_config()
        refresh_all_active_lane_timings()
        save_production_state()
        emit_full_client_sync()
        socketio.emit('config_update', factory_config)
        return jsonify({"success": True}), 200
    return jsonify(factory_config), 200

def do_advance_job(line, sync_client=True):
    """Refactored core logic for job advancement"""
    if line not in production_state:
        return False, "Invalid line"
        
    state = production_state[line]
    current_idx = state.get('current_machine_index', 0)
    order_id = state.get('order_id')
    
    if not order_id:
        return False, "No active job on this line"
        
    machines_list = get_machines_list(line)
    
    if current_idx + 1 < len(machines_list):
        close_current_stage(line, state)
        next_idx = current_idx + 1
        next_m = machines_list[next_idx][0]
        print(f"⏩ Advancement: Moving {line} to {next_m} (idx: {next_idx})")
        state['current_machine'] = next_m
        state['current_machine_index'] = next_idx
        state['start_time'] = iso_utc_now()
        state.pop('stage_elapsed_offset_mins', None)
        state.pop('paused_stage_snapshot', None)
        state['quantity_done'] = estimate_quantity_done_from_stages(state, line)
        if current_idx == 0:
            try_start_stage0_from_lane_queue(line, sync_client=sync_client)
        try_start_queued_parallel_stage(line, sync_client=sync_client)
        _maybe_auto_advance_parallel_jobs(line, sync_client=sync_client)
        if order_id:
            update_job_lane_progress(
                order_id,
                line,
                build_line_timing_summary(line, state),
                stopped=False,
                emit=sync_client,
                recompute_timeline=sync_client,
            )
    else:
        # End of line
        finalize_line_stop(line)
        complete_job_on_line(line)

    if get_lane_queue(line):
        refresh_lane_queue_estimates(line)
    save_job_queue()
    save_production_state()
    if sync_client:
        out_state = {**state, 'all_machines': get_all_machines(line)}
        if state.get('order_id'):
            out_state['line_timing'] = build_line_timing_summary(line, state)
        socketio.emit('line_update', {'line': line, 'status': state['status'], 'state': out_state})
        socketio.emit(
            'jobs_imported',
            {"count": len(job_queue), "jobs": enrich_jobs_for_client(job_queue)},
        )

    # Log to MongoDB
    try:
        events_col.insert_one({
            "timestamp": datetime.now().isoformat(),
            "line": line,
            "order_id": order_id,
            "machine": state.get('current_machine'),
            "status": state.get('status'),
            "action": "ADVANCE"
        })
    except Exception as e:
        print(f"❌ Error logging advance to MongoDB: {e}")

    return True, "Job advanced"

@app.route('/api/jobs/advance', methods=['POST'])
def advance_job():
    """Manually advance a job to the next machine or line"""
    body = request.get_json(silent=True) or {}
    line = body.get('line')
    track = str(body.get('track') or 'primary').lower()
    if track == 'stage0':
        success, msg = do_advance_stage0_job(line)
    else:
        success, msg = do_advance_job(line)
    if success:
        return jsonify({"success": True, "message": msg}), 200
    else:
        return jsonify({"error": msg}), 400

@app.route('/api/activity/logs', methods=['GET'])
def get_activity_logs():
    """Read the last 100 rows from the activity CSV"""
    try:
        cursor = events_col.find({}, {"_id": 0}).sort([("timestamp", pymongo.DESCENDING)]).limit(100)
        logs = list(cursor)
        return jsonify(logs), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/import-jobs', methods=['POST'])
def import_jobs():
    """Import job orders from Excel or CSV"""
    global job_queue
    
    if 'file' not in request.files:
        return jsonify({"error": "No file uploaded"}), 400
        
    file = request.files['file']
    if file.filename == '':
        return jsonify({"error": "No selected file"}), 400
        
    try:
        # Try reading as CSV first, then Excel if it fails
        try:
            df = pd.read_csv(file)
            # If it's a binary file (like Excel), read_csv might throw a UnicodeDecodeError or have 1 column
            if len(df.columns) <= 1:
                raise ValueError("Possible binary file")
        except:
            file.seek(0) # Reset file pointer
            df = pd.read_excel(file)
            
        if df is None or df.empty:
            return jsonify({"error": "The uploaded file is empty or could not be read."}), 400
            
        # Standardize column names (lowercase)
        df.columns = [c.lower().replace(' ', '_').strip() for c in df.columns]
        
        # Column Aliases
        aliases = {
            'line': ['production_line', 'line_name', 'work_line', 'line'],
            'quantity': ['qty', 'amount', 'units', 'quantity', 'batch_id'],
            'order_id': ['order', 'id', 'job_no', 'order_id'],
            'material': ['material_type', 'item', 'material'],
            'lead_time': ['lead', 'lead_time', 'custom_lead_time', 'lead_days']
        }
        
        # Map aliases
        for target, options in aliases.items():
            for opt in options:
                if opt in df.columns and target not in df.columns:
                    df.rename(columns={opt: target}, inplace=True)

        # Smart fallback for 'line' if missing but 'machine' is present
        if 'line' not in df.columns and 'machine' in df.columns:
            def guess_line(m):
                m = str(m).lower()
                door_m = [n.lower() for n, _ in get_machines_list("door")]
                frame_m = [n.lower() for n, _ in get_machines_list("frame")]
                if m in door_m: return 'door'
                if m in frame_m: return 'frame'
                return 'arch'
            df['line'] = df['machine'].apply(guess_line)

        # Smart fallback for 'quantity' if missing (default to 1)
        if 'quantity' not in df.columns:
            df['quantity'] = 1

        required_cols = ['line', 'quantity']
        for col in required_cols:
            if col not in df.columns:
                return jsonify({"error": f"Missing required column: {col}. Found columns: {list(df.columns)}"}), 400
        
        new_jobs = df.to_dict('records')
        
        # Add to queue and optionally update active line if IDLE
        for i, job in enumerate(new_jobs):
            line_val = str(job.get('line', '')).lower()
            # Map common names to internal keys
            if 'door' in line_val: line = 'door'
            elif 'frame' in line_val: line = 'frame'
            elif 'arch' in line_val or 'architrave' in line_val: line = 'arch'
            else: line = 'door' # Default

            # Auto-generate Order ID if missing
            order_id = job.get('order_id')
            if not order_id or str(order_id).lower() == 'nan' or str(order_id).strip() == "":
                order_id = f"AUTO-{int(time.time() * 1000) % 1000000 + i}"

            # Jobs go to the queue only; deploy from the dashboard (avoids "ghost" jobs on a line).
            job_doc = {
                **job,
                "order_id": order_id,
                "line": line, # Use standardized key
                "imported_at": datetime.now().isoformat(),
                "status": "QUEUED"
            }
            
            # Save to MongoDB
            try:
                jobs_col.insert_one(job_doc)
            except Exception as e:
                print(f"❌ Error importing job to MongoDB: {e}")
            
        print(f"📥 Imported {len(new_jobs)} jobs from {file.filename}")
        load_job_queue()
        socketio.emit('jobs_imported', {"count": len(new_jobs), "jobs": job_queue})
        
        return jsonify({
            "success": True, 
            "message": f"Successfully imported {len(new_jobs)} jobs",
            "count": len(new_jobs)
        }), 200
        
    except Exception as e:
        print(f"✗ Import error: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/jobs/next-for-line', methods=['GET'])
def next_job_for_line():
    """Pick the first queue job the server would deploy to this line (same rules as POST /api/jobs/deploy)."""
    line = (request.args.get("line") or "door").lower()
    if line not in production_state:
        return jsonify({"found": False, "order_id": None, "error": "invalid line"}), 400
    refresh_runtime_from_db(reload_lines=False)
    for j in job_queue:
        if can_deploy_job_to_line(j, line):
            return jsonify(
                {
                    "found": True,
                    "order_id": j.get("order_id"),
                    "status": j.get("status"),
                    "line": j.get("line"),
                    "active_lines": j.get("active_lines"),
                }
            ), 200
    msg = "No job in the queue can be assigned to this line right now."
    if not job_queue:
        msg = "The active job queue is empty on the server."
    else:
        j0 = job_queue[0]
        msg = (
            f"No deployable job for line '{line}'. Queue has {len(job_queue)} job(s). "
            f"First job: order_id={j0.get('order_id')} status={j0.get('status')} "
            f"line={j0.get('line')} active_lines={j0.get('active_lines')}. "
            f"If this order is already on this line, finish or release it first. "
            f"If the job is pinned to another line only, enable parallel_lanes in factory config or clear the line field on the job."
        )
    return jsonify({"found": False, "order_id": None, "message": msg}), 200


@app.route('/api/jobs', methods=['GET'])
def get_jobs():
    """Get the current job queue (always synced from MongoDB)."""
    refresh_runtime_from_db(reload_lines=False)
    ensure_partial_jobs_in_queue()
    return jsonify({"jobs": enrich_jobs_for_client(job_queue)}), 200


def format_time(seconds):
    """Format seconds to HH:MM:SS"""
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    secs = seconds % 60
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"

@app.route('/')
def dashboard():
    """Serve the dashboard HTML"""
    try:
        with open('dashboard.html', 'r', encoding='utf-8') as f:
            html_content = f.read()
            from flask import Response
            return Response(html_content, mimetype='text/html')
    except FileNotFoundError:
        return "Dashboard file not found. Please ensure dashboard.html exists.", 404

# Bootstrap persisted state after all helpers are defined.
load_factory_config()
load_production_state(verbose=True)

# Start the automation loop
eventlet.spawn(automation_loop)

if __name__ == '__main__':
    # CSV functionality replaced by MongoDB
    
    local_ip = get_local_ip()
    
    print("\n" + "="*60)
    print("🚀 ESP32 Batch Tracker Server")
    print(f"✓ Lane deploy logic: {LANE_DEPLOY_LOGIC_VERSION}")
    print("="*60)
    print(f"✓ Server running on: http://{SERVER_HOST}:{SERVER_PORT}")
    print(f"✓ Local IP: {local_ip}")
    print(f"\n📡 ESP32 Connection Endpoints:")
    print(f"   Data endpoint:  http://{local_ip}:{SERVER_PORT}/data")
    print(f"   Test endpoint:  http://{local_ip}:{SERVER_PORT}/api/test")
    print(f"   Command check:  http://{local_ip}:{SERVER_PORT}/api/command")
    print(f"\n🌐 Dashboard:")
    print(f"   URL: http://{local_ip}:{SERVER_PORT}/")
    print(f"   Or:  http://localhost:{SERVER_PORT}/")
    print(f"\n📊 API Endpoints:")
    print(f"   Status: http://{local_ip}:{SERVER_PORT}/api/server/status")
    print(f"   ESP32:  http://{local_ip}:{SERVER_PORT}/api/esp32/status")
    print(f"\n💾 Database (MongoDB):")
    print(f"   Database:  guardsify_db")
    print(f"   Connected: Yes")
    print(f"\n⚙️  Configuration (.env file):")
    print(f"   WiFi SSID: {WIFI_SSID}")
    print(f"   Machine: {MACHINE_NAME}")
    if PUBLIC_URL:
        print(f"   Public API (ESP32): {PUBLIC_URL}")
    else:
        print(f"   Server IP (ESP32): {local_ip}:{SERVER_PORT}")
    print("="*60)
    print("\n✅ Arduino code has been automatically updated!")
    if PUBLIC_URL:
        print(f"   ESP32 will connect to: {PUBLIC_URL}")
    else:
        print(f"   ESP32 will connect to: {local_ip}:{SERVER_PORT}")
    print("\n📡 Waiting for ESP32 data...\n")
    
    # Use config values for server host and port
    # 0.0.0.0 allows connections from external devices (like your ESP32)
    # Use socketio.run instead of app.run for WebSocket support.
    # For production deployments, prefer running this via gunicorn with the
    # eventlet worker (see Procfile / Dockerfile):
    #   gunicorn -k eventlet -w 1 -b 0.0.0.0:$PORT server:app
    socketio.run(app, host=SERVER_HOST, port=SERVER_PORT, debug=DEBUG_MODE, allow_unsafe_werkzeug=True)
    