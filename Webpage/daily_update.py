"""Daily Update page: upload the QuickBooks CSV exports, run the ETL, show its output.

Replaces running ``python -m mrp_system.cli.etl`` by hand. One run at a time, in a
background thread, so the request returns at once and the page polls for output.
Each run keeps its input files and output in ``data/daily_update/runs/<run id>/``.
No database tables are created; the ETL replaces its existing tables as before.
"""
from __future__ import annotations

import json
import logging
import os
import re
import secrets
import shutil
import sys
import threading
import traceback
from datetime import datetime
from pathlib import Path

from flask import Blueprint, current_app, jsonify, redirect, render_template, request, session, url_for

DATA_DIR = Path(os.getenv("ERP_DAILY_UPDATE_DIR")
                or Path(__file__).resolve().parents[1] / "data" / "daily_update")
MAX_UPLOAD = 50 * 1024 * 1024
KEEP_RUNS = 90

# (key, label, filename pattern). The shipping schedule is optional after the first run.
INPUTS = (
    ("sales_order", "Open Sales Order CSV", re.compile(r"^open sales order.*\.csv$", re.I)),
    ("inventory", "Inventory CSV (WH01S)", re.compile(r"^wh01s.*\.csv$", re.I)),
    ("pod", "Open purchase orders CSV (POD)", re.compile(r"^pod.*\.csv$", re.I)),
    ("shipping", "HQ shipping schedule (.xlsx)", re.compile(r"^nta_shipping schedule.*\.xlsx$", re.I)),
)
REQUIRED = ("sales_order", "inventory", "pod")
RUN_ID = re.compile(r"^\d{8}-\d{6}$")

_lock = threading.Lock()
_job: dict | None = None


class _Output:
    """Append-only text buffer, safe to read from another thread."""

    def __init__(self):
        self._parts: list[str] = []

    def write(self, text):
        self._parts.append(str(text))
        return len(text)

    def flush(self):
        pass

    def getvalue(self):
        return "".join(self._parts)


class _ThreadStdout:
    """sys.stdout that sends prints from the ETL thread to that run's output only."""

    def __init__(self, real):
        self.real = real
        self.local = threading.local()

    def write(self, text):
        return (getattr(self.local, "target", None) or self.real).write(text)

    def flush(self):
        (getattr(self.local, "target", None) or self.real).flush()

    def __getattr__(self, name):
        return getattr(self.real, name)


def classify(filename: str) -> str | None:
    name = Path(filename or "").name.strip()
    return next((key for key, _, pattern in INPUTS if pattern.match(name)), None)


def current_shipping() -> Path | None:
    files = sorted((DATA_DIR / "shipping").glob("*.xlsx"))
    return files[-1] if files else None


def _save_status(run_dir: Path, job: dict, state: str | None = None) -> None:
    status = {k: job[k] for k in ("id", "state", "started", "finished", "files")}
    if state:
        status["state"] = state
    (run_dir / "status.json").write_text(json.dumps(status, indent=1), encoding="utf-8")
    (run_dir / "output.txt").write_text(job["output"].getvalue(), encoding="utf-8")


def load_run(run_id: str) -> dict | None:
    if not RUN_ID.match(run_id or ""):
        return None
    if _job and _job["id"] == run_id:
        return view(_job)
    run_dir = DATA_DIR / "runs" / run_id
    try:
        status = json.loads((run_dir / "status.json").read_text(encoding="utf-8"))
        output = (run_dir / "output.txt").read_text(encoding="utf-8")
    except (OSError, ValueError):
        return None
    if status.get("state") == "running":  # the server restarted during this run
        status["state"] = "interrupted"
    return {**status, "output": output}


def recent_runs(limit: int = 10) -> list[dict]:
    runs_dir = DATA_DIR / "runs"
    ids = sorted((p.name for p in runs_dir.iterdir() if RUN_ID.match(p.name)), reverse=True) if runs_dir.is_dir() else []
    return [run for run in (load_run(i) for i in ids[:limit]) if run]


def view(job: dict) -> dict:
    return {k: job[k] for k in ("id", "state", "started", "finished", "files")} | {"output": job["output"].getvalue()}


def _prune_runs() -> None:
    runs_dir = DATA_DIR / "runs"
    ids = sorted(p.name for p in runs_dir.iterdir() if RUN_ID.match(p.name))
    for old in ids[:-KEEP_RUNS]:
        shutil.rmtree(runs_dir / old, ignore_errors=True)


def _run(job: dict, files: dict, run_dir: Path, on_success) -> None:
    output = job["output"]
    stdout = sys.stdout
    if isinstance(stdout, _ThreadStdout):
        stdout.local.target = output
    handler = logging.StreamHandler(output)
    handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)-8s | %(message)s", "%H:%M:%S"))
    thread_id = threading.get_ident()
    handler.addFilter(lambda record: record.thread == thread_id)
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(min(old_level or logging.WARNING, logging.INFO))
    result = "failed"
    try:
        from mrp_system.cli import etl  # imported here: website startup must not depend on ETL imports

        logging.info("MRP pipeline online. Beginning data ingestion....")
        etl.main(files)
        logging.info("Done.")
        try:
            on_success()
            logging.info("Website data reloaded.")
        except Exception:
            logging.exception("Import finished, but the website could not reload its data. Restart ERP.")
        result = "success"
    except Exception:
        output.write("\nIMPORT FAILED. The database was not changed by the failed step.\n")
        output.write(traceback.format_exc())
        result = "failed"
    finally:
        root.removeHandler(handler)
        root.setLevel(old_level)
        if isinstance(stdout, _ThreadStdout):
            stdout.local.target = None
        job["finished"] = datetime.now().isoformat(timespec="seconds")
        try:
            _save_status(run_dir, job, result)
        except OSError:
            logging.getLogger(__name__).exception("Could not save Daily Update run %s", job["id"])
        job["state"] = result  # last: pollers reload only after the saved result exists


def _thread_main(app, job, files, run_dir, on_success) -> None:
    with app.app_context():
        _run(job, files, run_dir, on_success)


def start_run(uploads, on_success) -> tuple[str | None, str | None]:
    """Validate and save uploads, then start the ETL thread. Returns (run id, error)."""
    global _job
    chosen: dict = {}
    for upload in uploads:
        if not upload or not upload.filename:
            continue
        name = Path(upload.filename.replace("\\", "/")).name
        key = classify(name)
        if not key:
            return None, (f'"{name}" is not a Daily Update file. Expected: Open Sales Order_*.CSV, '
                          "WH01S_*.CSV, POD_*.CSV and optionally NTA_Shipping schedule_*.xlsx.")
        if key in chosen:
            return None, f'Two files of the same kind: "{chosen[key][0]}" and "{name}". Upload one of each.'
        chosen[key] = (name, upload)
    missing = [label for key, label, _ in INPUTS if key in REQUIRED and key not in chosen]
    if missing:
        return None, "Missing: " + ", ".join(missing) + ". Nothing was imported."
    if "shipping" not in chosen and not current_shipping():
        return None, "No HQ shipping schedule on the server yet. Add NTA_Shipping schedule_*.xlsx this time."

    with _lock:
        if _job and _job["state"] == "running":
            return None, "An import is already running. Wait for it to finish."
        run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
        run_dir = DATA_DIR / "runs" / run_id
        if run_dir.exists():
            return None, "An import was started a moment ago. Wait a few seconds and try again."
        run_dir.mkdir(parents=True)
        files = {}
        for key, (name, upload) in chosen.items():
            upload.save(run_dir / name)
            files[key] = run_dir / name
        if "shipping" in chosen:
            shipping_dir = DATA_DIR / "shipping"
            shipping_dir.mkdir(parents=True, exist_ok=True)
            for old in shipping_dir.glob("*.xlsx"):
                old.unlink()
            shutil.copy2(files["shipping"], shipping_dir / chosen["shipping"][0])
        else:
            files["shipping"] = current_shipping()
        if not isinstance(sys.stdout, _ThreadStdout):
            sys.stdout = _ThreadStdout(sys.stdout)
        _job = {"id": run_id, "state": "running", "started": datetime.now().isoformat(timespec="seconds"),
                "finished": None, "files": {k: Path(v).name for k, v in files.items()}, "output": _Output()}
        _save_status(run_dir, _job)
        threading.Thread(target=_thread_main, name=f"daily-update-{run_id}", daemon=True,
                         args=(current_app._get_current_object(), _job, files, run_dir, on_success)).start()
    try:
        _prune_runs()
    except OSError:
        pass
    return run_id, None


def create_daily_update(on_success):
    """Blueprint for /daily-update. ``on_success`` reloads the website's cached data."""
    bp = Blueprint("daily_update", __name__, template_folder=str(Path(__file__).parent / "templates"))

    def csrf_token():
        return session.setdefault("daily_update_csrf", secrets.token_urlsafe(32))

    def page(error=None, status=200, run_id=None):
        runs = recent_runs()
        shown = load_run(run_id) if run_id else (view(_job) if _job else (runs[0] if runs else None))
        shipping = current_shipping()
        return render_template("daily_update.html", run=shown, runs=runs, error=error, csrf=csrf_token(),
                               inputs=INPUTS, required=REQUIRED,
                               shipping_name=shipping.name if shipping else None,
                               max_mb=MAX_UPLOAD // (1024 * 1024)), status

    @bp.get("/daily-update")
    def index():
        return page(run_id=request.args.get("run"))

    @bp.post("/daily-update")
    def upload():
        request.max_content_length = MAX_UPLOAD
        if not secrets.compare_digest(request.form.get("csrf_token", ""), csrf_token()):
            return page("Your session expired. Choose the files again and press Import.", 400)
        run_id, error = start_run(request.files.getlist("files"), on_success)
        if error:
            return page(error, 409 if "already running" in error else 400)
        return redirect(url_for("daily_update.index", run=run_id), code=303)

    @bp.get("/daily-update/status/<run_id>")
    def status(run_id):
        run = load_run(run_id)
        if not run:
            return jsonify(error="unknown run"), 404
        response = jsonify(run)
        response.headers["Cache-Control"] = "no-store"
        return response

    @bp.errorhandler(413)
    def too_large(_):
        return page(f"Upload is larger than {MAX_UPLOAD // (1024 * 1024)} MB.", 413)

    return bp
