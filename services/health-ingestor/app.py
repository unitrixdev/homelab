"""Health Ingestor v1: openScale (.zip auto-backup SQLite/WAL or .csv) -> Raw-First -> PostgreSQL + /health + /metrics."""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import tempfile
import threading
import time
import zipfile
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("health-ingestor")


def get_config() -> dict:
    return {
        "db_host": os.getenv("DB_HOST", "127.0.0.1"),
        "db_port": os.getenv("DB_PORT", "5432"),
        "db_name": os.getenv("DB_NAME", "health_db"),
        "db_user": os.getenv("DB_USER", "ingestor_rw"),
        "db_password": os.environ["DB_PASSWORD"],
        "incoming_dir": Path(os.getenv("INCOMING_DIR", "/srv/data/incoming/openscale")),
        "raw_dir": Path(os.getenv("RAW_DIR", "/srv/data/raw/openscale")),
        "app_host": os.getenv("APP_HOST", "127.0.0.1"),
        "app_port": int(os.getenv("APP_PORT", "8000")),
        "tz": ZoneInfo(os.getenv("OPENSCALE_TZ", "Europe/Moscow")),
        "scan_interval": int(os.getenv("SCAN_INTERVAL_SEC", "15")),
    }


class MetricsState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.files_processed = 0
        self.files_skipped_duplicate = 0
        self.rows_inserted = 0
        self.rows_skipped = 0
        self.parse_errors = 0
        self.ingest_errors = 0
        self.last_success_ts = 0.0

    def render_prometheus(self) -> str:
        with self._lock:
            lines = [
                "# HELP health_ingestor_files_processed_total Processed input files.",
                "# TYPE health_ingestor_files_processed_total counter",
                f'health_ingestor_files_processed_total{{source="openscale"}} {self.files_processed}',
                "# HELP health_ingestor_files_skipped_duplicate_total Duplicate files skipped by SHA-256.",
                "# TYPE health_ingestor_files_skipped_duplicate_total counter",
                f'health_ingestor_files_skipped_duplicate_total{{source="openscale"}} {self.files_skipped_duplicate}',
                "# HELP health_ingestor_rows_inserted_total Rows inserted into metrics.body_composition.",
                "# TYPE health_ingestor_rows_inserted_total counter",
                f'health_ingestor_rows_inserted_total{{source="openscale"}} {self.rows_inserted}',
                "# HELP health_ingestor_rows_skipped_total Existing rows skipped by ON CONFLICT.",
                "# TYPE health_ingestor_rows_skipped_total counter",
                f'health_ingestor_rows_skipped_total{{source="openscale"}} {self.rows_skipped}',
                "# HELP health_ingestor_parse_errors_total Row or file parse errors.",
                "# TYPE health_ingestor_parse_errors_total counter",
                f'health_ingestor_parse_errors_total{{source="openscale"}} {self.parse_errors}',
                "# HELP health_ingestor_ingest_errors_total File-level ingest errors.",
                "# TYPE health_ingestor_ingest_errors_total counter",
                f'health_ingestor_ingest_errors_total{{source="openscale"}} {self.ingest_errors}',
                "# HELP health_ingestor_last_successful_ingest_timestamp_seconds Unix timestamp of last successful ingest.",
                "# TYPE health_ingestor_last_successful_ingest_timestamp_seconds gauge",
                f'health_ingestor_last_successful_ingest_timestamp_seconds{{source="openscale"}} {int(self.last_success_ts)}',
            ]
        return "\n".join(lines) + "\n"


def db_connect(cfg: dict) -> psycopg.Connection:
    return psycopg.connect(
        host=cfg["db_host"],
        port=cfg["db_port"],
        dbname=cfg["db_name"],
        user=cfg["db_user"],
        password=cfg["db_password"],
        connect_timeout=5,
    )


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_decimal(value: str | float | int | None) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    s = value.strip()
    if not s:
        return None
    try:
        return Decimal(s).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        raise ValueError(f"invalid decimal: {s!r}")


def parse_measured_at(date_str: str, time_str: str, tz: ZoneInfo) -> datetime:
    raw = f"{date_str.strip()} {time_str.strip()}"
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    return dt


def parse_openscale_csv(path: Path, tz: ZoneInfo) -> tuple[list[dict], int]:
    rows: list[dict] = []
    errors = 0
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        required = {"DATE", "TIME", "WEIGHT"}
        if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
            raise ValueError(f"missing required columns in {path.name}: {reader.fieldnames}")
        for idx, rec in enumerate(reader, start=2):
            try:
                weight = parse_decimal(rec.get("WEIGHT"))
                if weight is None:
                    raise ValueError("empty WEIGHT")
                measured_at = parse_measured_at(rec["DATE"], rec["TIME"], tz)
                source_device = (rec.get("SOURCE") or "").strip() or None
                imp_250 = parse_decimal(rec.get("IMPEDANCE"))
                imp_50 = parse_decimal(rec.get("IMPEDANCE_LOW"))
                rows.append(
                    {
                        "measured_at": measured_at,
                        "source_device": source_device,
                        "weight_kg": weight,
                        "impedance_250khz": imp_250,
                        "impedance_50khz": imp_50,
                    }
                )
            except (KeyError, ValueError) as exc:
                errors += 1
                log.warning("skip row %d in %s: %s", idx, path.name, exc)
    return rows, errors


def parse_openscale_zip(path: Path) -> tuple[list[dict], int]:
    """Extract openScale.db (+ -wal/-shm) into temp dir and read raw measurements."""
    rows: list[dict] = []
    errors = 0
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        with zipfile.ZipFile(path, "r") as zf:
            names = zf.namelist()
            # Guard against zip-slip paths.
            for info in zf.infolist():
                dest = (tmp_path / info.filename).resolve()
                if tmp_path.resolve() not in dest.parents and dest != tmp_path.resolve():
                    raise ValueError(f"unsafe path in zip: {info.filename}")
            if "openScale.db" not in names:
                raise ValueError(f"openScale.db not found in {path.name}: {names}")
            zf.extractall(tmp_path)

        db_path = tmp_path / "openScale.db"
        # Open read-write on the temp copy so SQLite applies openScale.db-wal automatically.
        con = sqlite3.connect(str(db_path))
        try:
            cur = con.cursor()
            measurements = cur.execute(
                "SELECT id, timestamp, source FROM Measurement ORDER BY timestamp"
            ).fetchall()
            for mid, ts_raw, src in measurements:
                try:
                    # openScale Room stores Unix epoch in milliseconds (UTC).
                    ts_sec = ts_raw / 1000.0 if ts_raw > 1e11 else float(ts_raw)
                    measured_at = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
                    source_device = (src or "").strip() or None

                    vals = cur.execute(
                        """
                        SELECT mt.identity, mv.floatValue, mv.inherited
                        FROM MeasurementValue mv
                        JOIN MeasurementType mt ON mt.id = mv.typeId
                        WHERE mv.measurementId = ?
                          AND mt.identity IN ('builtin.weight', 'builtin.impedance', 'builtin.impedance_low')
                        """,
                        (mid,),
                    ).fetchall()
                    by_id = {}
                    for ident, fval, inherited in vals:
                        if fval is None:
                            continue
                        # Skip inherited impedance values (only keep actual measured ohms).
                        if ident in ("builtin.impedance", "builtin.impedance_low") and inherited:
                            continue
                        by_id[ident] = fval

                    weight = parse_decimal(by_id.get("builtin.weight"))
                    if weight is None:
                        raise ValueError(f"missing builtin.weight for measurement id={mid}")

                    rows.append(
                        {
                            "measured_at": measured_at,
                            "source_device": source_device,
                            "weight_kg": weight,
                            "impedance_250khz": parse_decimal(by_id.get("builtin.impedance")),
                            "impedance_50khz": parse_decimal(by_id.get("builtin.impedance_low")),
                        }
                    )
                except (ValueError, TypeError) as exc:
                    errors += 1
                    log.warning("skip measurement id=%s in %s: %s", mid, path.name, exc)
        finally:
            con.close()
    return rows, errors


def archive_raw(src: Path, raw_root: Path, sha: str) -> Path:
    now = datetime.now(timezone.utc)
    target_dir = raw_root / now.strftime("%Y") / now.strftime("%m")
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"{now.strftime('%Y%m%dT%H%M%SZ')}_{sha[:12]}_{src.name}"
    if not target.exists():
        shutil.copy2(src, target)
    return target


def ingest_one_file(src: Path, cfg: dict, state: MetricsState) -> None:
    sha = file_sha256(src)
    # Raw-First: preserve original archive/CSV before parsing or DB writes.
    raw_path = archive_raw(src, cfg["raw_dir"], sha)
    log.info("raw archived: %s -> %s (sha256=%s)", src.name, raw_path, sha[:12])

    try:
        if raw_path.suffix.lower() == ".zip":
            rows, row_errors = parse_openscale_zip(raw_path)
            source_name = "openscale_zip"
        else:
            rows, row_errors = parse_openscale_csv(raw_path, cfg["tz"])
            source_name = "openscale_csv"
    except Exception as exc:
        with state._lock:
            state.parse_errors += 1
            state.ingest_errors += 1
        log.error("failed to parse %s: %s", src.name, exc)
        return

    inserted = 0
    skipped = 0
    try:
        with db_connect(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO metrics.ingest_files (source, filename, sha256)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (sha256) DO NOTHING
                    RETURNING id
                    """,
                    (source_name, src.name, sha),
                )
                row = cur.fetchone()
                if row is None:
                    with state._lock:
                        state.files_skipped_duplicate += 1
                        state.parse_errors += row_errors
                    log.info("duplicate file skipped by sha256: %s (%s)", src.name, sha[:12])
                    src.unlink(missing_ok=True)
                    return

                file_id = row[0]
                for item in rows:
                    cur.execute(
                        """
                        INSERT INTO metrics.body_composition
                            (file_id, measured_at, source_device, weight_kg, impedance_250khz, impedance_50khz)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (measured_at) DO NOTHING
                        """,
                        (
                            file_id,
                            item["measured_at"],
                            item["source_device"],
                            item["weight_kg"],
                            item["impedance_250khz"],
                            item["impedance_50khz"],
                        ),
                    )
                    if cur.rowcount == 1:
                        inserted += 1
                    else:
                        skipped += 1
        # Delete from incoming only after DB transaction committed cleanly.
        src.unlink(missing_ok=True)
        with state._lock:
            state.files_processed += 1
            state.rows_inserted += inserted
            state.rows_skipped += skipped
            state.parse_errors += row_errors
            state.last_success_ts = time.time()
        log.info(
            "ingested %s (%s): inserted=%d skipped=%d row_errors=%d",
            src.name,
            source_name,
            inserted,
            skipped,
            row_errors,
        )
    except Exception as exc:
        with state._lock:
            state.ingest_errors += 1
        log.error("DB ingest failed for %s: %s", src.name, exc)


def scan_loop(cfg: dict, state: MetricsState, stop: threading.Event) -> None:
    cfg["incoming_dir"].mkdir(parents=True, exist_ok=True)
    cfg["raw_dir"].mkdir(parents=True, exist_ok=True)
    while not stop.is_set():
        try:
            candidates = sorted(
                p for p in cfg["incoming_dir"].iterdir()
                if p.is_file() and p.suffix.lower() in (".zip", ".csv")
            )
            for item in candidates:
                if stop.is_set():
                    break
                ingest_one_file(item, cfg, state)
        except Exception as exc:
            with state._lock:
                state.ingest_errors += 1
            log.error("scan loop error: %s", exc)
        stop.wait(cfg["scan_interval"])


def make_handler(cfg: dict, state: MetricsState):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, content_type: str, body: str) -> None:
            data = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            if self.path == "/health":
                incoming_ok = cfg["incoming_dir"].is_dir()
                db_ok = False
                err = None
                try:
                    with db_connect(cfg) as conn:
                        with conn.cursor() as cur:
                            cur.execute("SELECT 1")
                            db_ok = cur.fetchone()[0] == 1
                except Exception as exc:
                    err = str(exc)

                ok = incoming_ok and db_ok
                payload = {
                    "status": "ok" if ok else "degraded",
                    "db": "ok" if db_ok else "error",
                    "incoming_dir": "ok" if incoming_ok else "missing",
                }
                if err:
                    payload["error"] = err
                self._send(200 if ok else 503, "application/json", json.dumps(payload))
                return

            if self.path == "/metrics":
                self._send(200, "text/plain; version=0.0.4; charset=utf-8", state.render_prometheus())
                return

            self._send(404, "application/json", json.dumps({"error": "not found"}))

        def log_message(self, fmt: str, *args) -> None:
            log.info("http %s - %s", self.client_address[0], fmt % args)

    return Handler


def main() -> None:
    cfg = get_config()
    state = MetricsState()
    stop = threading.Event()

    worker = threading.Thread(target=scan_loop, args=(cfg, state, stop), daemon=True)
    worker.start()

    server = ThreadingHTTPServer((cfg["app_host"], cfg["app_port"]), make_handler(cfg, state))
    log.info("listening on %s:%d (incoming=%s)", cfg["app_host"], cfg["app_port"], cfg["incoming_dir"])
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("shutting down")
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
