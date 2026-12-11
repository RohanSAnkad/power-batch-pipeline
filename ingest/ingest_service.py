"""Ingestion microservice.

Simulates a smart-meter operator that delivers one file per month and loads each
delivery into the raw zone of the HDFS data lake.

On start-up the service
  1. downloads the UCI "Individual Household Electric Power Consumption" dataset
     if it is not present yet, and
  2. splits it into monthly delivery files in the landing zone (YYYY-MM.csv).

HTTP API (used by the Airflow DAG "ingest_monthly"):
  GET  /health                  -> service is ready
  GET  /status?month=YYYY-MM    -> is the month available in the source / ingested?
  POST /ingest?month=YYYY-MM    -> validate the monthly file and load it into HDFS

Only the Python standard library and the HDFS command line client are used.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import threading
import urllib.request
import zipfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SOURCE_URL = os.environ.get(
    "SOURCE_URL",
    "https://archive.ics.uci.edu/static/public/235/"
    "individual+household+electric+power+consumption.zip",
)
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
SOURCE_FILE = DATA_DIR / "source" / "household_power_consumption.txt"
LANDING_DIR = DATA_DIR / "landing"
RAW_ROOT = os.environ.get("RAW_ROOT", "/datalake/raw/household_power")
HDFS_CMD = os.environ.get("HDFS_CMD", "hdfs")
PORT = int(os.environ.get("PORT", "8000"))
REPLICATION = os.environ.get("HDFS_REPLICATION", "1")  # one datanode on a laptop

EXPECTED_HEADER = [
    "Date", "Time", "Global_active_power", "Global_reactive_power", "Voltage",
    "Global_intensity", "Sub_metering_1", "Sub_metering_2", "Sub_metering_3",
]
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s ingest: %(message)s")
log = logging.getLogger("ingest")
_ready = threading.Event()
_hdfs_lock = threading.Lock()


class IngestError(Exception):
    """Raised when a delivery cannot be validated or loaded."""


# ---------------------------------------------------------------- preparation
def download_source() -> None:
    """Download and unzip the dataset once. A manually placed file is used as is."""
    if SOURCE_FILE.exists():
        log.info("Source file present: %s", SOURCE_FILE)
        return
    SOURCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    archive = SOURCE_FILE.parent / "dataset.zip"
    log.info("Downloading dataset from %s", SOURCE_URL)
    urllib.request.urlretrieve(SOURCE_URL, archive)
    with zipfile.ZipFile(archive) as zf:
        member = next(n for n in zf.namelist() if n.endswith("household_power_consumption.txt"))
        with zf.open(member) as src, open(SOURCE_FILE, "wb") as dst:
            shutil.copyfileobj(src, dst)
    archive.unlink()
    log.info("Dataset extracted to %s", SOURCE_FILE)


def month_of(date_field: str) -> str:
    """'16/12/2006' -> '2006-12'."""
    _day, month, year = date_field.split("/")
    return f"{int(year):04d}-{int(month):02d}"


def split_into_monthly_files(source: Path = SOURCE_FILE, landing: Path = LANDING_DIR) -> dict[str, int]:
    """Write one delivery file per month (header + rows). Skips the work if done before."""
    marker = landing / "_SPLIT_DONE"
    if marker.exists():
        return json.loads(marker.read_text())
    landing.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    handles = {}
    try:
        with open(source, newline="") as fh:
            reader = csv.reader(fh, delimiter=";")
            header = next(reader)
            for row in reader:
                if not row:
                    continue
                month = month_of(row[0])
                if month not in handles:
                    out = open(landing / f"{month}.csv", "w", newline="")
                    writer = csv.writer(out, delimiter=";", lineterminator="\n")
                    writer.writerow(header)
                    handles[month] = (out, writer)
                handles[month][1].writerow(row)
                counts[month] = counts.get(month, 0) + 1
    finally:
        for out, _ in handles.values():
            out.close()
    marker.write_text(json.dumps(counts, indent=1, sort_keys=True))
    log.info("Created %d monthly delivery files in %s", len(counts), landing)
    return counts


# ---------------------------------------------------------------- validation
def validate_delivery(path: Path, month: str) -> dict:
    """Check header, field count and month of every row. Returns a manifest dict."""
    sha = hashlib.sha256()
    rows = bad_rows = missing = 0
    with open(path, "rb") as fb:
        for chunk in iter(lambda: fb.read(1 << 20), b""):
            sha.update(chunk)
    with open(path, newline="") as fh:
        reader = csv.reader(fh, delimiter=";")
        header = next(reader, None)
        if header != EXPECTED_HEADER:
            raise IngestError(f"unexpected header in {path.name}: {header}")
        for row in reader:
            rows += 1
            if len(row) != len(EXPECTED_HEADER) or month_of(row[0]) != month:
                bad_rows += 1
            elif "?" in row[2:] or "" in row[2:]:
                missing += 1
    if rows == 0:
        raise IngestError(f"delivery {path.name} contains no rows")
    if bad_rows / rows > 0.01:
        raise IngestError(f"{bad_rows} of {rows} rows are malformed (limit 1 %)")
    return {
        "month": month,
        "file": path.name,
        "rows": rows,
        "malformed_rows": bad_rows,
        "rows_with_missing_values": missing,
        "sha256": sha.hexdigest(),
        "bytes": path.stat().st_size,
        "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": SOURCE_URL,
        "license": "CC BY 4.0, UCI Machine Learning Repository",
    }


# ---------------------------------------------------------------- HDFS access
def hdfs(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    cmd = [HDFS_CMD, "dfs", *args]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise IngestError(f"{' '.join(cmd)} failed: {result.stderr.strip()[-500:]}")
    return result


def partition_dir(month: str) -> str:
    year, mon = month.split("-")
    return f"{RAW_ROOT}/year={year}/month={mon}"


def read_manifest(month: str) -> dict | None:
    res = hdfs("-cat", f"{partition_dir(month)}/_manifest.json", check=False)
    # The Hadoop client may print log lines (e.g. a NativeCodeLoader warning) before
    # the file content, so the JSON starts at the first "{".
    start = res.stdout.find("{")
    if res.returncode != 0 or start < 0:
        return None
    try:
        return json.loads(res.stdout[start:])
    except json.JSONDecodeError:  # partition is being replaced at this moment
        return None


def ingest_month(month: str) -> dict:
    """Load one monthly delivery into HDFS. Idempotent: re-running replaces the partition."""
    delivery = LANDING_DIR / f"{month}.csv"
    if not delivery.exists():
        return {"month": month, "status": "no_data", "detail": "month not contained in the source"}
    manifest = validate_delivery(delivery, month)
    existing = read_manifest(month)
    if existing and existing.get("sha256") == manifest["sha256"]:
        return {**existing, "status": "already_ingested"}

    target = partition_dir(month)
    tmp = f"{target}._tmp"
    manifest_dir = LANDING_DIR / "_manifests" / month
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifest_file = manifest_dir / "_manifest.json"
    manifest_file.write_text(json.dumps(manifest, indent=1))
    # Write to a temporary directory first and swap it in afterwards, so that
    # Spark never sees a half-written partition. Each hdfs call starts a JVM,
    # therefore the steps are kept to a minimum.
    hdfs("-rm", "-r", "-f", "-skipTrash", tmp, check=False)
    hdfs("-mkdir", "-p", tmp)
    hdfs("-D", f"dfs.replication={REPLICATION}", "-put", "-f", str(delivery), str(manifest_file), tmp)
    with _hdfs_lock:
        hdfs("-rm", "-r", "-f", "-skipTrash", target, check=False)
        hdfs("-mv", tmp, target)
    log.info("Ingested %s: %d rows -> %s", month, manifest["rows"], target)
    return {**manifest, "status": "ingested", "hdfs_path": target}


def month_status(month: str) -> dict:
    available = (LANDING_DIR / f"{month}.csv").exists()
    manifest = read_manifest(month) if available else None
    return {
        "month": month,
        "available_in_source": available,
        "ingested": manifest is not None,
        "rows": manifest["rows"] if manifest else None,
    }


# ---------------------------------------------------------------- HTTP layer
class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _month(self) -> str | None:
        month = parse_qs(urlparse(self.path).query).get("month", [""])[0]
        if not MONTH_RE.match(month):
            self._send(400, {"error": "query parameter month=YYYY-MM is required"})
            return None
        return month

    def do_GET(self) -> None:  # noqa: N802 (name required by BaseHTTPRequestHandler)
        route = urlparse(self.path).path
        if route == "/health":
            self._send(200 if _ready.is_set() else 503, {"ready": _ready.is_set()})
        elif route == "/status":
            if not _ready.is_set():
                self._send(503, {"error": "service is still preparing the source data"})
            elif (month := self._month()):
                try:
                    self._send(200, month_status(month))
                except Exception as exc:  # never drop the connection without an answer
                    log.exception("status check for %s failed", month)
                    self._send(502, {"error": str(exc)})
        else:
            self._send(404, {"error": "unknown route"})

    def do_POST(self) -> None:  # noqa: N802
        if urlparse(self.path).path != "/ingest":
            self._send(404, {"error": "unknown route"})
        elif not _ready.is_set():
            self._send(503, {"error": "service is still preparing the source data"})
        elif (month := self._month()):
            try:
                self._send(200, ingest_month(month))
            except IngestError as exc:
                log.error("Ingestion of %s failed: %s", month, exc)
                self._send(422, {"month": month, "status": "failed", "error": str(exc)})
            except Exception as exc:  # unexpected error: answer with 500 so the caller retries
                log.exception("Ingestion of %s failed unexpectedly", month)
                self._send(500, {"month": month, "status": "failed", "error": str(exc)})

    def log_message(self, fmt: str, *args) -> None:
        log.info("%s %s", self.address_string(), fmt % args)


def prepare() -> None:
    try:
        download_source()
        split_into_monthly_files()
        _ready.set()
        log.info("Ingestion service ready on port %d", PORT)
    except Exception:  # keep the process alive so the health check reports the problem
        log.exception("Preparation failed")


def main() -> None:
    threading.Thread(target=prepare, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
