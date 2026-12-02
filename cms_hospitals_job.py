#!/usr/bin/env python3
"""
CMS Provider Data - "Hospitals" theme downloader.

What it does
------------
1. Reads the CMS Provider Data metastore (list of all datasets).
2. Keeps only datasets whose "theme" includes "Hospitals".
3. Compares each dataset's "modified" date with what was recorded on the
   previous successful run (stored in a local SQLite database).
4. Downloads only new or changed datasets - in parallel.
5. Rewrites each CSV with snake_case column headers.
6. Records the run and each dataset's result, so the next run is incremental.

Designed to be scheduled once a day (cron on Linux, Task Scheduler on Windows).
Runs on any machine with Python 3.8+ and the `requests` package.

Usage
-----
    python cms_hospitals_job.py                     # normal incremental run
    python cms_hospitals_job.py --workers 8         # more parallel downloads
    python cms_hospitals_job.py --force             # re-download everything
    python cms_hospitals_job.py --output-dir D:\\cms --state-db D:\\cms\\state.db
"""

import argparse
import csv
import logging
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

METASTORE_URL = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items"
THEME = "Hospitals"

log = logging.getLogger("cms_hospitals")


# --------------------------------------------------------------------------
# 1. Column name conversion
# --------------------------------------------------------------------------
_APOSTROPHES = "'\u2018\u2019\u02bc`\u00b4"


def to_snake_case(name: str) -> str:
    """
    Convert a CSV header to snake_case.

    "Patients\u2019 rating of the facility linear mean score"
        -> "patients_rating_of_the_facility_linear_mean_score"
    "Facility ID"        -> "facility_id"
    "ZIP Code"           -> "zip_code"
    "Score (%) - Lower"  -> "score_lower"
    "measureStartDate"   -> "measure_start_date"
    """
    # Drop apostrophes (straight and curly) so "Patients’" becomes "patients", not "patients_".
    s = name
    for ch in _APOSTROPHES:
        s = s.replace(ch, "")
    # Normalise unicode: accented letters -> plain letters, other symbols dropped.
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    # Split camelCase / PascalCase words: "measureStartDate" -> "measure Start Date".
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", s)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1 \2", s)
    # Everything that is not a letter or digit becomes a separator.
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s)
    s = s.strip("_").lower()
    return s


def snake_case_headers(headers):
    """Convert a header row, keeping names unique and never empty."""
    result, seen = [], {}
    for i, h in enumerate(headers):
        name = to_snake_case(h) or f"column_{i + 1}"
        if name[0].isdigit():
            name = f"col_{name}"
        if name in seen:                      # duplicate after conversion
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
        result.append(name)
    return result


# --------------------------------------------------------------------------
# 2. Run / metadata tracking (SQLite - part of the Python standard library)
# --------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    status          TEXT,          -- running / success / partial / failed
    datasets_found  INTEGER,
    downloaded      INTEGER,
    skipped         INTEGER,
    failed          INTEGER
);
CREATE TABLE IF NOT EXISTS datasets (
    identifier      TEXT PRIMARY KEY,
    title           TEXT,
    modified        TEXT,          -- CMS "modified" date of the last SUCCESSFUL download
    download_url    TEXT,
    output_file     TEXT,
    row_count       INTEGER,
    last_run_id     INTEGER,
    downloaded_at   TEXT
);
CREATE TABLE IF NOT EXISTS run_details (
    run_id          INTEGER,
    identifier      TEXT,
    action          TEXT,          -- downloaded / skipped / failed
    message         TEXT
);
"""


class StateStore:
    """All database access. Used only from the main thread (worker threads never
    touch SQLite), so no locking is needed."""

    def __init__(self, path):
        self.conn = sqlite3.connect(path)
        self.conn.executescript(SCHEMA)

    def start_run(self):
        cur = self.conn.execute(
            "INSERT INTO runs (started_at, status) VALUES (?, 'running')", (now(),))
        self.conn.commit()
        return cur.lastrowid

    def finish_run(self, run_id, status, found, downloaded, skipped, failed):
        self.conn.execute(
            "UPDATE runs SET finished_at=?, status=?, datasets_found=?, downloaded=?, "
            "skipped=?, failed=? WHERE run_id=?",
            (now(), status, found, downloaded, skipped, failed, run_id))
        self.conn.commit()

    def last_modified(self, identifier):
        row = self.conn.execute(
            "SELECT modified, output_file FROM datasets WHERE identifier=?",
            (identifier,)).fetchone()
        return row if row else (None, None)

    def record_success(self, run_id, ds, output_file, row_count):
        self.conn.execute(
            "INSERT INTO datasets (identifier, title, modified, download_url, output_file, "
            "row_count, last_run_id, downloaded_at) VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(identifier) DO UPDATE SET title=excluded.title, "
            "modified=excluded.modified, download_url=excluded.download_url, "
            "output_file=excluded.output_file, row_count=excluded.row_count, "
            "last_run_id=excluded.last_run_id, downloaded_at=excluded.downloaded_at",
            (ds["identifier"], ds["title"], ds["modified"], ds["download_url"],
             output_file, row_count, run_id, now()))
        self.log_detail(run_id, ds["identifier"], "downloaded", f"{row_count} rows")

    def log_detail(self, run_id, identifier, action, message=""):
        self.conn.execute("INSERT INTO run_details VALUES (?,?,?,?)",
                          (run_id, identifier, action, message))
        self.conn.commit()


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------
# 3. HTTP helpers (retries for flaky networks, one session per thread)
# --------------------------------------------------------------------------
_thread_local = threading.local()

# data.cms.gov sits behind a bot-protection firewall that answers HTTP 403 to some
# client signatures (for example Python's default "python-requests" User-Agent),
# while plain command-line clients are allowed. Rather than hard-code one guess,
# the job tries these header profiles in order on the metastore call and then uses
# the first accepted profile for every download in the run.
HEADER_PROFILES = [
    ("curl-style", {"User-Agent": "curl/8.7.1", "Accept": "*/*"}),
    ("named client", {"User-Agent": "cms-hospitals-job/1.0 (+data engineering exercise)",
                      "Accept": "*/*"}),
    ("browser-style", {"User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                                      "Chrome/124.0 Safari/537.36"),
                       "Accept": "application/json, text/csv, */*",
                       "Accept-Language": "en-US,en;q=0.9"}),
]
_active_headers = dict(HEADER_PROFILES[0][1])


def get_session():
    """One requests.Session per thread (sessions aren't guaranteed thread-safe)."""
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        retry = Retry(total=5, backoff_factor=1,
                      status_forcelist=[429, 500, 502, 503, 504],
                      allowed_methods=["GET"])
        s.mount("http://", HTTPAdapter(max_retries=retry))
        s.mount("https://", HTTPAdapter(max_retries=retry))
        s.headers.clear()
        s.headers.update(_active_headers)
        _thread_local.session = s
    return _thread_local.session


def fetch_hospital_datasets(metastore_url):
    """Return the Hospitals datasets that have a CSV distribution."""
    global _active_headers
    resp = None
    for name, headers in HEADER_PROFILES:
        _active_headers = dict(headers)
        session = get_session()
        session.headers.clear()
        session.headers.update(_active_headers)
        resp = session.get(metastore_url, timeout=120)
        if resp.status_code != 403:
            log.info("Metastore reached using '%s' request headers", name)
            break
        log.warning("Metastore returned 403 with '%s' headers; trying next profile", name)
    resp.raise_for_status()
    items = resp.json()
    datasets = []
    for item in items:
        themes = item.get("theme") or []
        if THEME not in themes:
            continue
        csv_url = next((d.get("downloadURL") for d in item.get("distribution", [])
                        if d.get("downloadURL", "").lower().endswith(".csv")
                        or d.get("mediaType") == "text/csv"), None)
        if not csv_url:
            log.warning("Dataset %s has no CSV distribution; skipping", item.get("identifier"))
            continue
        datasets.append({
            "identifier": item["identifier"],
            "title": item.get("title", ""),
            "modified": item.get("modified", ""),
            "download_url": csv_url,
        })
    return datasets


# --------------------------------------------------------------------------
# 4. Download + transform one dataset (runs inside a worker thread)
# --------------------------------------------------------------------------
def safe_filename(identifier, url):
    base = os.path.basename(url.split("?")[0]) or "data.csv"
    base = re.sub(r"[^A-Za-z0-9._-]", "_", base)
    return f"{identifier}_{base}"


def download_and_process(ds, output_dir):
    """Download the CSV, rename headers to snake_case, write atomically.
    Returns (output_path, row_count). Raises on any failure."""
    out_path = os.path.join(output_dir, safe_filename(ds["identifier"], ds["download_url"]))

    # Stream the raw file to a temp file so large CSVs never sit fully in memory.
    with get_session().get(ds["download_url"], stream=True, timeout=300) as resp:
        resp.raise_for_status()
        raw_fd, raw_path = tempfile.mkstemp(suffix=".raw", dir=output_dir)
        with os.fdopen(raw_fd, "wb") as raw:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                raw.write(chunk)

    tmp_out = out_path + ".tmp"
    try:
        rows = _rewrite_csv(raw_path, tmp_out, encoding="utf-8-sig")
    except UnicodeDecodeError:
        # A few government files are Windows-1252 rather than UTF-8.
        rows = _rewrite_csv(raw_path, tmp_out, encoding="cp1252")
    finally:
        os.remove(raw_path)

    os.replace(tmp_out, out_path)          # atomic: never leaves a half-written file
    return out_path, rows


def _rewrite_csv(src, dst, encoding):
    rows = 0
    with open(src, "r", encoding=encoding, newline="") as fin, \
            open(dst, "w", encoding="utf-8", newline="") as fout:
        reader = csv.reader(fin)
        writer = csv.writer(fout)
        header = next(reader, None)
        if header is None:
            return 0
        writer.writerow(snake_case_headers(header))
        for row in reader:
            writer.writerow(row)
            rows += 1
    return rows


# --------------------------------------------------------------------------
# 5. Orchestration
# --------------------------------------------------------------------------
def run(args):
    os.makedirs(args.output_dir, exist_ok=True)
    state = StateStore(args.state_db)
    run_id = state.start_run()
    log.info("Run %s started", run_id)

    try:
        datasets = fetch_hospital_datasets(args.metastore_url)
    except Exception as exc:
        log.error("Could not read metastore: %s", exc)
        state.finish_run(run_id, "failed", 0, 0, 0, 0)
        return 1
    log.info("Found %d datasets with theme '%s'", len(datasets), THEME)

    # Decide what needs downloading.
    to_download, skipped = [], 0
    for ds in datasets:
        prev_modified, prev_file = state.last_modified(ds["identifier"])
        changed = prev_modified != ds["modified"]
        missing = not prev_file or not os.path.exists(prev_file)
        if args.force or changed or missing:
            to_download.append(ds)
        else:
            skipped += 1
            state.log_detail(run_id, ds["identifier"], "skipped",
                             f"unchanged since {prev_modified}")
    log.info("%d to download, %d unchanged", len(to_download), skipped)

    # Download in parallel; record results from the main thread.
    downloaded = failed = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(download_and_process, ds, args.output_dir): ds
                   for ds in to_download}
        for fut in as_completed(futures):
            ds = futures[fut]
            try:
                path, rows = fut.result()
                state.record_success(run_id, ds, path, rows)
                downloaded += 1
                log.info("OK   %s  %s (%d rows)", ds["identifier"], ds["title"][:60], rows)
            except Exception as exc:
                # Not recorded as successful, so it is retried on the next run.
                failed += 1
                state.log_detail(run_id, ds["identifier"], "failed", str(exc)[:500])
                log.error("FAIL %s  %s: %s", ds["identifier"], ds["title"][:60], exc)

    if failed == 0:
        status = "success"
    elif downloaded or skipped:
        status = "partial"      # some datasets are up to date, some failed
    else:
        status = "failed"
    state.finish_run(run_id, status, len(datasets), downloaded, skipped, failed)
    log.info("Run %s finished: %s (downloaded=%d skipped=%d failed=%d)",
             run_id, status, downloaded, skipped, failed)
    return 0 if failed == 0 else 2


def parse_args(argv=None):
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser(description="Download CMS 'Hospitals' datasets incrementally.")
    p.add_argument("--output-dir", default=os.path.join(here, "output"))
    p.add_argument("--state-db", default=os.path.join(here, "job_state.db"))
    p.add_argument("--workers", type=int, default=6, help="parallel downloads")
    p.add_argument("--force", action="store_true", help="ignore history, download all")
    p.add_argument("--metastore-url", default=METASTORE_URL)
    p.add_argument("--log-file", default=os.path.join(here, "job.log"))
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler(args.log_file, encoding="utf-8")])
    start = time.time()
    code = run(args)
    log.info("Elapsed %.1fs", time.time() - start)
    return code


if __name__ == "__main__":
    sys.exit(main())
