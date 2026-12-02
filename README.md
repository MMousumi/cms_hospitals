# CMS Provider Data – "Hospitals" Incremental Downloader

A small, dependency-light Python job that downloads every CMS Provider Data
dataset tagged with the theme **Hospitals**, converts the CSV column headers to
`snake_case`, and runs incrementally. Each daily run downloads only the datasets
whose `modified` date changed since the last successful run.

## Quick start

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate     Windows: .venv\Scripts\activate
pip install -r requirements.txt
python cms_hospitals_job.py
```

Output CSVs land in `./output/`. Run history is kept in `./job_state.db`
(SQLite) and the log in `./job.log`.

| Option | Default | Purpose |
|---|---|---|
| `--output-dir` | `./output` | Where processed CSVs are written |
| `--state-db` | `./job_state.db` | Run and dataset metadata (SQLite) |
| `--workers` | `6` | Number of parallel downloads |
| `--force` | off | Ignore history and re-download everything |
| `--log-file` | `./job.log` | Log file (also printed to the console) |

## How it works

1. **Discover.** Calls the metastore API
   (`/provider-data/api/1/metastore/schemas/dataset/items`) and keeps the
   items whose `theme` list contains `"Hospitals"` and that have a CSV
   `distribution.downloadURL`.
2. **Decide what changed.** For each dataset, compares the API's `modified` date
   with the `modified` value stored for that dataset after its last *successful*
   download. A dataset is downloaded if it is new, its `modified` date changed,
   or its previous output file is missing.
3. **Download and process in parallel.** A `ThreadPoolExecutor` runs
   `--workers` downloads at once. The work is network-bound, so threads are the
   right fit. Each worker:
   - streams the file to disk in 1 MB chunks, so memory use stays low for large files
   - rewrites the CSV with `snake_case` headers, row by row
   - writes to a `.tmp` file and renames it at the end, so a crash never leaves a
     half-written output file.
4. **Record results.** Only the main thread writes to SQLite. A dataset's
   `modified` date is saved only after a successful download, so a failed
   download is retried automatically on the next run.

### Header conversion

`"Patients’ rating of the facility linear mean score"` →
`patients_rating_of_the_facility_linear_mean_score`

Steps:
1. Remove straight and curly apostrophes.
2. Normalise Unicode (`é` → `e`).
3. Split camelCase.
4. Turn every run of non-alphanumeric characters into `_`.
5. Trim leading and trailing underscores, and lowercase.

Duplicate names get a suffix (`_2`), empty names become `column_N`, and names
that would start with a digit get a `col_` prefix.

### Metadata tables (`job_state.db`)

| Table | Contents |
|---|---|
| `runs` | One row per run: start/end time, status (`success` / `partial` / `failed`), counts found / downloaded / skipped / failed |
| `datasets` | One row per dataset: last successfully downloaded `modified` date, URL, output file, row count |
| `run_details` | Per-run, per-dataset action (`downloaded` / `skipped` / `failed`) and message |

Example query: `sqlite3 job_state.db "select * from runs order by run_id desc limit 5"`

### Robustness

- HTTP retries with exponential backoff on 429 and 5xx responses; one `requests.Session` per thread.
- data.cms.gov's bot protection answers HTTP 403 to some client signatures (including Python's default
  `python-requests` User-Agent). The job tries a short list of request-header profiles on the metastore
  call, logs which one was accepted, and uses it for every download in that run.
- Files that aren't valid UTF-8 are read as Windows-1252 instead; a UTF-8 BOM is stripped.
- Exit code: `0` = all good, `2` = some datasets failed (they are retried next run), `1` = metastore unreachable.

## Scheduling (daily)

**Linux (cron)**, every day at 6:00 AM:
```
0 6 * * * cd /path/to/cms_hospitals && /path/to/.venv/bin/python cms_hospitals_job.py >> cron.log 2>&1
```

**Windows (Task Scheduler)**:
```
schtasks /Create /SC DAILY /ST 06:00 /TN "CMS Hospitals" ^
  /TR "C:\path\to\.venv\Scripts\python.exe C:\path\to\cms_hospitals\cms_hospitals_job.py"
```

The job is idempotent, so running it twice in a day just skips unchanged datasets.

## Tests

`python tests/test_job.py` starts a local mock of the CMS API and checks:
- the first run downloads everything
- a second run skips unchanged datasets
- a changed dataset and a previously failed dataset are downloaded next time
- a deleted output file is re-downloaded
- `--force` re-downloads everything
- header conversion, including the curly-apostrophe example and a Windows-1252 file

## Design notes and possible extensions

- `modified` is a date, not a timestamp. A dataset republished twice in one day
  would be picked up on the next day's run. Comparing HTTP `ETag` or
  `Last-Modified` headers could tighten this.
- Output is overwritten in place (latest snapshot). Writing into dated
  folders (`output/2026-12-01/...`) would keep history if needed.
- For much larger volumes, the CSV rewrite could move to a process pool, and
  the state DB could be swapped for a shared database.
