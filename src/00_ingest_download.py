# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Ingest: download NCUA quarterly call report zips
# MAGIC
# MAGIC Downloads every quarter from `start_period` through the most recently completed
# MAGIC quarter (or `end_period`) from
# MAGIC `https://www.ncua.gov/files/publications/analysis/call-report-data-YYYY-MM.zip`,
# MAGIC extracts into the UC Volume, and records everything in `ingest_manifest`.
# MAGIC
# MAGIC Idempotent: quarters already downloaded are skipped. Quarters NCUA has not
# MAGIC published yet 404 and are recorded as `not_published`, then retried on the next run
# MAGIC (this is how the new quarter gets picked up automatically). NCUA occasionally
# MAGIC re-posts a quarter as "Revised" at the same URL — pass it in `force_periods` to
# MAGIC re-download and reprocess it.

# COMMAND ----------
# MAGIC %run ./_ncua_parameters

# COMMAND ----------

import json
import os
import shutil
import time
import urllib.request
import zipfile
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("volume", "raw")
dbutils.widgets.text("start_period", "1994-03")
dbutils.widgets.text("end_period", "")
dbutils.widgets.text("force_periods", "")

CATALOG = uc_name("catalog", dbutils.widgets.get("catalog"))
SCHEMA = uc_name("schema", dbutils.widgets.get("schema"))
VOLUME = uc_name("volume", dbutils.widgets.get("volume"))
START_PERIOD = parse_quarter("start_period", dbutils.widgets.get("start_period"))
END_PERIOD = dbutils.widgets.get("end_period").strip()
FORCE_PERIODS = parse_force_periods(dbutils.widgets.get("force_periods"))

FQ = f"{CATALOG}.{SCHEMA}"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
MANIFEST = f"{FQ}.ingest_manifest"

NCUA = "https://ncua.gov/files/publications"


def candidate_urls(period: str) -> list[str]:
    """NCUA changed URL conventions over the years; try each known pattern in order.
    2016-03+ : analysis/call-report-data-YYYY-MM.zip
    2015     : analysis/Call-Report-Data-YYYY-MM.zip (capitalized)
    1994-2015-03 : data-apps/QCRYYYYMM.zip (two 2010 quarters use '.Zip';
                   2013-06 was published as 5300Data0613Final.zip)"""
    yyyymm = period.replace("-", "")
    urls = [
        f"{NCUA}/analysis/call-report-data-{period}.zip",
        f"{NCUA}/analysis/Call-Report-Data-{period}.zip",
        f"{NCUA}/data-apps/QCR{yyyymm}.zip",
        f"{NCUA}/data-apps/QCR{yyyymm}.Zip",
    ]
    if period == "2013-06":
        urls.insert(0, f"{NCUA}/data-apps/5300Data0613Final.zip")
    return urls

# COMMAND ----------

today = datetime.now(timezone.utc).date()
latest_period = last_completed_quarter(today)
end_period = parse_quarter("end_period", END_PERIOD) if END_PERIOD else latest_period
all_periods = quarter_periods(START_PERIOD, end_period, latest_period)
forced = set(all_periods) if FORCE_PERIODS == "all" else FORCE_PERIODS
if forced - set(all_periods):
    raise ValueError("force_periods must be between start_period and end_period")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.{VOLUME}")

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {MANIFEST} (
      period        STRING  NOT NULL COMMENT 'Reporting quarter as YYYY-MM (MM in 03/06/09/12)',
      cycle_date    DATE    COMMENT 'Quarter-end date the files report on',
      url           STRING  COMMENT 'NCUA download URL for the quarter zip',
      status        STRING  COMMENT 'downloaded | not_published | failed',
      file_count    INT     COMMENT 'Number of files extracted from the zip',
      zip_bytes     BIGINT  COMMENT 'Size of the downloaded zip in bytes',
      downloaded_at TIMESTAMP,
      error         STRING
    )
    COMMENT 'Ingest ledger for NCUA quarterly call report zips. One row per quarter attempted.'
    """
)

# COMMAND ----------


def download(url: str, dest_path: str, retries: int = 3) -> int:
    """Download url to dest_path (UC Volume via FUSE). Returns byte count.
    Raises urllib.error.HTTPError with code 404 when the quarter is not published."""
    req = urllib.request.Request(
        url,
        headers={
            # ncua.gov rejects the default Python user agent
            "User-Agent": "Mozilla/5.0 (compatible; call-report-etl/1.0)",
            "Accept": "application/zip,application/octet-stream,*/*",
        },
    )
    last_err = None
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=300) as resp, open(dest_path, "wb") as f:
                shutil.copyfileobj(resp, f, length=1 << 20)
            return os.path.getsize(dest_path)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise
            last_err = e
        except Exception as e:  # transient network errors
            last_err = e
        time.sleep(5 * (attempt + 1))
    raise last_err


def extract(zip_path: str, out_dir: str) -> int:
    """Extract all regular files, flattened to their basename (some historical zips
    contain a nested folder). Returns number of files extracted."""
    os.makedirs(out_dir, exist_ok=True)
    count = 0
    with zipfile.ZipFile(zip_path) as zf:
        for member in zf.infolist():
            if member.is_dir():
                continue
            base = os.path.basename(member.filename)
            if not base:
                continue
            with zf.open(member) as src, open(os.path.join(out_dir, base), "wb") as dst:
                shutil.copyfileobj(src, dst, length=1 << 20)
            count += 1
    return count


# COMMAND ----------

already_downloaded = {
    r["period"]
    for r in spark.table(MANIFEST).where("status = 'downloaded'").select("period").collect()
}

todo = [p for p in all_periods if p not in already_downloaded or p in forced]
print(f"Range {START_PERIOD}..{end_period}: {len(all_periods)} quarters, "
      f"{len(already_downloaded)} already downloaded, {len(todo)} to attempt")

# COMMAND ----------

new_periods: list[str] = []

for period in todo:
    zip_dir = f"{VOLUME_ROOT}/zips"
    extract_dir = f"{VOLUME_ROOT}/extracted/{period}"
    os.makedirs(zip_dir, exist_ok=True)
    zip_path = f"{zip_dir}/call-report-data-{period}.zip"

    status, file_count, zip_bytes, error, url = "failed", None, None, None, None
    all_404 = True
    for candidate in candidate_urls(period):
        url = candidate
        try:
            zip_bytes = download(url, zip_path)
            # re-extract from scratch so forced re-downloads never leave stale files
            if os.path.isdir(extract_dir):
                shutil.rmtree(extract_dir)
            file_count = extract(zip_path, extract_dir)
            status, error = "downloaded", None
            new_periods.append(period)
            print(f"[{period}] {url} — {zip_bytes:,} bytes, {file_count} files")
            break
        except urllib.error.HTTPError as e:
            if e.code == 404:
                continue  # try the next URL pattern
            all_404, error = False, f"HTTP {e.code} at {url}"
        except Exception as e:
            all_404, error = False, f"{str(e)[:500]} at {url}"
    else:
        if all_404:
            status, error = "not_published", "HTTP 404 on all URL patterns"
            print(f"[{period}] not published (404 on all patterns)")
        else:
            print(f"[{period}] FAILED: {error}")

    spark.sql(
        f"""
        MERGE INTO {MANIFEST} t
        USING (SELECT
                 :period AS period,
                 CAST(:cycle_date AS DATE) AS cycle_date,
                 :url AS url,
                 :status AS status,
                 CAST(:file_count AS INT) AS file_count,
                 CAST(:zip_bytes AS BIGINT) AS zip_bytes,
                 current_timestamp() AS downloaded_at,
                 CAST(:error AS STRING) AS error) s
        ON t.period = s.period
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """,
        args={
            "period": period,
            "cycle_date": quarter_end_date(period),
            "url": url,
            "status": status,
            "file_count": file_count,
            "zip_bytes": zip_bytes,
            "error": error,
        },
    )

# COMMAND ----------

# Hand the list of newly landed quarters to the bronze task.
dbutils.jobs.taskValues.set(key="new_periods", value=json.dumps(sorted(new_periods)))
print(f"new_periods = {sorted(new_periods)}")

failed = [p for p in todo if p not in new_periods]
downloaded_total = spark.table(MANIFEST).where("status = 'downloaded'").count()
print(f"Manifest now has {downloaded_total} downloaded quarters. "
      f"Skipped/failed this run: {failed}")
