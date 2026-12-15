# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze: raw files → per-source Delta tables
# MAGIC
# MAGIC Loads every extracted quarter that is new this run (from the ingest task) into
# MAGIC `bronze_*` Delta tables — one table per NCUA source file type, partitioned by
# MAGIC `cycle_date`, everything as STRING.
# MAGIC
# MAGIC Historical data issues handled here:
# MAGIC * **File naming drift** — names, casing, and separators change across 30+ years
# MAGIC   (`AcctDesc.txt`, `Acct-DescTradeNames.txt`, `Credit Union Branch Information.txt`, ...).
# MAGIC   Files are classified by normalized (alphanumeric-only, uppercased) name patterns.
# MAGIC * **Schema drift** — account columns appear/disappear over the years. Bronze writes
# MAGIC   with `mergeSchema`; every column is STRING so merges never conflict on type.
# MAGIC * **Encoding** — older files contain Latin-1 characters in credit union names; files
# MAGIC   are read as ISO-8859-1 (a byte-safe superset for this data). UTF-8 BOMs are stripped
# MAGIC   from header names.
# MAGIC * **Missing sources** — ATM/branch/grants/trade-name files only exist in recent
# MAGIC   years, and early years ship fewer FS220 schedules. Absent files are simply skipped.
# MAGIC * **Embedded quotes/newlines** — grants and trade names contain quoted multiline
# MAGIC   values; reads use multiLine with quote escaping.
# MAGIC * **Reprocessing** — each quarter is written with `replaceWhere` on its
# MAGIC   `cycle_date`, so re-running a quarter (e.g. an NCUA "Revised" repost) is idempotent.

# COMMAND ----------
# MAGIC %run ./_ncua_parameters

# COMMAND ----------

import csv
import json
import os
import re
from datetime import date

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("volume", "raw")
dbutils.widgets.text("force_periods", "")
dbutils.widgets.text("full_refresh", "false")

CATALOG = uc_name("catalog", dbutils.widgets.get("catalog"))
SCHEMA = uc_name("schema", dbutils.widgets.get("schema"))
VOLUME = uc_name("volume", dbutils.widgets.get("volume"))
FORCE_PERIODS = parse_force_periods(dbutils.widgets.get("force_periods"))
FULL_REFRESH = parse_bool("full_refresh", dbutils.widgets.get("full_refresh"))

FQ = f"{CATALOG}.{SCHEMA}"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
MANIFEST = f"{FQ}.ingest_manifest"

# COMMAND ----------

# Ordered: first match wins, so specific patterns must precede their prefixes
# (FS220A before FS220, ACCTDESCGRANTS before ACCTDESC before nothing, etc.).
# Patterns are matched against the filename uppercased with all non-alphanumerics removed.
FILE_PATTERNS: list[tuple[str, str]] = (
    [
        ("ATM", "atm_locations"),
        ("ACCTDESCTRADENAMES", "acct_desc_tradenames"),
        ("ACCTDESCGRANTS", "acct_desc_grants"),
        ("ACCTDESCCUSO", "acct_desc_cuso"),
        ("ACCTDESC", "acct_desc"),
        ("ACCTDES", "acct_desc"),   # 1994-era 'Acct_Des.txt'
        ("CREDITUNIONBRANCH", "branch_locations"),
        ("FOICUDES", "foicu_desc"),
        ("FOICU", "foicu"),
        ("FS220CUSO", "fs220_cuso"),  # must precede FS220C letter match
    ]
    + [(f"FS220{l}", f"fs220{l.lower()}") for l in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"]
    + [
        ("FS220", "fs220"),
        ("GRANTS", "grants"),
        ("TRADENAMES", "tradenames"),
        ("README", None),   # layout notes — not tabular
        ("REPORT", None),   # pre-rendered report extracts — redundant with FS220*
    ]
)


def classify(filename: str) -> str | None:
    """Map a raw filename to a bronze table key, or None to skip.

    The extension must come off before normalizing: 'fs220.txt' otherwise reads as
    'FS220TXT', which contains 'FS220T' and steals the FS220T schedule's table.
    """
    stem = os.path.splitext(filename)[0]
    norm = re.sub(r"[^A-Z0-9]", "", stem.upper())
    for pattern, key in FILE_PATTERNS:
        if pattern in norm:
            return key
    print(f"  WARNING: could not classify '{filename}' — skipped")
    return None


def normalize_columns(df):
    """Uppercase, trim, strip BOM, and collapse non-alphanumerics to underscores.
    Deduplicates any resulting collisions so Delta never sees duplicate columns."""
    seen: dict[str, int] = {}
    new_names = []
    for c in df.columns:
        name = re.sub(r"[^A-Z0-9]+", "_", c.replace("﻿", "").strip().upper()).strip("_")
        name = name or "UNNAMED"
        if name in seen:
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 1
        new_names.append(name)
    return df.toDF(*new_names)


def quarter_end(period: str) -> date:
    y, m = int(period[:4]), int(period[5:7])
    return date(y, m, {3: 31, 6: 30, 9: 30, 12: 31}[m])


def first_line(path: str) -> str:
    with open(path, encoding="ISO-8859-1", errors="replace") as f:
        return f.readline()


def sniff_delimiter(path: str) -> str:
    """NCUA is not consistent about delimiters: 2017-06 ATM.txt and 2014-09 TradeNames.txt
    are tab-separated while every other quarter's copy is comma-separated. Read as CSV,
    such a file collapses into a single column and loses all its data silently."""
    line = first_line(path)
    counts = {d: line.count(d) for d in (",", "\t", "|", ";")}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else ","


def looks_like_header(path: str, sep: str) -> bool:
    """True when the first line holds column names rather than data. NCUA's 1996-09
    FS220B.txt ships with no header row at all, so reading it with header=True would
    consume a credit union's data as the column names."""
    fields = next(csv.reader([first_line(path)], delimiter=sep), [])
    if not fields:
        return True
    named = sum(1 for f in fields if re.fullmatch(r"[A-Za-z][A-Za-z0-9_ ]*", f.strip()))
    return named >= max(2, len(fields) * 0.5)


HEADER_CACHE: dict[str, list[str]] = {}


def borrowed_header(table_key: str, n_fields: int) -> list[str] | None:
    """Column names for a headerless file, taken from another quarter of the same source:
    one loaded earlier in this run, else the existing bronze table. Only used when the
    field count matches exactly, so columns cannot silently shift position."""
    cached = HEADER_CACHE.get(table_key)
    if cached and len(cached) == n_fields:
        return cached
    table = f"{FQ}.bronze_{table_key}"
    if spark.catalog.tableExists(table):
        cols = [
            c for c in spark.table(table).columns
            if not c.startswith("_") and c != "CYCLE_DATE_END"
        ]
        if len(cols) == n_fields:
            return cols
    return None


# COMMAND ----------

# Which quarters to load: new downloads from the ingest task, plus forced, or everything
# on full_refresh.
try:
    new_periods = json.loads(
        dbutils.jobs.taskValues.get(taskKey="ingest", key="new_periods", default="[]")
    )
except Exception:
    new_periods = []

downloaded = {
    r["period"]
    for r in spark.table(MANIFEST).where("status = 'downloaded'").select("period").collect()
}

if FULL_REFRESH:
    periods = sorted(downloaded)
elif FORCE_PERIODS == "all":
    periods = sorted(downloaded)
else:
    periods = sorted((set(new_periods) | FORCE_PERIODS) & downloaded)
periods = [parse_quarter("processed period", p) for p in periods]

print(f"Bronze loading {len(periods)} quarters: {periods}")
dbutils.jobs.taskValues.set(key="processed_periods", value=json.dumps(periods))
if not periods:
    dbutils.notebook.exit("No new quarters — bronze skipped")

# COMMAND ----------


def load_file(path: str, table_key: str, cycle: date, period: str) -> None:
    sep = sniff_delimiter(path)
    read_opts = dict(
        inferSchema=False,          # bronze is all-string by design
        encoding="ISO-8859-1",      # byte-safe for 1994-era Latin-1 names
        sep=sep,
        quote='"',
        escape='"',
        multiLine=True,             # grants/trade names embed newlines in quotes
        mode="PERMISSIVE",
    )

    if looks_like_header(path, sep):
        df = normalize_columns(spark.read.csv(path, header=True, **read_opts))
        HEADER_CACHE[table_key] = list(df.columns)
    else:
        n_fields = len(next(csv.reader([first_line(path)], delimiter=sep), []))
        names = borrowed_header(table_key, n_fields)
        if names is None:
            print(f"  SKIPPED {os.path.basename(path)}: no header row and no {n_fields}-column "
                  f"header available from another quarter of bronze_{table_key}")
            return
        df = spark.read.csv(path, header=False, **read_opts).toDF(*names)
        print(f"  {os.path.basename(path)}: headerless, borrowed {n_fields} column names")
    df = (
        df.withColumn("CYCLE_DATE_END", F.lit(cycle.isoformat()).cast("date"))
        .withColumn("_PERIOD", F.lit(period))
        .withColumn("_SOURCE_FILE", F.lit(os.path.basename(path)))
        .withColumn("_LOADED_AT", F.current_timestamp())
    )

    table = f"{FQ}.bronze_{table_key}"
    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"CYCLE_DATE_END = '{cycle.isoformat()}'")
    )
    if not spark.catalog.tableExists(table):
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("CYCLE_DATE_END")
            .saveAsTable(table)
        )
        spark.sql(
            f"COMMENT ON TABLE {table} IS 'Raw NCUA {table_key} file, one partition per "
            f"reporting quarter (CYCLE_DATE_END). All source columns kept as STRING; typing "
            f"and cleaning happen in silver.'"
        )
    else:
        writer.saveAsTable(table)


for period in periods:
    extract_dir = f"{VOLUME_ROOT}/extracted/{period}"
    if not os.path.isdir(extract_dir):
        print(f"[{period}] extract dir missing — skipped")
        continue
    cycle = quarter_end(period)
    print(f"[{period}] loading files from {extract_dir}")
    for fname in sorted(os.listdir(extract_dir)):
        key = classify(fname)
        if key is None:
            continue
        try:
            load_file(f"{extract_dir}/{fname}", key, cycle, period)
            print(f"  {fname} -> bronze_{key}")
        except Exception as e:
            # One bad file must not sink a 30-year backfill; surface it loudly instead.
            print(f"  ERROR loading {fname} -> bronze_{key}: {e}")

print("Bronze load complete")
