# NCUA Call Report ETL — Databricks Job

Production version of the `NCUA CALL REPORT ETL` notebook: a scheduled Databricks job
that downloads every quarterly NCUA call report (1994-03 → present), loads it into
Delta tables in Unity Catalog, and keeps them current each quarter — with a gold table
designed for Genie / AI-generated SQL.

## Architecture

```
NCUA website (call-report-data-YYYY-MM.zip, one per quarter)
   │  00_ingest_download   → UC Volume /Volumes/<cat>/<schema>/raw/ + ingest_manifest
   ▼
bronze_*                   one Delta table per source file (foicu, fs220..fs220z, atm,
   │                       branch_locations, acct_desc, grants, tradenames), all STRING,
   │  01_bronze_load       partitioned by quarter, schema-drift tolerant (mergeSchema)
   ▼
silver_credit_union        CU identity/profile per quarter (dim)
silver_account_dictionary  every account code ever reported + description + first/last seen
silver_call_report_long    THE fact: (quarter, charter_number, account_code, amount)
   │  02_silver_transform
   ▼
gold_cu_quarterly_summary  wide, commented, one row per CU per quarter, all filers
gold_cu_quarterly_federally_insured  view: NCUA federally insured population
gold_cu_latest             view: most recent quarter, all filers
gold_data_dictionary       column docs as a queryable table
gold_data_quality          per-file-per-quarter parse check; flags silent load failures
   03_gold_summary / 04_ai_metadata
```

Why a **long** silver fact: NCUA has added, removed, and renamed hundreds of account
columns over 30+ years. Unpivoting makes every era's data land as rows against a stable
4-column schema — no migrations, and any historical account is queryable by joining
`silver_account_dictionary`.

## Deploy to a Databricks workspace

Requires [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) v0.218+ (`brew
install databricks`), a Unity Catalog workspace, and either serverless jobs or an
uncommented job cluster in `resources/ncua_call_report_job.yml`.

**1. Authenticate** from this repository's root. Use a separate named profile for each
workspace and select it with `-p`:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile <env-name>
databricks catalogs list -p <env-name>
```

**2. Isolate the destinations.** The default catalog is `workspace` (override with
`--var="catalog=<name>"` when needed). The dev and prod targets default to
`ncua_call_report_dev` and `ncua_call_report_prod` respectively; each has its own
`raw` volume. Catalog, schema, and volume are deployment settings, not ordinary job
parameters. Keep the resolved dev and prod destinations distinct even when overriding
defaults. The pipeline overwrites tables in its target schema, so use a dedicated schema.

Use a dedicated job identity with access limited to the intended destinations, and
restrict who can edit or run the job. A separate deployment path alone does not isolate
Unity Catalog data. This release uses new schema defaults; for an existing deployment,
plan how to migrate or intentionally preserve the previous production destination.

**3. Validate and manually test one quarter in dev** before deploying production:

```bash
databricks bundle validate -t dev -p <env-name>
databricks bundle deploy -t dev -p <env-name>
databricks bundle run ncua_call_report_etl -t dev -p <env-name> --params start_period=2026-09,end_period=2026-09
```

Use the same catalog/schema overrides for validate, deploy, and run. Confirm the resolved
catalog, schema, and volume before running. After dev matches the reconciliation query
below, validate and deploy the prod target using its own profile and destination. The
default prod backfill (1994 to present) can take hours and use several GB.

**4. Opt in to scheduling.** Both targets ship with the schedule paused and no failure
notifications configured. After verifying a manual production run, enable the monthly
schedule deliberately using `--var="schedule_pause_status=UNPAUSED"` when deploying
prod. Configure an appropriate team notification destination in your own deployment
configuration, not in the upstream code.

### Requirements in the target workspace

- **Outbound internet access to `ncua.gov`.** The ingest task downloads directly from
  NCUA. A workspace with locked-down serverless egress will fail every download with a
  connection error rather than a 404 — check this first if nothing lands.
- **Permission to create** a schema and a volume in the chosen catalog (the job creates
  both if missing), plus job-creation rights.
- **Serverless jobs enabled**, or a job cluster defined — see the commented
  `job_clusters` block in `resources/ncua_call_report_job.yml`.

### Alternative: Databricks Git folders

You can instead clone the repo inside the workspace (**Workspace → Repos → Add Repo**)
and run the `src/` notebooks directly, setting the catalog and schema widgets explicitly. That skips the
CLI, but you get no job, no schedule, and no task-to-task parameter passing — the
notebooks hand each other the list of new quarters through `dbutils.jobs.taskValues`,
which only works inside a job run. Use Git folders for reading and editing the code in
the workspace UI; use the bundle to actually deploy it.

Once enabled, the monthly schedule keeps it current: NCUA publishes each quarter ~2-3
months after quarter end; the job attempts the next quarter's URL every month, records
`not_published` on 404, and loads it the first month it exists. No new data ⇒ near no-op.

### Job parameters

| Parameter | Default | Purpose |
|---|---|---|
| `start_period` | `1994-03` | Earliest quarter to load — raise it to shrink the backfill |
| `end_period` | auto | Pin the latest quarter (normally leave blank) |
| `force_periods` | `""` | Comma-separated quarters (or `all`) within the run’s date range to re-download and reprocess when NCUA posts a **Revised** file |
| `full_refresh` | `false` | Rebuild silver + gold from all of bronze |

Destination names must use letters, digits, and underscores, starting with a letter or
underscore. Periods must be valid quarter ends from 1994-03 to the last completed quarter.

Run the local parameter tests with `python3 -m unittest discover -s tests -v`.

## Historical data issues (and where they're handled)

| Issue | Handling |
|---|---|
| Download URL changed twice: `data-apps/QCRYYYYMM.zip` (1994 → 2015-03, with `.Zip` oddballs in 2010 and 2013-06 published as `5300Data0613Final.zip`), `analysis/Call-Report-Data-YYYY-MM.zip` (rest of 2015), `analysis/call-report-data-YYYY-MM.zip` (2016+) | `candidate_urls()` in `00` tries each known pattern per quarter |
| File names/casing/separators drift across decades (`Acct_Des.txt` in 1994, `AcctDesc.txt`, `Acct-DescTradeNames.txt`, `Credit Union Branch Information.txt`, nested folders in old zips) | Normalized-name pattern matching + zip flattening (`00`, `01`) |
| `fs220CUSO.txt` would false-match the FS220**C** pattern and overwrite real FS220C data | `FS220CUSO` pattern precedes the letter patterns; CUSO data lands in its own `bronze_fs220_cuso` (CUSO grain, excluded from the CU-level long fact) |
| `fs220.txt` (the main schedule) normalizes to `FS220TXT`, which contains `FS220T` — the base file silently landed in the FS220T table | `classify()` strips the file extension before normalizing |
| ATM files for 2016-03 → 2017-03 write charter numbers as `'1000.00'`; a direct cast fails the job under ANSI mode and a direct `try_cast` to INT silently NULLs them | `to_num()` parses through DOUBLE then `try_cast`s to the target type |
| Charter/insurance dates use 2-digit years in the 1990s files (`1/1/34 0:00:00`) | `to_date_safe()` tries `M/d/yyyy`, `M/d/yy`, then ISO via `try_to_date` |
| A few files are tab-separated while every other quarter's copy is comma-separated (2017-06 `ATM.txt`, 2014-09 `TradeNames.txt`) — read as CSV they collapse into one column and lose all their data silently | `sniff_delimiter()` picks the delimiter from the header line |
| 1996-09 `FS220B.txt` ships with **no header row**, so `header=True` eats a credit union's data as column names | `looks_like_header()` detects it; `borrowed_header()` takes names from an adjacent quarter's file, only when the field count matches exactly |
| Account columns appear/disappear across form revisions (e.g. the 2022 5300 overhaul: `LI0069`, `AS0009`, `RB0172`) | All-STRING bronze with `mergeSchema`; long-format silver; per-metric code lists coalesced in gold (`METRICS` in `03`) |
| Early years ship fewer FS220 schedules; ATM/branch/grants/trade-name files only exist in recent years | Missing files skipped; downstream columns NULL/0 with comments saying since when |
| Latin-1 characters in credit union names | Files read as ISO-8859-1; BOMs stripped from headers |
| `CYCLE_DATE` string format drifts (`12/31/2023 0:00:00` vs `6/30/1994`) | Canonical `cycle_date` derived from the download period, never parsed from the file |
| Embedded quotes/newlines in grants & trade names | `multiLine` CSV read with quote escaping |
| Duplicate CU rows within a quarter; same account in two schedules during transitions | Deterministic dedupe in silver |
| NCUA re-posts quarters as "Revised" at the same URL | `force_periods` re-download; every write is `replaceWhere`-idempotent per quarter |
| Income statement accounts are **year-to-date**, resetting each March | Columns named `ytd_*` with comments telling the model to difference quarters |
| 830 rows report more current members than potential members, or zero potential members — impossible, since potential membership is a superset (one credit union filed 1 potential against 216,000 actual, giving a 21,000,000% penetration that topped every ranking) | `membership_filing_invalid` flags them and `member_penetration_pct` is NULL for those rows; raw member counts left as filed |
| Ratio accounts stored ×100 (`998`, `RB0172`) | Scaled to true percent in gold |

## Pointing AI / Genie at it

Create a Genie space and add:

1. `gold_cu_quarterly_federally_insured` — use for NCUA system totals and federally
   insured peer comparisons. Filter to one quarter for counts and balance-sheet totals.
2. `gold_cu_quarterly_summary` — use for all filers, including non-federally insured
   charters and rows whose insurance type is unknown. `gold_cu_latest` covers the
   newest quarter with the same all-filer scope.
3. `silver_call_report_long` + `silver_account_dictionary` — long-tail questions about
   any of the thousands of account codes not curated into gold.
4. `gold_data_dictionary` — lets the model (and users) query the documentation itself.

The PK/FK constraints (`RELY`) declared in `04` give Genie the grain and join paths.
Useful Genie general instructions: *"charter_number identifies a credit union across
time; cycle_date is quarter end; ytd_ columns reset each March quarter — difference
them for quarterly flows; dollar values are whole USD."*

Sample questions that should work immediately:
- "Top 10 credit unions by total assets in the latest quarter"
- "Membership trend for Navy Federal since 2010"
- "Which states had the highest average delinquency rate in 2024?"
- "How many credit unions existed each year since 1994?" (consolidation story)

### Reconcile with NCUA's published headline totals

`cu_type_code` is the source FOICU classification: 1 = federal, 2 = federally insured
state charter, 3 = non-federally insured state charter. Missing or unrecognized types
are not counted in the federally insured view, but remain in broad Gold. For Genie,
prefer the filtered view for NCUA headline questions; only use the broader population
when the question explicitly calls for it.

After deploying the updated bundle, run the ETL to rebuild Gold and create the view.
If September is already loaded, no re-download is needed. In the target catalog/schema:

```sql
SELECT COUNT(DISTINCT charter_number) AS federally_insured_charters,
       SUM(total_assets) AS total_assets_usd
FROM gold_cu_quarterly_federally_insured
WHERE cycle_date = DATE '2026-09-30';
```

The [September 2026 bulk file](https://ncua.gov/files/publications/analysis/call-report-data-2026-09.zip)
contains 4,271 charters in total. The federally insured view should return 4,186
charters and $2,511,232,650,421 in assets for that source release.

## Extending the curated metrics

Add a row to `METRICS` in `src/03_gold_summary.py` (name, account code list, comment) —
the account code catalog is queryable in `silver_account_dictionary`. Rerun the job
(gold rebuilds fully each run). The original notebook's shares/loans/loan-loss detail
cells were stubs; that detail is already available via the long table.

## License

The code in this repository is licensed under the [Apache License, Version 2.0](LICENSE). This license applies to the bundle code, not to the public NCUA Call Report data it downloads.
