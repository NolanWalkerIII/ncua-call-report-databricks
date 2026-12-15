# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: clean, typed, drift-proof model
# MAGIC
# MAGIC Three tables:
# MAGIC * **`silver_credit_union`** — one row per credit union per quarter: identity,
# MAGIC   location, charter/peer-group attributes, branch + ATM counts. (The
# MAGIC   `CREDIT_UNION_CLEAN` logic from the original notebook, across all history.)
# MAGIC * **`silver_account_dictionary`** — every account code NCUA has ever reported, with
# MAGIC   its name/description and first/last quarter seen. This is what makes the long
# MAGIC   table self-describing for AI.
# MAGIC * **`silver_call_report_long`** — THE core fact: one row per (quarter, credit union,
# MAGIC   account code). Unpivoting every FS220* schedule means 30 years of column
# MAGIC   add/remove churn becomes new *rows*, not schema migrations.
# MAGIC
# MAGIC The quarter key everywhere is `CYCLE_DATE_END`, derived from the download period —
# MAGIC not the file's own `CYCLE_DATE` string, whose format drifts across decades
# MAGIC (`12/31/2023 0:00:00`, `6/30/1994`, ...).

# COMMAND ----------
# MAGIC %run ./_ncua_parameters

# COMMAND ----------

import json
import re

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("full_refresh", "false")

CATALOG = uc_name("catalog", dbutils.widgets.get("catalog"))
SCHEMA = uc_name("schema", dbutils.widgets.get("schema"))
FULL_REFRESH = parse_bool("full_refresh", dbutils.widgets.get("full_refresh"))
FQ = f"{CATALOG}.{SCHEMA}"

try:
    processed_periods = json.loads(
        dbutils.jobs.taskValues.get(taskKey="bronze", key="processed_periods", default="[]")
    )
except Exception:
    processed_periods = []

processed_periods = [parse_quarter("processed period", p) for p in processed_periods]

if not processed_periods and not FULL_REFRESH:
    dbutils.notebook.exit("No new quarters — silver skipped")


def col_or_null(df: DataFrame, name: str, alias: str | None = None):
    """Select a column that may not exist in older vintages of a source file."""
    alias = alias or name
    return (F.col(name) if name in df.columns else F.lit(None).cast("string")).alias(alias)


def first_existing(df: DataFrame, candidates: list[str]):
    for c in candidates:
        if c in df.columns:
            return F.col(c)
    return F.lit(None).cast("string")


def to_num(df: DataFrame, name: str, sql_type: str = "INT"):
    """Parse a bronze STRING column into a number, tolerating NCUA's formatting drift.

    Two traps this avoids: the 2016-03..2017-03 ATM files write charter numbers as
    '1000.00', which a direct cast to INT rejects under ANSI mode (failing the job) and
    a direct try_cast to INT silently turns into NULL — so parse through DOUBLE first.
    The outer try_cast then maps genuine junk to NULL instead of raising.
    """
    if name not in df.columns:
        return F.lit(None).cast(sql_type)
    return F.expr(f"try_cast(try_cast(`{name}` AS DOUBLE) AS {sql_type})")


def to_date_safe(df: DataFrame, name: str):
    """Parse NCUA date strings, whose format drifts by vintage: '1/1/1934 0:00:00',
    '1/1/34 0:00:00' (2-digit year in the 1990s files), and ISO. try_to_date returns
    NULL on a miss rather than failing the job under ANSI mode."""
    if name not in df.columns:
        return F.lit(None).cast("date")
    base = f"regexp_replace(`{name}`, '\\\\s+\\\\d+:\\\\d+:\\\\d+$', '')"
    return F.expr(
        f"coalesce(try_to_date({base}, 'M/d/yyyy'), "
        f"try_to_date({base}, 'M/d/yy'), try_to_date({base}, 'yyyy-MM-dd'))"
    )


# COMMAND ----------
# MAGIC %md ## silver_credit_union
# MAGIC Small dimension (~1.3M rows across all history) — full rebuild every run is the
# MAGIC simplest way to stay correct when NCUA revises past quarters.

# COMMAND ----------

foicu = spark.table(f"{FQ}.bronze_foicu")

# Older FOICU vintages lack RSSD, Peer_Group, IsMDI, CharterState, etc. — select defensively.
cu = foicu.select(
    F.col("CYCLE_DATE_END").alias("cycle_date"),
    to_num(foicu, "CU_NUMBER", "INT").alias("charter_number"),
    F.initcap(F.trim(first_existing(foicu, ["CU_NAME"]))).alias("credit_union_name"),
    to_num(foicu, "JOIN_NUMBER", "INT").alias("cu_internal_number"),
    to_num(foicu, "YEAR_OPENED", "INT").alias("year_opened"),
    to_date_safe(foicu, "ISSUE_DATE").alias("charter_issue_date"),
    col_or_null(foicu, "CHARTERSTATE").alias("charter_issue_state"),
    to_date_safe(foicu, "INSURED_DATE").alias("ncua_insured_date"),
    to_num(foicu, "RSSD", "BIGINT").alias("fed_rssd_id"),
    to_num(foicu, "CU_TYPE", "INT").alias("cu_type_code"),
    F.upper(F.trim(col_or_null(foicu, "CITY"))).alias("city"),
    F.upper(F.trim(col_or_null(foicu, "STATE"))).alias("state"),
    F.substring(F.trim(col_or_null(foicu, "ZIP_CODE")), 1, 5).alias("zip_code"),
    to_num(foicu, "REGION", "INT").alias("ncua_region_code"),
    col_or_null(foicu, "DISTRICT").alias("ncua_district"),
    col_or_null(foicu, "SE").alias("se_code"),
    col_or_null(foicu, "TOM_CODE").alias("field_of_membership_code"),
    col_or_null(foicu, "LIMITED_INC").alias("limited_income_code"),
    to_num(foicu, "PEER_GROUP", "INT").alias("peer_group_code"),
    F.upper(F.trim(col_or_null(foicu, "ISMDI"))).isin("1", "Y", "YES", "TRUE")
        .alias("is_minority_deposit_institution"),
).where(F.col("charter_number").isNotNull())

# NCUA files occasionally contain duplicate charter rows within a quarter — keep one.
w = Window.partitionBy("cycle_date", "charter_number").orderBy(F.lit(1))
cu = cu.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

cu = cu.withColumn(
    "peer_group_description",
    F.expr(
        """
        CASE peer_group_code
          WHEN 1 THEN 'Assets under $2M'
          WHEN 2 THEN 'Assets $2M-$10M'
          WHEN 3 THEN 'Assets $10M-$50M'
          WHEN 4 THEN 'Assets $50M-$100M'
          WHEN 5 THEN 'Assets $100M-$500M'
          WHEN 6 THEN 'Assets $500M and over'
        END
        """
    ),
)


def site_summary(table: str, prefix: str) -> DataFrame | None:
    """Branch/ATM location files only exist from ~2010 onward."""
    if not spark.catalog.tableExists(f"{FQ}.{table}"):
        return None
    df = spark.table(f"{FQ}.{table}")
    aggs = [F.count("*").alias(f"{prefix}_count")]
    if prefix == "branch":
        for src, dst in [
            ("MEMBERSERVICES", "branches_with_member_services"),
            ("ATM", "branches_with_atm"),
            ("DRIVETHRU", "branches_with_drive_thru"),
        ]:
            if src in df.columns:
                aggs.append(F.sum(to_num(df, src, "INT")).alias(dst))
    return (
        df.groupBy(
            F.col("CYCLE_DATE_END").alias("cycle_date"),
            to_num(df, "CU_NUMBER", "INT").alias("charter_number"),
        ).agg(*aggs)
    )


branches = site_summary("bronze_branch_locations", "branch")
atms = site_summary("bronze_atm_locations", "atm")

if branches is not None:
    cu = cu.join(branches, ["cycle_date", "charter_number"], "left")
if atms is not None:
    cu = cu.join(atms, ["cycle_date", "charter_number"], "left")

for c in ["branch_count", "branches_with_member_services", "branches_with_atm",
          "branches_with_drive_thru", "atm_count"]:
    if c in cu.columns:
        cu = cu.withColumn(c, F.coalesce(F.col(c).cast("int"), F.lit(0)))
    else:
        cu = cu.withColumn(c, F.lit(0))

(
    cu.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("cycle_date")
    .saveAsTable(f"{FQ}.silver_credit_union")
)
print(f"silver_credit_union: {spark.table(f'{FQ}.silver_credit_union').count():,} rows")

# COMMAND ----------
# MAGIC %md ## silver_account_dictionary

# COMMAND ----------

acct_desc = spark.table(f"{FQ}.bronze_acct_desc")

code_col = first_existing(acct_desc, ["ACCOUNT", "ACCT", "ACCT_CODE", "ACCOUNTCODE"])
name_col = first_existing(acct_desc, ["ACCTNAME", "ACCT_NAME", "ACCOUNT_NAME", "NAME"])
desc_col = first_existing(acct_desc, ["ACCTDESC", "ACCT_DESC", "DESCRIPTION", "DESC"])
table_col = first_existing(acct_desc, ["TABLENAME", "TABLE_NAME", "FORM", "TABLE"])

dictionary = (
    acct_desc.select(
        # Account codes appear both as 'ACCT_010' and '010' across sources — normalize
        # to the bare code so it joins to silver_call_report_long.account_code.
        F.regexp_replace(F.upper(F.trim(code_col)), r"^ACCT[_]?", "").alias("account_code"),
        F.trim(name_col).alias("account_name"),
        F.trim(desc_col).alias("account_description"),
        F.upper(F.trim(table_col)).alias("source_table"),
        F.col("CYCLE_DATE_END").alias("cycle_date"),
    )
    .where("account_code IS NOT NULL AND account_code <> ''")
    .groupBy("account_code")
    .agg(
        # Descriptions get refined over time — keep the most recent wording.
        F.max_by("account_name", "cycle_date").alias("account_name"),
        F.max_by("account_description", "cycle_date").alias("account_description"),
        F.max_by("source_table", "cycle_date").alias("source_table"),
        F.min("cycle_date").alias("first_reported_quarter"),
        F.max("cycle_date").alias("last_reported_quarter"),
    )
)

(
    dictionary.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{FQ}.silver_account_dictionary")
)
print(f"silver_account_dictionary: {spark.table(f'{FQ}.silver_account_dictionary').count():,} codes")

# COMMAND ----------
# MAGIC %md ## silver_call_report_long
# MAGIC Incremental per quarter (replaceWhere); `full_refresh=true` rebuilds all history.

# COMMAND ----------

LONG_TABLE = f"{FQ}.silver_call_report_long"

bronze_fs_tables = sorted(
    t.name
    for t in spark.catalog.listTables(f"{CATALOG}.{SCHEMA}")
    if re.fullmatch(r"bronze_fs220[a-z]?", t.name)
)
print(f"Unpivoting {len(bronze_fs_tables)} FS220 schedules: {bronze_fs_tables}")

if FULL_REFRESH or not spark.catalog.tableExists(LONG_TABLE):
    period_dates = None  # everything
else:
    period_dates = [
        f"{p}-{ {'03': 31, '06': 30, '09': 30, '12': 31}[p[5:7]] }".replace(" ", "")
        for p in processed_periods
    ]

parts = []
for t in bronze_fs_tables:
    df = spark.table(f"{FQ}.{t}")
    if period_dates is not None:
        df = df.where(F.col("CYCLE_DATE_END").isin(period_dates))
    acct_cols = [c for c in df.columns if c.startswith("ACCT")]
    if not acct_cols or "CU_NUMBER" not in df.columns:
        continue
    long_df = (
        df.select("CYCLE_DATE_END", "CU_NUMBER", *acct_cols)
        .unpivot(
            ids=["CYCLE_DATE_END", "CU_NUMBER"],
            values=acct_cols,
            variableColumnName="acct_column",
            valueColumnName="raw_value",
        )
        .withColumn("source_table", F.lit(t.replace("bronze_", "").upper()))
    )
    parts.append(long_df)

long_all = parts[0]
for p in parts[1:]:
    long_all = long_all.unionByName(p)

long_all = (
    long_all.where("raw_value IS NOT NULL AND raw_value <> ''")
    .select(
        F.col("CYCLE_DATE_END").alias("cycle_date"),
        F.expr("try_cast(try_cast(CU_NUMBER AS DOUBLE) AS INT)").alias("charter_number"),
        F.regexp_replace("acct_column", r"^ACCT[_]?", "").alias("account_code"),
        F.expr("try_cast(raw_value AS DOUBLE)").alias("amount"),
        F.col("raw_value"),
        F.col("source_table"),
    )
    .where("charter_number IS NOT NULL")
    # The same account can appear in two schedules in transition quarters — keep one
    # deterministic row per (quarter, CU, account).
    .withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("cycle_date", "charter_number", "account_code")
            .orderBy("source_table")
        ),
    )
    .where("_rn = 1")
    .drop("_rn")
)

if spark.catalog.tableExists(LONG_TABLE) and period_dates is not None:
    dates_sql = ", ".join(f"'{d}'" for d in period_dates)
    (
        long_all.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"cycle_date IN ({dates_sql})")
        .saveAsTable(LONG_TABLE)
    )
else:
    (
        long_all.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(LONG_TABLE)
    )
    # Liquid clustering: quarter + account are the two predicates Genie/BI will filter on.
    spark.sql(f"ALTER TABLE {LONG_TABLE} CLUSTER BY (cycle_date, account_code)")

print("silver_call_report_long updated")
dbutils.jobs.taskValues.set(key="processed_periods", value=json.dumps(processed_periods))
