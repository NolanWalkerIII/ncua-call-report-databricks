# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — AI metadata: constraints, dictionary, convenience views, optimize
# MAGIC
# MAGIC Everything here exists to make Genie / LLM-generated SQL accurate:
# MAGIC * Primary-key constraints (informational, `RELY`) so the model knows the grain.
# MAGIC * A queryable `gold_data_dictionary` so "what does X mean" is answerable in SQL.
# MAGIC * `gold_cu_latest` — the most recent quarter, because most ad-hoc questions are
# MAGIC   "current state" questions and models otherwise forget to filter to one quarter.
# MAGIC * `gold_cu_quarterly_federally_insured` — the NCUA headline population.
# MAGIC * Comments on the silver layer so Genie can drill beyond the curated metrics.
# MAGIC * OPTIMIZE + statistics for query speed.

# COMMAND ----------
# MAGIC %run ./_ncua_parameters

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

CATALOG = uc_name("catalog", dbutils.widgets.get("catalog"))
SCHEMA = uc_name("schema", dbutils.widgets.get("schema"))
FQ = f"{CATALOG}.{SCHEMA}"
GOLD = f"{FQ}.gold_cu_quarterly_summary"

# COMMAND ----------
# MAGIC %md ## Silver-layer comments

# COMMAND ----------

spark.sql(
    f"""COMMENT ON TABLE {FQ}.silver_call_report_long IS
    'Every account value every US credit union reported to NCUA, 1994-present, in long form.
     GRAIN: one row per cycle_date (quarter end) x charter_number x account_code. Join
     account_code to silver_account_dictionary for the meaning of each account. amount is
     the numeric value (whole USD for dollar accounts, counts for count accounts); raw_value
     preserves the original text. Income/expense accounts are year-to-date within the
     calendar year. Use this table when a question needs an account that is not already a
     column of gold_cu_quarterly_summary.'"""
)

spark.sql(
    f"""COMMENT ON TABLE {FQ}.silver_account_dictionary IS
    'Dictionary of every NCUA call report account code: name, description, source FS220
     schedule, and the first/last quarter the account was reported. Join to
     silver_call_report_long.account_code.'"""
)

spark.sql(
    f"""COMMENT ON TABLE {FQ}.silver_credit_union IS
    'Credit union identity and profile per quarter: name, HQ location, charter attributes,
     peer group, branch and ATM counts. GRAIN: one row per cycle_date x charter_number.'"""
)

# COMMAND ----------
# MAGIC %md ## Primary keys (informational, RELY) — teaches Genie the grain and join paths

# COMMAND ----------


def set_pk(table: str, name: str, cols: list[str]) -> None:
    try:
        for c in cols:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {c} SET NOT NULL")
        spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
        spark.sql(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} "
            f"PRIMARY KEY ({', '.join(cols)}) RELY"
        )
        print(f"PK set on {table}: ({', '.join(cols)})")
    except Exception as e:
        print(f"WARNING: could not set PK on {table}: {e}")


set_pk(GOLD, "pk_gold_cu_quarterly_summary", ["cycle_date", "charter_number"])
set_pk(f"{FQ}.silver_credit_union", "pk_silver_credit_union", ["cycle_date", "charter_number"])
set_pk(f"{FQ}.silver_account_dictionary", "pk_silver_account_dictionary", ["account_code"])
set_pk(
    f"{FQ}.silver_call_report_long",
    "pk_silver_call_report_long",
    ["cycle_date", "charter_number", "account_code"],
)

# Foreign keys: long fact -> dictionary and dim
for name, table, cols, ref in [
    ("fk_long_account", f"{FQ}.silver_call_report_long", "account_code",
     f"{FQ}.silver_account_dictionary(account_code)"),
    ("fk_gold_cu", GOLD, "cycle_date, charter_number",
     f"{FQ}.silver_credit_union(cycle_date, charter_number)"),
]:
    try:
        spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
        spark.sql(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} FOREIGN KEY ({cols}) REFERENCES {ref} RELY"
        )
        print(f"FK {name} set")
    except Exception as e:
        print(f"WARNING: could not set FK {name}: {e}")

# COMMAND ----------
# MAGIC %md ## Queryable data dictionary

# COMMAND ----------

cols = spark.sql(f"DESCRIBE TABLE {GOLD}").where(
    "col_name NOT LIKE '#%' AND col_name <> '' AND data_type <> ''"
)
(
    cols.select(
        F.col("col_name").alias("column_name"),
        F.col("data_type"),
        F.col("comment").alias("description"),
    )
    .dropDuplicates(["column_name"])
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{FQ}.gold_data_dictionary")
)
spark.sql(
    f"""COMMENT ON TABLE {FQ}.gold_data_dictionary IS
    'Column-level documentation for gold_cu_quarterly_summary, queryable in SQL. Use it to
     answer questions about what a column means or which columns exist.'"""
)

# COMMAND ----------
# MAGIC %md ## Genie convenience views

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE VIEW {FQ}.gold_cu_latest
    COMMENT 'Most recent reported quarter only, including all filers. For federally insured
             totals, filter cu_type_code to 1 and 2 or use gold_cu_quarterly_federally_insured.'
    AS
    SELECT * FROM {GOLD}
    WHERE cycle_date = (SELECT MAX(cycle_date) FROM {GOLD})
    """
)

# Create once so scheduled reruns do not reset Unity Catalog grants on this view.
spark.sql(
    f"""
    CREATE VIEW IF NOT EXISTS {FQ}.gold_cu_quarterly_federally_insured
    COMMENT 'One row per federally insured credit union per quarter. Use for NCUA
             system headline counts and totals. Codes 1 and 2 only; all other codes
             and unknowns remain available in gold_cu_quarterly_summary.'
    WITH SCHEMA EVOLUTION
    AS
    SELECT * FROM {GOLD}
    WHERE cu_type_code IN (1, 2)
    """
)

# COMMAND ----------
# MAGIC %md ## Data quality checks
# MAGIC
# MAGIC Catches the failure mode that bit this pipeline twice: a source file whose format
# MAGIC differs from every other quarter (a tab delimiter, a missing header row) parses
# MAGIC "successfully" into rows whose key column is entirely NULL, so the quarter looks
# MAGIC loaded while holding no usable data. Any row here with `all_keys_null = true` means
# MAGIC that file needs a new parsing rule in `01_bronze_load.py`.

# COMMAND ----------

bronze_tables = [
    t.name for t in spark.catalog.listTables(f"{CATALOG}.{SCHEMA}")
    if t.name.startswith("bronze_") and "CU_NUMBER" in spark.table(f"{FQ}.{t.name}").columns
]

checks = None
for t in bronze_tables:
    part = (
        spark.table(f"{FQ}.{t}")
        .groupBy(F.col("_PERIOD").alias("period"))
        .agg(
            F.lit(t).alias("bronze_table"),
            F.count("*").alias("row_count"),
            F.count("CU_NUMBER").alias("parsed_key_count"),
        )
        .withColumn("all_keys_null", F.col("parsed_key_count") == 0)
        .select("bronze_table", "period", "row_count", "parsed_key_count", "all_keys_null")
    )
    checks = part if checks is None else checks.unionByName(part)

(
    checks.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{FQ}.gold_data_quality")
)
spark.sql(
    f"""COMMENT ON TABLE {FQ}.gold_data_quality IS
    'Per source file per quarter: rows loaded and how many parsed their CU_NUMBER key.
     all_keys_null = true means that quarter''s file parsed into unusable rows (usually an
     unexpected delimiter or a missing header row) and needs a parsing rule in the bronze
     loader. Use it to check whether a quarter is trustworthy before reporting on it.'"""
)

bad = spark.table(f"{FQ}.gold_data_quality").where("all_keys_null").collect()
if bad:
    for r in bad:
        print(f"DATA QUALITY FAILURE: {r['bronze_table']} {r['period']} — "
              f"{r['row_count']} rows, none with a parseable CU_NUMBER")
else:
    print("Data quality: every loaded quarter parsed its key column")

# COMMAND ----------
# MAGIC %md ## Optimize + stats

# COMMAND ----------

for t in ["silver_call_report_long", "silver_credit_union",
          "gold_cu_quarterly_summary"]:
    spark.sql(f"OPTIMIZE {FQ}.{t}")
    print(f"OPTIMIZE {t} done")

spark.sql(
    f"ANALYZE TABLE {GOLD} COMPUTE STATISTICS FOR COLUMNS cycle_date, charter_number, "
    f"state, total_assets, current_members"
)
print("Metadata pass complete")
