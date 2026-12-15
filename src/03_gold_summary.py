# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: AI-ready wide summary table
# MAGIC
# MAGIC `gold_cu_quarterly_summary`: one row per credit union per quarter, with
# MAGIC business-named, typed, and commented columns. This is the table you point Genie at.
# MAGIC
# MAGIC The metric list below maps business names to NCUA account codes. When NCUA moves a
# MAGIC concept to a new code (it happens across form revisions), add the new code to the
# MAGIC front of that metric's list — values coalesce in list order — instead of touching SQL.
# MAGIC
# MAGIC Full rebuild every run: it reads only the mapped codes from the clustered long
# MAGIC table, so it stays cheap, and rebuilds pick up NCUA revisions automatically.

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

# (column_name, [account codes, coalesced in order], column comment)
METRICS: list[tuple[str, list[str], str]] = [
    # Membership
    ("current_members", ["083"],
     "Number of current members of the credit union at quarter end (NCUA acct 083)."),
    ("potential_members", ["084"],
     "Number of potential members in the credit union's field of membership (NCUA acct 084)."),
    # Balance sheet
    ("total_assets", ["010"],
     "Total assets in USD at quarter end (NCUA acct 010)."),
    ("total_loans", ["025B"],
     "Total loans and leases outstanding in USD at quarter end (NCUA acct 025B)."),
    ("total_shares_and_deposits", ["018"],
     "Total shares and deposits in USD at quarter end (NCUA acct 018)."),
    ("total_liabilities", ["LI0069"],
     "Total liabilities in USD at quarter end (NCUA acct LI0069; reported since the 2022 "
     "form revision — NULL in earlier quarters)."),
    ("total_liabilities_shares_and_equity", ["014"],
     "Total liabilities, shares, and equity in USD at quarter end (NCUA acct 014). Equals "
     "total assets by accounting identity."),
    ("total_cash_and_other_deposits", ["AS0009"],
     "Total cash and other deposits in USD (NCUA acct AS0009; 2022+ form revision)."),
    ("total_investment_securities", ["AS0013"],
     "Total investment securities in USD (NCUA acct AS0013; 2022+ form revision)."),
    ("total_other_investments", ["AS0017"],
     "Total other investments in USD (NCUA acct AS0017; 2022+ form revision)."),
    ("allowance_for_loan_losses", ["719"],
     "Allowance for loan and lease losses (or ACL under CECL) in USD (NCUA acct 719)."),
    # Income statement — NOTE: year-to-date, not quarterly
    ("ytd_total_interest_income", ["115"],
     "Total interest income in USD, YEAR-TO-DATE within the calendar year (NCUA acct 115). "
     "Resets each March quarter; difference successive quarters to get quarterly flow."),
    ("ytd_total_interest_expense", ["350"],
     "Total interest expense in USD, year-to-date (NCUA acct 350). Same YTD caveat."),
    ("ytd_total_non_interest_income", ["117"],
     "Total non-interest income (fees and other operating income) in USD, year-to-date "
     "(NCUA acct 117)."),
    ("ytd_total_non_interest_expense", ["671"],
     "Total non-interest (operating) expense in USD, year-to-date (NCUA acct 671)."),
    ("ytd_net_income", ["661A"],
     "Net income in USD, YEAR-TO-DATE within the calendar year (NCUA acct 661A). Resets "
     "each March quarter."),
    # Capital
    ("total_net_worth", ["997"],
     "Total net worth in USD at quarter end (NCUA acct 997)."),
    ("net_worth_ratio_pct", ["998"],
     "Net worth ratio in percent (net worth / total assets; NCUA acct 998)."),
    ("risk_based_capital_ratio_pct", ["RB0172"],
     "Risk-based capital ratio in percent (NCUA acct RB0172; complex credit unions, "
     "2022+ — NULL otherwise)."),
    # Asset quality
    ("delinquent_loans", ["041B"],
     "Total delinquent loans (60+ days past due) in USD at quarter end (NCUA acct 041B)."),
    ("ytd_charge_offs", ["550"],
     "Loan charge-offs in USD, year-to-date (NCUA acct 550)."),
    ("ytd_recoveries", ["551"],
     "Recoveries on charged-off loans in USD, year-to-date (NCUA acct 551)."),
]

ALL_CODES = sorted({code for _, codes, _ in METRICS for code in codes})

# COMMAND ----------

long_df = (
    spark.table(f"{FQ}.silver_call_report_long")
    .where(F.col("account_code").isin(ALL_CODES))
    .groupBy("cycle_date", "charter_number")
    .pivot("account_code", ALL_CODES)
    .agg(F.max("amount"))
)

cu = spark.table(f"{FQ}.silver_credit_union")

metric_cols = [
    F.coalesce(*[F.col(f"`{c}`") for c in codes]).alias(name)
    for name, codes, _ in METRICS
]

gold = (
    cu.join(long_df, ["cycle_date", "charter_number"], "left")
    .select(
        "cycle_date",
        F.year("cycle_date").alias("report_year"),
        F.quarter("cycle_date").alias("report_quarter"),
        "charter_number",
        "cu_type_code",
        "credit_union_name",
        "city",
        "state",
        "zip_code",
        "ncua_region_code",
        "peer_group_code",
        "peer_group_description",
        "year_opened",
        "charter_issue_state",
        "fed_rssd_id",
        "is_minority_deposit_institution",
        "field_of_membership_code",
        "limited_income_code",
        "branch_count",
        "branches_with_member_services",
        "branches_with_atm",
        "branches_with_drive_thru",
        "atm_count",
        *metric_cols,
    )
    # scale the two ratio accounts, which NCUA stores as basis-point style integers
    .withColumn("net_worth_ratio_pct", F.col("net_worth_ratio_pct") / 100)
    .withColumn("risk_based_capital_ratio_pct", F.col("risk_based_capital_ratio_pct") / 100)
    # Derived analytics
    # A credit union's potential membership is by definition a superset of its actual
    # membership, so current > potential is an invalid filing rather than a real ratio.
    # NCUA has 830 such rows (Tower CU, for one, reported 1 potential member against
    # 216,000 actual). Flag them and leave the ratio NULL instead of publishing a
    # 21,000,000% penetration that would top any ranking a user or Genie asks for. The
    # raw current_members / potential_members columns stay exactly as filed.
    .withColumn(
        "membership_filing_invalid",
        F.expr(
            "current_members IS NOT NULL AND potential_members IS NOT NULL "
            "AND potential_members < current_members"
        ),
    )
    .withColumn(
        "member_penetration_pct",
        F.when(F.col("membership_filing_invalid"), F.lit(None).cast("double")).otherwise(
            F.round(F.expr("try_divide(current_members, potential_members)") * 100, 4)
        ),
    )
    .withColumn(
        "loan_to_share_pct",
        F.round(F.expr("try_divide(total_loans, total_shares_and_deposits)") * 100, 4),
    )
    .withColumn(
        "delinquency_rate_pct",
        F.round(F.expr("try_divide(delinquent_loans, total_loans)") * 100, 4),
    )
    .withColumn(
        "ytd_return_on_assets_pct",
        F.round(F.expr("try_divide(ytd_net_income, total_assets)") * 100, 4),
    )
)

(
    gold.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD)
)
spark.sql(f"ALTER TABLE {GOLD} CLUSTER BY (cycle_date, state)")

print(f"{GOLD}: {spark.table(GOLD).count():,} rows")

# COMMAND ----------
# MAGIC %md ## Column + table comments (what makes this table AI/Genie-ready)

# COMMAND ----------

DIM_COMMENTS = {
    "cycle_date": "Quarter-end reporting date (e.g. 2024-12-31). One row per credit union per quarter.",
    "report_year": "Calendar year of the reporting quarter.",
    "report_quarter": "Calendar quarter number (1-4) of the reporting date.",
    "charter_number": "NCUA charter number — the stable unique identifier of a credit union across time. Join key.",
    "cu_type_code": "NCUA FOICU charter/insurance type: 1 = federal, 2 = federally insured state charter, 3 = non-federally insured state charter. NULL or other codes are unknown. Use 1 and 2 for federally insured system totals.",
    "credit_union_name": "Legal name of the credit union as reported to NCUA (names can change across quarters; charter_number is the stable key).",
    "city": "City of the credit union's headquarters.",
    "state": "Two-letter US state/territory code of the headquarters.",
    "zip_code": "5-digit ZIP code of the headquarters.",
    "ncua_region_code": "NCUA supervisory region number.",
    "peer_group_code": "NCUA peer group (1-6), an asset-size bucket.",
    "peer_group_description": "Human-readable asset-size bucket, e.g. 'Assets $100M-$500M'.",
    "year_opened": "Year the credit union was originally chartered/opened.",
    "charter_issue_state": "State where the charter was issued (federal charters show the HQ state).",
    "fed_rssd_id": "Federal Reserve RSSD identifier, for joining to Fed/FFIEC datasets. NULL in older quarters.",
    "is_minority_deposit_institution": "TRUE if NCUA designates the credit union a Minority Depository Institution (designation began ~2015).",
    "field_of_membership_code": "NCUA field-of-membership (TOM) code describing who is eligible to join.",
    "limited_income_code": "Low-income designation code (blank if not designated).",
    "branch_count": "Number of physical branch locations reported this quarter (0 before ~2010 when branch files began).",
    "branches_with_member_services": "Branches offering in-person member services.",
    "branches_with_atm": "Branches with an on-site ATM.",
    "branches_with_drive_thru": "Branches with a drive-thru.",
    "atm_count": "Number of ATMs reported this quarter (0 before the ATM file existed).",
    "member_penetration_pct": "current_members / potential_members * 100. Share of the eligible field of membership that has joined. NULL when the credit union filed more current members than potential members (an impossible figure — see membership_filing_invalid), so rankings on this column are safe to trust.",
    "membership_filing_invalid": "TRUE when the credit union reported fewer potential members than current members, which cannot be true — potential membership is by definition a superset. Affects 830 of 860,487 rows, including ~233 that report zero potential members. The raw member counts are left as filed; only member_penetration_pct is suppressed. Filter to these rows to inspect the bad filings.",
    "loan_to_share_pct": "total_loans / total_shares_and_deposits * 100. Lending intensity of the balance sheet.",
    "delinquency_rate_pct": "delinquent_loans / total_loans * 100.",
    "ytd_return_on_assets_pct": "ytd_net_income / total_assets * 100. Year-to-date ROA, NOT annualized — multiply by 4/quarter_number to annualize.",
}

TABLE_COMMENT = (
    "NCUA credit union call report — quarterly summary. GRAIN: one row per credit union "
    "(charter_number) per quarter (cycle_date), including all filers in the NCUA source. "
    "For federally insured system totals, use gold_cu_quarterly_federally_insured or filter "
    "cu_type_code to 1 and 2. Dollar amounts are whole USD as reported on NCUA Form 5300. "
    "IMPORTANT: columns prefixed ytd_ are year-to-date flows that reset every March quarter; "
    "difference successive quarters for quarterly flows. Balance-sheet and membership columns "
    "are point-in-time at quarter end. Some columns are NULL in eras before NCUA collected "
    "them (see column comments). Source: ncua.gov quarterly call report data. For account-"
    "level detail beyond these curated metrics, see silver_call_report_long joined to "
    "silver_account_dictionary."
)

spark.sql(f"COMMENT ON TABLE {GOLD} IS '{TABLE_COMMENT}'")

all_comments = dict(DIM_COMMENTS)
all_comments.update({name: comment for name, _, comment in METRICS})

for col_name, comment in all_comments.items():
    if col_name in spark.table(GOLD).columns:
        escaped = comment.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {GOLD} ALTER COLUMN {col_name} COMMENT '{escaped}'")

print(f"Applied comments to {len(all_comments)} columns")
