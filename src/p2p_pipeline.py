"""
P2P Lakehouse - transformation logic (bronze -> silver -> gold).

Pure PySpark DataFrame functions: no table reads/writes here. The Databricks
notebook handles I/O, so this module can be unit-tested locally with pytest.
Only DataFrame APIs are used (no RDDs, no .cache()), so it runs on Databricks
serverless / Free Edition.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# --- Activity names in the BPI Challenge 2019 log (SAP purchase-to-pay) ------
ACT_CREATE_PO = "Create Purchase Order Item"
ACT_VENDOR_INVOICE = "Vendor creates invoice"
ACT_GR = "Record Goods Receipt"
ACT_IR = "Record Invoice Receipt"
ACT_CLEAR = "Clear Invoice"
ACT_CHANGE_PRICE = "Change Price"
ACT_CHANGE_QTY = "Change Quantity"
ACT_REMOVE_BLOCK = "Remove Payment Block"
EXPECTED_ACTIVITIES = [
    ACT_CREATE_PO, ACT_VENDOR_INVOICE, ACT_GR, ACT_IR, ACT_CLEAR,
    ACT_CHANGE_PRICE, ACT_CHANGE_QTY, ACT_REMOVE_BLOCK,
]

# --- Column names produced by scripts/xes_to_parquet.py ----------------------
CATEGORY_COL = "case_item_category"   # e.g. "3-way match, invoice after GR"
VENDOR_COL = "case_vendor"
NET_WORTH_COL = "cumulative_net_worth_eur"

# POs in the log were created in 2018; follow-up events run into 2019.
# Anything far outside this window is a source-system data error.
VALID_TS_FROM = "2017-01-01"
VALID_TS_TO = "2020-01-01"


def _bool(col):
    """Null-safe boolean: comparisons with nulls become False, not null."""
    return F.coalesce(col, F.lit(False))


# ============================================================================
# SILVER: typing and data quality
# ============================================================================
def type_events(bronze: DataFrame) -> DataFrame:
    """Cast raw string columns to proper types and add helper columns."""
    cols = set(bronze.columns)
    resource = F.col("resource") if "resource" in cols else F.lit(None).cast("string")
    if "user" in cols:
        resource = F.coalesce(resource, F.col("user"))
    resource = F.trim(resource)

    df = (
        bronze
        .withColumn("case_id", F.trim("case_id"))
        .withColumn("activity", F.trim("activity"))
        .withColumn("event_idx", F.col("event_idx").cast("int"))
        .withColumn("event_ts", F.to_timestamp("event_ts_raw"))
        .withColumn("resource", resource)
        .withColumn(
            "resource_missing",
            F.col("resource").isNull() | F.upper("resource").isin("NONE", ""),
        )
        .withColumn("is_batch_user", _bool(F.lower("resource").startswith("batch")))
    )
    if NET_WORTH_COL in cols:
        df = df.withColumn("net_worth_eur", F.col(NET_WORTH_COL).cast("double"))
    else:
        df = df.withColumn("net_worth_eur", F.lit(None).cast("double"))
    return df


def dq_rules(df: DataFrame):
    """Data-quality rules as (name, severity, 'row is bad' condition).

    error   -> row goes to quarantine, excluded from silver
    warning -> row is kept, but flagged in dq_warnings
    """
    dup_window = Window.partitionBy("case_id", "activity", "event_ts", "resource")
    return [
        ("missing_case_id", "error", F.col("case_id").isNull() | (F.col("case_id") == "")),
        ("missing_activity", "error", F.col("activity").isNull() | (F.col("activity") == "")),
        ("timestamp_unparseable", "error", F.col("event_ts").isNull()),
        ("timestamp_out_of_range", "error",
         _bool((F.col("event_ts") < F.lit(VALID_TS_FROM).cast("timestamp"))
               | (F.col("event_ts") >= F.lit(VALID_TS_TO).cast("timestamp")))),
        ("resource_missing", "warning", F.col("resource_missing")),
        ("negative_net_worth", "warning", _bool(F.col("net_worth_eur") < 0)),
        ("possible_duplicate_event", "warning", F.count(F.lit(1)).over(dup_window) > 1),
    ]


def apply_dq(typed: DataFrame):
    """Split events into (clean, quarantine, report).

    report: one row per rule with how many rows failed it - this is the data
    quality report you'd hand to a client.
    """
    rules = dq_rules(typed)

    def failed(severity):
        tags = [F.when(cond, F.lit(name)) for name, sev, cond in rules if sev == severity]
        return F.filter(F.array(*tags), lambda x: x.isNotNull())

    flagged = typed.withColumn("dq_errors", failed("error")).withColumn("dq_warnings", failed("warning"))
    clean = flagged.where(F.size("dq_errors") == 0)
    quarantine = flagged.where(F.size("dq_errors") > 0)

    agg_exprs = [F.count(F.lit(1)).alias("_total")]
    for name, sev, _ in rules:
        col = "dq_errors" if sev == "error" else "dq_warnings"
        agg_exprs.append(F.sum(F.array_contains(col, name).cast("int")).alias(name))
    counts = flagged.agg(*agg_exprs).first().asDict()
    total = counts.pop("_total")

    report = typed.sparkSession.createDataFrame(
        [
            (name, sev, int(counts[name] or 0), round(100.0 * (counts[name] or 0) / max(total, 1), 4),
             "quarantined" if sev == "error" else "kept, flagged")
            for name, sev, _ in rules
        ],
        "rule string, severity string, failing_rows long, failing_pct double, action string",
    )
    return clean, quarantine, report


def build_cases(silver_events: DataFrame) -> DataFrame:
    """One row per case (= purchase order item) with its case attributes."""
    case_cols = ["case_id"] + [c for c in silver_events.columns if c.startswith("case_") and c != "case_id"]
    return silver_events.select(*case_cols).dropDuplicates(["case_id"])


# ============================================================================
# GOLD: process mining metrics per case + KPI tables
# ============================================================================
def _first_ts(activity):
    return F.min(F.when(F.col("activity") == activity, F.col("event_ts")))


def _count(activity):
    return F.sum(F.when(F.col("activity") == activity, 1).otherwise(0))


def _days(end, start):
    return (F.unix_timestamp(end) - F.unix_timestamp(start)) / 86400.0


def build_case_metrics(silver_events: DataFrame, cases: DataFrame) -> DataFrame:
    """Event log -> one row per case with timings, rework, automation,
    process variant and compliance flags."""
    per_case = silver_events.groupBy("case_id").agg(
        F.count(F.lit(1)).alias("n_events"),
        F.countDistinct("activity").alias("n_distinct_activities"),
        F.min("event_ts").alias("first_event_ts"),
        F.max("event_ts").alias("last_event_ts"),
        _first_ts(ACT_CREATE_PO).alias("po_created_ts"),
        _first_ts(ACT_VENDOR_INVOICE).alias("vendor_invoice_ts"),
        _first_ts(ACT_GR).alias("first_gr_ts"),
        _first_ts(ACT_IR).alias("first_ir_ts"),
        F.max(F.when(F.col("activity") == ACT_CLEAR, F.col("event_ts"))).alias("last_clear_ts"),
        _count(ACT_GR).alias("n_goods_receipts"),
        _count(ACT_IR).alias("n_invoice_receipts"),
        _count(ACT_CHANGE_PRICE).alias("n_price_changes"),
        _count(ACT_CHANGE_QTY).alias("n_quantity_changes"),
        _count(ACT_REMOVE_BLOCK).alias("n_payment_block_removals"),
        F.avg(F.col("is_batch_user").cast("double")).alias("automation_share"),
        F.max(F.when(F.col("activity") == ACT_CREATE_PO, F.col("net_worth_eur"))).alias("po_value_eur"),
        F.sort_array(F.collect_list(F.struct("event_ts", "event_idx", "activity"))).alias("_seq"),
    )

    # Process variant: ordered activities, consecutive repeats collapsed
    # (100 goods receipts in a row count as one step).
    per_case = (
        per_case
        .withColumn("_acts", F.col("_seq.activity"))
        .withColumn("_acts", F.expr("filter(_acts, (x, i) -> i = 0 OR x != _acts[i - 1])"))
        .withColumn("variant", F.concat_ws(" -> ", "_acts"))
        .withColumn("variant_length", F.size("_acts"))
        .drop("_seq", "_acts")
    )

    m = per_case.join(cases, "case_id", "left")
    category = F.lower(F.col(CATEGORY_COL)) if CATEGORY_COL in m.columns else F.lit(None).cast("string")
    requires_gr = _bool(category.contains("3-way"))
    gr_before_invoice_required = _bool(category.contains("invoice after gr"))

    return (
        m
        .withColumn("throughput_days", _days("last_event_ts", "first_event_ts"))
        .withColumn("po_to_clear_days", _days("last_clear_ts", "po_created_ts"))
        .withColumn("is_open", F.col("last_clear_ts").isNull())
        .withColumn("has_rework", (F.col("n_price_changes") + F.col("n_quantity_changes")) > 0)
        # Compliance rule 1: invoice existed before the PO ("after-the-fact purchasing")
        .withColumn("flag_po_after_invoice", _bool(F.col("vendor_invoice_ts") < F.col("po_created_ts")))
        # Compliance rule 2: 3-way-match item paid although goods were never received
        .withColumn("flag_cleared_without_gr",
                    requires_gr & F.col("last_clear_ts").isNotNull() & F.col("first_gr_ts").isNull())
        # Compliance rule 3: "invoice after GR" item, but invoice was booked before goods arrived
        .withColumn("flag_invoice_before_gr",
                    gr_before_invoice_required & F.col("first_ir_ts").isNotNull()
                    & (F.col("first_gr_ts").isNull() | _bool(F.col("first_ir_ts") < F.col("first_gr_ts"))))
        .withColumn("flag_any_violation",
                    F.col("flag_po_after_invoice") | F.col("flag_cleared_without_gr")
                    | F.col("flag_invoice_before_gr"))
    )


def _rate(col):
    return F.round(100 * F.avg(F.col(col).cast("double")), 2)


def kpi_by_category(cm: DataFrame) -> DataFrame:
    return (
        cm.groupBy(F.col(CATEGORY_COL).alias("item_category"))
        .agg(
            F.count(F.lit(1)).alias("cases"),
            F.round(F.sum("po_value_eur"), 0).alias("po_value_eur"),
            F.round(F.percentile_approx("po_to_clear_days", 0.5), 1).alias("median_po_to_clear_days"),
            F.round(F.percentile_approx("po_to_clear_days", 0.9), 1).alias("p90_po_to_clear_days"),
            F.round(100 * F.avg("automation_share"), 2).alias("automation_pct"),
            _rate("has_rework").alias("rework_pct"),
            _rate("flag_po_after_invoice").alias("po_after_invoice_pct"),
            _rate("flag_cleared_without_gr").alias("cleared_without_gr_pct"),
            _rate("flag_invoice_before_gr").alias("invoice_before_gr_pct"),
            _rate("flag_any_violation").alias("any_violation_pct"),
            _rate("is_open").alias("open_pct"),
        )
        .orderBy(F.desc("cases"))
    )


def kpi_monthly(cm: DataFrame) -> DataFrame:
    month = F.date_trunc("month", F.coalesce("po_created_ts", "first_event_ts")).cast("date")
    return (
        cm.withColumn("month", month)
        .groupBy("month")
        .agg(
            F.count(F.lit(1)).alias("cases_created"),
            F.round(F.sum("po_value_eur"), 0).alias("po_value_eur"),
            F.round(F.percentile_approx("po_to_clear_days", 0.5), 1).alias("median_po_to_clear_days"),
            _rate("flag_any_violation").alias("any_violation_pct"),
            _rate("has_rework").alias("rework_pct"),
        )
        .orderBy("month")
    )


def top_variants(cm: DataFrame, n: int = 20) -> DataFrame:
    total = cm.count()
    return (
        cm.groupBy("variant", "variant_length")
        .agg(
            F.count(F.lit(1)).alias("cases"),
            F.round(F.percentile_approx("throughput_days", 0.5), 1).alias("median_throughput_days"),
            _rate("flag_any_violation").alias("any_violation_pct"),
        )
        .withColumn("share_pct", F.round(100.0 * F.col("cases") / F.lit(max(total, 1)), 2))
        .orderBy(F.desc("cases"))
        .limit(n)
    )


def activity_automation(silver_events: DataFrame) -> DataFrame:
    """Which steps are done by batch jobs vs. humans - where to automate next."""
    return (
        silver_events.groupBy("activity")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.countDistinct("case_id").alias("cases"),
            _rate("is_batch_user").alias("automated_pct"),
            _rate("resource_missing").alias("resource_missing_pct"),
        )
        .withColumn("manual_events", F.round(F.col("events") * (100 - F.col("automated_pct")) / 100).cast("long"))
        .orderBy(F.desc("events"))
    )


def vendor_risk(cm: DataFrame, min_cases: int = 50, n: int = 25) -> DataFrame:
    return (
        cm.groupBy(F.col(VENDOR_COL).alias("vendor"))
        .agg(
            F.count(F.lit(1)).alias("cases"),
            F.sum(F.col("flag_any_violation").cast("int")).alias("violating_cases"),
            _rate("flag_any_violation").alias("any_violation_pct"),
            _rate("flag_po_after_invoice").alias("po_after_invoice_pct"),
            F.round(F.sum(F.when(F.col("flag_any_violation"), F.col("po_value_eur"))), 0)
            .alias("po_value_at_risk_eur"),
        )
        .where(F.col("cases") >= min_cases)
        .orderBy(F.desc("violating_cases"))
        .limit(n)
    )
