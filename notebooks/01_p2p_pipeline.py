# Databricks notebook source
# MAGIC %md
# MAGIC # P2P Lakehouse: process mining on SAP purchase-to-pay data
# MAGIC
# MAGIC **Source:** BPI Challenge 2019, a real SAP purchase-to-pay event log (~1.6M events, ~250k purchase order items).
# MAGIC
# MAGIC **Medallion flow (all Delta tables in Unity Catalog):**
# MAGIC
# MAGIC | Layer | Table | What it is |
# MAGIC |---|---|---|
# MAGIC | Bronze | `bronze_events` | Raw events as delivered (all strings) + ingestion metadata |
# MAGIC | Silver | `silver_events` | Typed, validated events that passed all error-level checks |
# MAGIC | Silver | `silver_events_quarantine` | Events that failed a check, with the reason |
# MAGIC | Silver | `silver_cases` | One row per purchase order item with its attributes |
# MAGIC | Silver | `dq_report` | Data-quality report: rule, severity, failing rows |
# MAGIC | Gold | `gold_case_metrics` | Per item: timings, rework, automation, variant, compliance flags |
# MAGIC | Gold | `gold_kpi_*`, `gold_top_variants`, `gold_activity_automation`, `gold_vendor_risk` | Dashboard-ready KPIs |
# MAGIC
# MAGIC Transformation logic lives in `src/p2p_pipeline.py` and is unit-tested with pytest; this notebook only orchestrates reads and writes.

# COMMAND ----------

import importlib
import os
import sys

from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
import p2p_pipeline as p2p
importlib.reload(p2p)

CATALOG = "workspace"
SCHEMA = "p2p"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw/bpi2019_events.parquet"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
spark.sql(f"USE {CATALOG}.{SCHEMA}")


def sql_str(text):
    """Escape a value for use inside a single-quoted SQL string."""
    return text.replace("\\", "\\\\").replace("'", "\\'")


def save(df, name, comment):
    """Overwrite a managed Delta table and document it in Unity Catalog."""
    (df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name))
    spark.sql(f"COMMENT ON TABLE {name} IS '{sql_str(comment)}'")
    print(f"wrote {CATALOG}.{SCHEMA}.{name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: land the raw data unchanged

# COMMAND ----------

raw = (
    spark.read.parquet(RAW_PATH)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

required = ["case_id", "event_idx", "activity", "event_ts_raw", p2p.CATEGORY_COL, p2p.VENDOR_COL]
missing = [c for c in required if c not in raw.columns]
if missing:
    raise ValueError(f"Missing columns {missing}. Available: {raw.columns}")

save(raw, "bronze_events", "Raw BPI 2019 SAP P2P events, all columns as strings, as delivered.")
bronze = spark.table("bronze_events")
print(f"{bronze.count():,} raw events")

# COMMAND ----------

# Sanity check: do the activity names match what the gold logic expects?
activity_counts = bronze.groupBy("activity").count().orderBy(F.desc("count"))
display(activity_counts)

found = {r["activity"] for r in activity_counts.collect()}
not_found = [a for a in p2p.EXPECTED_ACTIVITIES if a not in found]
assert not not_found, f"Expected activities not in data: {not_found}. Update the constants in p2p_pipeline.py."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: type, validate, quarantine

# COMMAND ----------

typed = p2p.type_events(bronze)
clean, quarantine, report = p2p.apply_dq(typed)

save(clean, "silver_events", "Typed and validated P2P events. Rows that failed error-level DQ rules are in silver_events_quarantine.")
save(quarantine, "silver_events_quarantine", "Events that failed at least one error-level DQ rule; see dq_errors.")
save(report, "dq_report", "Data-quality report: one row per rule with failing row counts.")

silver = spark.table("silver_events")
save(p2p.build_cases(silver), "silver_cases", "One row per purchase order item (case) with its SAP attributes.")

display(spark.table("dq_report"))

# COMMAND ----------

# What do the quarantined rows look like? (e.g. timestamps decades outside the PO year)
display(
    spark.table("silver_events_quarantine")
    .select("case_id", "activity", "event_ts_raw", "event_ts", "dq_errors")
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: process mining metrics and KPIs

# COMMAND ----------

cases = spark.table("silver_cases")
save(
    p2p.build_case_metrics(silver, cases),
    "gold_case_metrics",
    "One row per PO item: timings, rework, automation share, process variant, compliance flags.",
)
cm = spark.table("gold_case_metrics")

save(p2p.kpi_by_category(cm), "gold_kpi_by_category", "P2P KPIs per SAP item category (3-way, 2-way, consignment).")
save(p2p.kpi_monthly(cm), "gold_kpi_monthly", "P2P KPIs by month of PO creation.")
save(p2p.top_variants(cm, 20), "gold_top_variants", "Top 20 process variants (consecutive repeats collapsed).")
save(p2p.activity_automation(silver), "gold_activity_automation", "Per activity: share done by batch users vs humans.")
save(p2p.vendor_risk(cm), "gold_vendor_risk", "Vendors with the most compliance violations (min 50 items).")

# COMMAND ----------

# Column-level documentation for the most-used gold table
column_docs = {
    "po_to_clear_days": "Days from Create Purchase Order Item to the last Clear Invoice (null if not cleared).",
    "automation_share": "Share of this item's events executed by batch users (0-1).",
    "flag_po_after_invoice": "Vendor invoice dated before the PO was created (after-the-fact purchasing).",
    "flag_cleared_without_gr": "3-way-match item whose invoice was cleared without any goods receipt.",
    "flag_invoice_before_gr": "Item requiring GR-based invoicing whose invoice was booked before the goods receipt.",
    "variant": "Ordered activity sequence with consecutive repeats collapsed.",
}
for col, doc in column_docs.items():
    spark.sql(f"ALTER TABLE gold_case_metrics ALTER COLUMN {col} COMMENT '{sql_str(doc)}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Headline findings (copy these into the README)

# COMMAND ----------

summary = cm.agg(
    F.count(F.lit(1)).alias("items"),
    F.round(100 * F.avg(F.col("flag_any_violation").cast("double")), 1).alias("any_violation_pct"),
    F.round(100 * F.avg(F.col("flag_po_after_invoice").cast("double")), 1).alias("po_after_invoice_pct"),
    F.round(100 * F.avg(F.col("has_rework").cast("double")), 1).alias("rework_pct"),
    F.round(F.percentile_approx("po_to_clear_days", 0.5), 1).alias("median_po_to_clear_days"),
    F.round(F.sum(F.when(F.col("flag_any_violation"), F.col("po_value_eur"))) / F.sum("po_value_eur") * 100, 1)
    .alias("po_value_with_violation_pct"),
).first()
events_auto = silver.agg(F.round(100 * F.avg(F.col("is_batch_user").cast("double")), 1)).first()[0]
quarantined = spark.table("silver_events_quarantine").count()

print(f"- {summary['items']:,} purchase order items analysed; {quarantined:,} events quarantined by DQ checks")
print(f"- {summary['any_violation_pct']}% of items break at least one compliance rule "
      f"({summary['po_value_with_violation_pct']}% of PO value)")
print(f"- {summary['po_after_invoice_pct']}% were purchased after the fact (invoice before PO)")
print(f"- {summary['rework_pct']}% needed rework (price or quantity change)")
print(f"- Median PO-to-payment time: {summary['median_po_to_clear_days']} days")
print(f"- {events_auto}% of all events are executed by batch jobs")

# COMMAND ----------

display(spark.table("gold_kpi_by_category"))

# COMMAND ----------

display(spark.table("gold_activity_automation"))
