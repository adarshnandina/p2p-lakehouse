-- Datasets for the Databricks AI/BI dashboard "P2P Process Health".
-- In Databricks: Dashboards -> Create dashboard -> Data -> "Create from SQL",
-- paste one query per dataset, then add a widget for each on the Canvas.

-- [1] Headline counters (4 counter widgets: items, violation %, median days, automation %)
SELECT
  count(*)                                                    AS items,
  round(100 * avg(cast(flag_any_violation AS double)), 1)     AS any_violation_pct,
  round(percentile_approx(po_to_clear_days, 0.5), 1)          AS median_po_to_clear_days,
  round(100 * avg(automation_share), 1)                       AS automation_pct
FROM workspace.p2p.gold_case_metrics;

-- [2] Compliance by item category (bar chart: x = item_category, y = the three *_pct columns)
SELECT item_category, cases, po_after_invoice_pct, cleared_without_gr_pct, invoice_before_gr_pct, any_violation_pct
FROM workspace.p2p.gold_kpi_by_category
ORDER BY cases DESC;

-- [3] Monthly trend (line chart: x = month, y = cases_created; second chart y = median_po_to_clear_days)
SELECT month, cases_created, median_po_to_clear_days, any_violation_pct, rework_pct
FROM workspace.p2p.gold_kpi_monthly
WHERE month >= '2018-01-01' AND month < '2019-01-01'
ORDER BY month;

-- [4] Where is manual work? (bar chart: x = activity, y = manual_events) - automation candidates
SELECT activity, events, automated_pct, manual_events
FROM workspace.p2p.gold_activity_automation
ORDER BY manual_events DESC
LIMIT 10;

-- [5] Top process variants (table widget)
SELECT share_pct, cases, median_throughput_days, any_violation_pct, variant_length, variant
FROM workspace.p2p.gold_top_variants
ORDER BY cases DESC;

-- [6] Vendors with the most violations (table widget)
SELECT vendor, cases, violating_cases, any_violation_pct, po_after_invoice_pct, po_value_at_risk_eur
FROM workspace.p2p.gold_vendor_risk
ORDER BY violating_cases DESC;

-- [7] Data quality report (table widget)
SELECT rule, severity, failing_rows, failing_pct, action
FROM workspace.p2p.dq_report
ORDER BY severity, failing_rows DESC;
