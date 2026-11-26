"""Unit tests for the silver/gold logic on a tiny hand-made event log.

Each case is built so we know exactly which compliance flags it must raise.
"""
import p2p_pipeline as p2p

COLS = ["case_id", "event_idx", "activity", "event_ts_raw", "resource",
        "cumulative_net_worth_eur", "case_item_category", "case_vendor"]

AFTER_GR = "3-way match, invoice after GR"
BEFORE_GR = "3-way match, invoice before GR"
TWO_WAY = "2-way match"


def ts(day, hour="10:00"):
    return f"2018-01-{day:02d}T{hour}:00.000+01:00"


ROWS = [
    # C1: clean 3-way match - no violations, fully compliant
    ("C1", "0", p2p.ACT_CREATE_PO, ts(1), "user_001", "100.0", AFTER_GR, "vendor_A"),
    ("C1", "1", p2p.ACT_GR, ts(3), "batch_01", "100.0", AFTER_GR, "vendor_A"),
    ("C1", "2", p2p.ACT_IR, ts(5), "user_002", "100.0", AFTER_GR, "vendor_A"),
    ("C1", "3", p2p.ACT_CLEAR, ts(9), "batch_02", "100.0", AFTER_GR, "vendor_A"),
    # C2: vendor invoiced before the PO existed + invoice booked before goods receipt
    ("C2", "0", p2p.ACT_VENDOR_INVOICE, ts(1), "NONE", "50.0", AFTER_GR, "vendor_B"),
    ("C2", "1", p2p.ACT_CREATE_PO, ts(4), "user_003", "50.0", AFTER_GR, "vendor_B"),
    ("C2", "2", p2p.ACT_IR, ts(5), "user_003", "50.0", AFTER_GR, "vendor_B"),
    ("C2", "3", p2p.ACT_GR, ts(6), "user_004", "50.0", AFTER_GR, "vendor_B"),
    ("C2", "4", p2p.ACT_GR, ts(6, "11:00"), "user_004", "50.0", AFTER_GR, "vendor_B"),
    # C3: 3-way match item paid without any goods receipt
    ("C3", "0", p2p.ACT_CREATE_PO, ts(2), "user_001", "70.0", BEFORE_GR, "vendor_A"),
    ("C3", "1", p2p.ACT_IR, ts(3), "user_001", "70.0", BEFORE_GR, "vendor_A"),
    ("C3", "2", p2p.ACT_CLEAR, ts(8), "batch_02", "70.0", BEFORE_GR, "vendor_A"),
    # C4: 2-way match with a price change (rework, but compliant)
    ("C4", "0", p2p.ACT_CREATE_PO, ts(2), "user_005", "30.0", TWO_WAY, "vendor_C"),
    ("C4", "1", p2p.ACT_CHANGE_PRICE, ts(3), "user_005", "35.0", TWO_WAY, "vendor_C"),
    ("C4", "2", p2p.ACT_IR, ts(4), "user_005", "35.0", TWO_WAY, "vendor_C"),
    ("C4", "3", p2p.ACT_CLEAR, ts(7), "batch_02", "35.0", TWO_WAY, "vendor_C"),
    # Bad rows: timestamp from 1948 and an unparseable timestamp -> quarantine
    ("C4", "4", p2p.ACT_IR, "1948-01-26T22:59:00.000+01:00", "user_005", "35.0", TWO_WAY, "vendor_C"),
    ("C1", "4", p2p.ACT_IR, "not-a-date", "user_002", "100.0", AFTER_GR, "vendor_A"),
]


def build(spark):
    bronze = spark.createDataFrame(ROWS, COLS)
    typed = p2p.type_events(bronze)
    clean, quarantine, report = p2p.apply_dq(typed)
    cases = p2p.build_cases(clean)
    cm = p2p.build_case_metrics(clean, cases)
    return clean, quarantine, report, cm


def by_case(cm):
    return {r["case_id"]: r for r in cm.collect()}


def test_timestamps_parse_with_offset(spark):
    typed = p2p.type_events(spark.createDataFrame(ROWS[:1], COLS))
    assert str(typed.first()["event_ts"]) == "2018-01-01 09:00:00"  # session TZ is UTC


def test_dq_quarantines_bad_timestamps(spark):
    clean, quarantine, report, _ = build(spark)
    assert quarantine.count() == 2
    assert clean.count() == len(ROWS) - 2
    rep = {r["rule"]: r["failing_rows"] for r in report.collect()}
    assert rep["timestamp_out_of_range"] == 1
    assert rep["timestamp_unparseable"] == 1
    assert rep["resource_missing"] == 1          # the "NONE" user
    assert rep["possible_duplicate_event"] == 0


def test_compliance_flags(spark):
    *_, cm = build(spark)
    c = by_case(cm)
    assert not c["C1"]["flag_any_violation"]
    assert c["C2"]["flag_po_after_invoice"] and c["C2"]["flag_invoice_before_gr"]
    assert not c["C2"]["flag_cleared_without_gr"]
    assert c["C3"]["flag_cleared_without_gr"] and not c["C3"]["flag_invoice_before_gr"]
    assert not c["C4"]["flag_any_violation"] and c["C4"]["has_rework"]


def test_variant_collapses_repeats_and_timings(spark):
    *_, cm = build(spark)
    c = by_case(cm)
    assert c["C2"]["variant"] == " -> ".join(
        [p2p.ACT_VENDOR_INVOICE, p2p.ACT_CREATE_PO, p2p.ACT_IR, p2p.ACT_GR])
    assert c["C2"]["n_goods_receipts"] == 2
    assert c["C1"]["po_to_clear_days"] == 8.0
    assert c["C1"]["automation_share"] == 0.5
    assert c["C2"]["is_open"] and not c["C1"]["is_open"]


def test_kpi_tables_run(spark):
    clean, _, _, cm = build(spark)
    cat = {r["item_category"]: r for r in p2p.kpi_by_category(cm).collect()}
    assert cat[AFTER_GR]["cases"] == 2
    assert cat[AFTER_GR]["any_violation_pct"] == 50.0
    assert p2p.top_variants(cm).count() == 4
    assert p2p.kpi_monthly(cm).count() == 1
    acts = {r["activity"]: r for r in p2p.activity_automation(clean).collect()}
    assert acts[p2p.ACT_CLEAR]["automated_pct"] == 100.0
    assert p2p.vendor_risk(cm, min_cases=1).first()["vendor"] in {"vendor_A", "vendor_B"}
