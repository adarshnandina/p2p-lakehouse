# P2P Lakehouse: Process Mining on SAP Purchase-to-Pay Data in Databricks

A medallion data pipeline on **Databricks (Delta Lake + Unity Catalog)** that turns a real **SAP purchase-to-pay event log** into a process-mining data model, data-quality report and compliance KPIs. These are the questions a process owner actually asks:

- How long does it take from purchase order to payment, and where does it get stuck?
- Which purchases break the matching rules (PO ↔ goods receipt ↔ invoice)?
- How much of the process is automated, and which steps are still manual?
- Can we trust the source data?

**Stack:** Databricks Free Edition · PySpark · Spark SQL · Delta Lake · Unity Catalog · AI/BI Dashboards · Databricks Jobs · pytest · Git

---

## Key findings

- 251,734 purchase order items analysed; 97 events quarantined by DQ checks
- 1.6% of items break at least one compliance rule (5.0% of PO value)
- 1.4% were purchased after the fact (invoice before PO)
- 10.5% needed rework (price or quantity change)
- Median PO-to-payment time: 77.6 days
- 9.8% of all events are executed by batch jobs

---

## Data

[BPI Challenge 2019](https://doi.org/10.4121/uuid:d06aff4b-79f0-45e6-8ec8-e19730c248f1): real purchase-order handling data from a multinational coatings and paints company, extracted from SAP. About 1.6M events, 42 activities, ~250k purchase order items (case = purchase document + item). Values and names are anonymised.

Each item follows one of four SAP matching flows (`case_item_category`):

| Flow | Rule |
|---|---|
| 3-way match, invoice after GR | Invoice may only be booked after the goods receipt; PO, GR and invoice values must match |
| 3-way match, invoice before GR | Invoice may arrive first but stays blocked until goods are received |
| 2-way match | No goods receipt needed; invoice must match the PO |
| Consignment | Invoicing happens separately, not per item |

---

## Architecture

```mermaid
flowchart LR
    A[BPI 2019 XES<br/>SAP event log] -->|scripts/xes_to_parquet.py<br/>streaming parser| B[Parquet file in<br/>UC Volume]
    B --> C[(bronze_events<br/>raw, all strings)]
    C -->|type + DQ rules| D[(silver_events)]
    C -->|failed error rules| Q[(silver_events_quarantine)]
    C --> R[(dq_report)]
    D --> S[(silver_cases)]
    D --> G[(gold_case_metrics<br/>1 row per PO item)]
    S --> G
    G --> K[(gold_kpi_by_category<br/>gold_kpi_monthly<br/>gold_top_variants<br/>gold_vendor_risk)]
    D --> AA[(gold_activity_automation)]
    K --> DB[AI/BI Dashboard]
    AA --> DB
    R --> DB
```

All tables are managed Delta tables in Unity Catalog (`workspace.p2p.*`), with table and column comments so the catalog documents itself. Transformations live in `src/p2p_pipeline.py` as pure DataFrame functions; the notebook only orchestrates I/O. That split keeps the logic unit-testable outside Databricks.

### Data model

- **Event log** (`silver_events`): `case_id`, `activity`, `event_ts`, `resource`, plus helpers: `is_batch_user`, `net_worth_eur`, `dq_warnings`. The three columns every process-mining tool needs (case, activity, timestamp) are first-class.
- **Case table** (`silver_cases`): one row per PO item with SAP attributes (vendor, item category, spend area, document type, ...).
- **Case metrics** (`gold_case_metrics`): per item: PO-to-payment time, number of goods receipts and invoices, rework (price and quantity changes), automation share, process variant, compliance flags.

---

## Data quality

The `dq_report` table lists every rule with its failing row count:

| Rule | Severity | Action |
|---|---|---|
| `missing_case_id`, `missing_activity` | error | quarantined |
| `timestamp_unparseable` | error | quarantined |
| `timestamp_out_of_range` (outside 2017–2019) | error | quarantined. The source contains events dated decades away from the 2018 PO year |
| `resource_missing` (user empty or `NONE`) | warning | kept, flagged |
| `negative_net_worth` | warning | kept, flagged |
| `possible_duplicate_event` (same case, activity, timestamp, user) | warning | kept, flagged. Could be real (several receipts in one minute) or a double posting |

Rows are never silently dropped: errors go to `silver_events_quarantine` with the reason in `dq_errors`.

---

## KPI and compliance definitions

| Metric | Definition |
|---|---|
| `po_to_clear_days` | First *Create Purchase Order Item* → last *Clear Invoice* |
| `has_rework` | Item had a *Change Price* or *Change Quantity* |
| `automation_share` | Share of an item's events executed by batch users |
| `flag_po_after_invoice` | *Vendor creates invoice* dated before the PO: after-the-fact purchasing ("maverick buying") |
| `flag_cleared_without_gr` | 3-way-match item paid without any goods receipt |
| `flag_invoice_before_gr` | "Invoice after GR" item whose invoice was booked before the goods receipt |
| `variant` | Ordered activity sequence, consecutive repeats collapsed |

---

## How this maps to a real SAP client project

In production the event log would not come from an XES file. It would be built from SAP MM/FI tables:

| Event | SAP source (typical) |
|---|---|
| Create Purchase Order Item | `EKKO` / `EKPO` (PO header / item) |
| Record Goods Receipt, Record Invoice Receipt | `EKBE` (PO history) |
| Vendor creates invoice, Clear Invoice | `RBKP` / `RSEG` (invoice documents), `BSEG`/`BSAK` (clearing) |
| Change Price, Change Quantity | `CDHDR` / `CDPOS` (change documents) |

The silver/gold logic stays the same. Only the bronze extraction changes.

**Next steps I'd take:**

- Move to **Lakeflow Declarative Pipelines** with the DQ rules as expectations, and **Auto Loader** for incremental loads.
- Value-based matching checks (PO vs. GR vs. invoice amounts), not only event-order checks.
- Publish the event log and case table to **Celonis** (data pool → data model) or **Power BI / Fabric** for business users.

---

## Run it yourself

1. **Download** the BPI 2019 log (`.xes`) from the link above.
2. **Convert** it locally (streams the file, about a minute, low memory):
   ```bash
   pip install pyarrow
   python scripts/xes_to_parquet.py BPI_Challenge_2019.xes bpi2019_events.parquet
   ```
3. In **Databricks** (Free Edition works), run in the SQL editor:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.p2p;
   CREATE VOLUME IF NOT EXISTS workspace.p2p.raw;
   ```
   Then upload `bpi2019_events.parquet` to the volume (Catalog → workspace → p2p → raw → *Upload to this volume*).
4. **Clone this repo** as a Git folder (Workspace → Create → Git folder) and run `notebooks/01_p2p_pipeline.py` on serverless compute.
5. **Dashboard:** create an AI/BI dashboard from the queries in `dashboard/queries.sql`.
6. *(Optional)* **Schedule** the notebook as a Databricks Job.

### Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

The tests run the silver/gold logic on a hand-built event log where each case triggers known compliance flags, plus the XES converter on a mini log.

---

## Repository layout

```
scripts/xes_to_parquet.py    streaming XES -> Parquet converter (bronze input)
src/p2p_pipeline.py          silver + gold transformations (pure PySpark)
notebooks/01_p2p_pipeline.py Databricks notebook: bronze -> silver -> gold, writes UC tables
dashboard/queries.sql        datasets for the AI/BI dashboard
tests/                       pytest unit tests (local Spark)
```
