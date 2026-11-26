"""
Convert an XES event log (e.g. BPI Challenge 2019) into one flat Parquet file.

Why a custom streaming parser instead of pm4py.read_xes?
  The BPI 2019 log has ~1.6M events. Loading it fully into memory needs several
  GB of RAM. This script streams the XML, so memory stays low on a laptop.

Output: one row per event. Trace-level (case) attributes are copied onto every
event row with a "case_" prefix. Every value is kept as a string on purpose:
this is the *bronze* (raw) layer - typing and cleaning happen in Databricks.

Usage:
    python scripts/xes_to_parquet.py BPI_Challenge_2019.xes bpi2019_events.parquet
    python scripts/xes_to_parquet.py log.xes.gz out.parquet
"""
import argparse
import gzip
import re
import sys
import time
import xml.etree.ElementTree as ET

import pyarrow as pa
import pyarrow.parquet as pq

ATTRIBUTE_TAGS = {"string", "date", "int", "float", "boolean", "id"}
BATCH_ROWS = 100_000

# Standard XES keys get readable names; everything else is normalised.
EVENT_KEY_MAP = {
    "concept:name": "activity",
    "time:timestamp": "event_ts_raw",
    "org:resource": "resource",
    "lifecycle:transition": "lifecycle",
}


def local(tag):
    """Strip the XML namespace: '{http://www.xes-standard.org/}trace' -> 'trace'."""
    return tag.rsplit("}", 1)[-1]


def norm(key):
    """'Cumulative net worth (EUR)' -> 'cumulative_net_worth_eur'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", key).strip("_").lower()


def case_col(key):
    return "case_id" if key == "concept:name" else "case_" + norm(key)


def event_col(key):
    return EVENT_KEY_MAP.get(key) or norm(key)


def open_log(path):
    return gzip.open(path, "rb") if path.endswith(".gz") else open(path, "rb")


def iter_traces(path):
    """Yield (case_attrs, [event_attrs, ...]) per trace, streaming the file."""
    root = None
    with open_log(path) as fh:
        for ev, elem in ET.iterparse(fh, events=("start", "end")):
            if ev == "start":
                if root is None:
                    root = elem
                continue
            if local(elem.tag) != "trace":
                continue
            case_attrs, events = {}, []
            for child in elem:
                tag = local(child.tag)
                if tag in ATTRIBUTE_TAGS:
                    case_attrs[child.get("key")] = child.get("value")
                elif tag == "event":
                    events.append({
                        a.get("key"): a.get("value")
                        for a in child if local(a.tag) in ATTRIBUTE_TAGS
                    })
            yield case_attrs, events
            root.clear()  # free memory for everything parsed so far


def collect_columns(path):
    """Pass 1: find every attribute key so the Parquet schema is fixed."""
    case_cols, event_cols = set(), set()
    n = 0
    for case_attrs, events in iter_traces(path):
        case_cols.update(case_col(k) for k in case_attrs)
        for e in events:
            event_cols.update(event_col(k) for k in e)
        n += 1
        if n % 50_000 == 0:
            print(f"  pass 1: {n:,} traces scanned", file=sys.stderr)
    case_cols.add("case_id")
    ordered = (
        ["case_id", "event_idx"]
        + sorted(c for c in event_cols)
        + sorted(c for c in case_cols if c != "case_id")
    )
    return ordered


def convert(path, out_path):
    t0 = time.time()
    print("Pass 1/2: scanning attribute keys...", file=sys.stderr)
    columns = collect_columns(path)
    schema = pa.schema([(c, pa.string()) for c in columns])
    print(f"  {len(columns)} columns: {columns}", file=sys.stderr)

    print("Pass 2/2: writing Parquet...", file=sys.stderr)
    writer = pq.ParquetWriter(out_path, schema, compression="zstd")
    buffer = {c: [] for c in columns}
    n_events = n_traces = 0

    def flush():
        if buffer["case_id"]:
            writer.write_table(pa.table(buffer, schema=schema))
            for c in columns:
                buffer[c].clear()

    for case_attrs, events in iter_traces(path):
        case_row = {case_col(k): v for k, v in case_attrs.items()}
        for idx, e in enumerate(events):
            row = dict(case_row)
            row.update({event_col(k): v for k, v in e.items()})
            row["event_idx"] = str(idx)  # original order inside the trace (tie-breaker)
            for c in columns:
                buffer[c].append(row.get(c))
            n_events += 1
        n_traces += 1
        if len(buffer["case_id"]) >= BATCH_ROWS:
            flush()
            print(f"  {n_traces:,} traces / {n_events:,} events", file=sys.stderr)
    flush()
    writer.close()
    print(f"Done: {n_traces:,} traces, {n_events:,} events -> {out_path} "
          f"({time.time() - t0:.0f}s)", file=sys.stderr)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("xes_path")
    ap.add_argument("out_path")
    args = ap.parse_args()
    convert(args.xes_path, args.out_path)
