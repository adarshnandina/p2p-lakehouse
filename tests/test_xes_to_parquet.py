"""Test the streaming XES converter on a tiny log with the same shape as BPI 2019."""
import pyarrow.parquet as pq

import xes_to_parquet

XES = """<?xml version="1.0" encoding="UTF-8"?>
<log xes.version="1.0" xmlns="http://www.xes-standard.org/">
  <extension name="Concept" prefix="concept" uri="http://www.xes-standard.org/concept.xesext"/>
  <global scope="trace"><string key="concept:name" value="DEFAULT"/></global>
  <global scope="event"><string key="concept:name" value="DEFAULT"/></global>
  <string key="concept:name" value="BPI Challenge 2019"/>
  <trace>
    <string key="concept:name" value="4507000001_00010"/>
    <string key="Item Category" value="3-way match, invoice after GR"/>
    <string key="Vendor" value="vendor_0001"/>
    <event>
      <string key="concept:name" value="Create Purchase Order Item"/>
      <string key="org:resource" value="user_001"/>
      <float key="Cumulative net worth (EUR)" value="298.0"/>
      <date key="time:timestamp" value="2018-01-02T12:53:00.000+01:00"/>
    </event>
    <event>
      <string key="concept:name" value="Record Goods Receipt"/>
      <string key="org:resource" value="batch_01"/>
      <date key="time:timestamp" value="2018-01-10T09:00:00.000+01:00"/>
    </event>
  </trace>
  <trace>
    <string key="concept:name" value="4507000002_00010"/>
    <string key="Item Category" value="2-way match"/>
    <event>
      <string key="concept:name" value="Create Purchase Order Item"/>
      <date key="time:timestamp" value="2018-02-01T08:00:00.000+01:00"/>
    </event>
  </trace>
</log>
"""


def test_convert(tmp_path):
    src = tmp_path / "mini.xes"
    src.write_text(XES)
    out = tmp_path / "mini.parquet"
    xes_to_parquet.convert(str(src), str(out))

    t = pq.read_table(out).to_pylist()
    assert len(t) == 3
    first = t[0]
    assert first["case_id"] == "4507000001_00010"
    assert first["activity"] == "Create Purchase Order Item"
    assert first["resource"] == "user_001"
    assert first["cumulative_net_worth_eur"] == "298.0"
    assert first["case_item_category"] == "3-way match, invoice after GR"
    assert first["event_ts_raw"] == "2018-01-02T12:53:00.000+01:00"
    assert t[1]["event_idx"] == "1"
    # case attributes missing on a trace stay null; log-level/global attrs are ignored
    assert t[2]["case_vendor"] is None
    assert "case_DEFAULT" not in first
