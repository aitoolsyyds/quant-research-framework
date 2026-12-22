"""Inspect existing local close archives and official date coverage without acquiring data."""
import csv
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[4]
LANES=HERE.parents[1]
HOST=LANES/"execution/wave15"
HIST=LANES/"execution/wave11/moderator_recheck/input"
DATA=PROJECT/"因子研究与量化选股/研究数据"
SHARADAR=DATA/"Sharadar全历史_2026-12-01"
KIBOT=DATA/"纳斯达克免费数据获取_2026-11-30/raw/kibot"


def ref(path):
    return {"path":str(path.relative_to(PROJECT)),"sha256":sha256(path.read_bytes()).hexdigest()}


def get(path):
    return json.loads(path.read_bytes())


def kibot_last(path):
    with path.open(newline="") as stream:
        dates=[datetime.strptime(row[0],"%m/%d/%Y").date() for row in csv.reader(stream)]
    assert dates==sorted(set(dates))
    return {**ref(path),"first_session":dates[0].isoformat(),"last_session":dates[-1].isoformat(),
            "receipt_time_fields":False}


def main():
    actual=SHARADAR/"clean/stocks.parquet"
    parquet=pq.ParquetFile(actual)
    names=parquet.schema.names
    column=names.index("date")
    stats=[parquet.metadata.row_group(i).column(column).statistics for i in range(parquet.num_row_groups)]
    assert all(x and x.has_min_max for x in stats)
    snapshot=next(r for r in get(SHARADAR/"download_manifest.json")["tables"] if r["table"]=="stocks")
    published=get(HIST/"04_report.json")
    archive=get(HIST/"close_bundle.json")
    calendar_path=LANES/"execution/wave11/calendar_authority.json"
    calendar=get(calendar_path)
    result={
        "status":"HISTORICAL_REPLAY_AVAILABLE_LIVE_INPUT_NOT_BOUND",
        "approved_historical_stock":"SHARADAR:199233",
        "calendar":{**ref(calendar_path),**{k:calendar[k] for k in ("market","timezone","start","end","holidays","early_closes")}},
        "approved_plan":ref(HOST/"historical_plan.json"),
        "approved_history_mark_archive":{**ref(HIST/"close_bundle.json"),
            "report_id":published["report_id"],"valuation_as_of":published["valuation_as_of"],
            "project_archive_available_at":archive["local_prepared_at_utc"],
            "original_vendor_arrival_at":archive["vendor_historical_arrived_at_utc"]},
        "kibot":{"raw":kibot_last(KIBOT/"raw/WMT.csv"),"split_normalized":kibot_last(KIBOT/"split/WMT.csv")},
        "sharadar":{"local_read_path":str(actual.relative_to(PROJECT)),
            "read_basis":"Parquet footer date min/max and original local download manifest only",
            "row_groups":parquet.num_row_groups,"columns":names,
            "earliest_date":min(x.min for x in stats),"latest_date":max(x.max for x in stats),
            "archive_download_completed_at":snapshot["completed_at"],
            "source_zip_sha256":snapshot["sha256"],
            "field_limit":"lastupdated is not per-event publication or first local receipt",
            "authorization_evidence":ref(SHARADAR/"DATA_HANDOFF.md"),
            "download_manifest":ref(SHARADAR/"download_manifest.json")},
        "live_required": [
            {"component":"exchange_calendar",
             "required_fields":["market","coverage interval","session date","local zone","regular/early close UTC",
                                "non-trading reason","revision and effective time"],
             "expected_source":"approved current official exchange calendar and its exception/revision receipt",
             "timing":"available before affected dispatch; existing operational archive covers 2021-11-01 to 2021-12-05 only"},
            {"component":"current_admissible_03_ledger",
             "required_fields":["simulation account and policy version","run id","event upper seq at close",
                                "ledger snapshot id/digest","permanent security IDs and held units","cash and fees"],
             "expected_source":"approved 03 managed simulation run corresponding to the requested day",
             "timing":"last admitted 03 event at or before session close with recorded local availability"},
            {"component":"closing_mark_delivery",
             "required_fields":["permanent security ID","exchange/session date","close price and USD",
                                "raw vs split/corporate-action adjustment","market observed/closing UTC",
                                "provider publication UTC","actual first local receipt UTC",
                                "source/version/hash and correction sequence","explicit no-mark or suspension reason"],
             "expected_source":"existing or separately approved source with timely exact close and dated first receipt; none bound in runtime",
             "timing":"existing historical wait policy is close +15 minutes; late rows preserve actual arrival and append a new publication; no SLA observed"},
            {"component":"publish_and_notification_gate",
             "required_fields":["first complete input time","publication/feedback first available UTC","reference to exact prior cutoff",
                                "local delivery event id and first delivery timestamp"],
             "expected_source":"original 04/05 publication and local receiver bound to the accepted 03 run/mark",
             "timing":"no exposure before input completion and actual publication; external channels disabled in the tested local service"}],
    }
    (HERE/"source_scope.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")


if __name__=="__main__":
    main()
