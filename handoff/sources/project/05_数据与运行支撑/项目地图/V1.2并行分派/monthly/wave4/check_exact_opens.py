"""Audit only the exact endpoints for the 15 frozen same-pool missing-quote slots."""
import csv
from collections import Counter
from datetime import datetime
from decimal import Decimal
from functools import lru_cache
import gzip
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
AREA = PROJECT / "因子研究与量化选股"
CONTROL = HERE.parents[2] / "V1.2中控联调"
STUDY = AREA / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
D74 = STUDY / "D_其余63桶价量共享缓存准备_v74"
A73 = STUDY / "A_首完整桶年共享输入与薄接入_v73/bucket08_input_v1"
DATA = AREA / "研究数据"
REVIEW = DATA / "Sharadar研究适用性审查_2026-12-01"
SOURCE = DATA / "Sharadar全历史_2026-12-01"
CONTRACT = AREA / "中控/新中控接手_2026-12-01/首批正式执行合同_v1.json"
CONTRACT_HASH = "b0dd8e477b81c9eb7976806dd47f8c6271c6825225ad296aeb9d69efe1eb73ba"
IDENTITY_FIELDS = ["native_security_id","ticker","date","original_row_group","original_row_offset","source_row_id"]
CARRIER_FIELDS = IDENTITY_FIELDS + ["open","volume","field_issue_mask","open_purpose_quality_ready"]
ORIGINAL_FIELDS = ["ticker", "date", "open", "volume"]
INPUT_PINS = {}


def require(condition, note):
    if not condition:
        raise ValueError(note)


def raw_json(path):
    return json.loads(path.read_bytes())


def file_sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@lru_cache(None)
def pin(path):
    path = path.resolve(strict=True)
    ref = {"path": str(path), "bytes": path.stat().st_size, "sha256": file_sha(path)}
    INPUT_PINS[str(path)] = ref
    return ref


def check(ref):
    path = Path(ref["path"])
    observed = pin(path)
    require(observed["sha256"] == ref["sha256"]
            and ("bytes" not in ref or observed["bytes"] == ref["bytes"]), f"Frozen pin drift {path}")
    return path


def doc(path):
    pin(path)
    return raw_json(path)


def write(path, value):
    with path.open("x", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, indent=2, allow_nan=False, default=str)
        f.write("\n")


def table(ref, columns, filters):
    return pq.read_table(check(ref), columns=columns, filters=filters,
                         use_threads=False, pre_buffer=False).to_pylist()


def index(rows, key):
    result = {key(row):row for row in rows}
    require(len(result) == len(rows), "Duplicate stable-ID key")
    return result


def csv_rows(path):
    pin(path)
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def label_inputs(trace):
    history = CONTROL / "historical_cost_replay.json"
    check({"path":str(history),"sha256":trace["source_report_sha256"]})
    refs = raw_json(history)["label_refs"]
    labels = {}
    for month in refs:
        source = check(refs[month])
        for row in csv_rows(source):
            if row["horizon_id"] == "1m" and row["label_status"] == "missing_quote":
                labels[month,row["security_id"]] = row
    require(len(labels) == 15, "Exact frozen label scope changed")
    return labels


@lru_cache(None)
def bucket_data(bucket):
    folder = A73 if bucket == 8 else D74 / f"bucket_{bucket:02}_input_v1"
    complete_path = folder/"INPUT_COMPLETE.json"
    if bucket != 8:
        manifest = doc(folder/"INPUT_DATA_MANIFEST.json")
        require(check(manifest["input_complete"]) == complete_path, "Wrong completion pin")
    complete = doc(complete_path)
    refs = {Path(ref["path"]).name:ref for ref in complete["controls"]}
    npath = check(refs["native_index.json"])
    cpath = check(refs["input_contract.json"])
    require(npath == folder/"native_index.json" and cpath == folder/"input_contract.json", "Wrong cache owner")
    nindex = raw_json(npath)
    require(nindex["run_id"] == complete["run_id"] and not nindex.get("blocking_input_issues", False),
            "Cache native index binding")
    groups = {x["facts"]["path"]:x for x in complete["source_groups"]}
    return nindex, raw_json(cpath), groups, pin(complete_path), pin(npath), pin(cpath)


def snapshot_row_group(window, groups, security_id):
    group = groups[window["path"]]
    ref = group["facts"]
    path = check(ref)
    require(ref["sha256"] == window["part_sha256"], "Cache window reference SHA disagrees")
    parquet = pq.ParquetFile(path, pre_buffer=False)
    rows = parquet.read_row_group(window["cache_row_group"], columns=CARRIER_FIELDS, use_threads=False).to_pylist()
    require(len(rows) == window["rows"] and all(r["native_security_id"] == security_id for r in rows),
            "Cache row group did not match stable security")
    days = [str(row["date"]) for row in rows]
    require((min(days),max(days)) == (window["day_start"],window["day_end"]), "Window bounds drift")
    return rows, pin(path)


def lookup(security_id, exact_dates, raw_file_id):
    nindex, contract, groups, completion_pin, index_pin, input_contract_pin = bucket_data(security_id % 64)
    require(contract["source"]["source_file_id"] == raw_file_id, "Source changed across caches")
    native = nindex["observations"][str(security_id)]
    windows = native["windows"]
    max_window = max(windows,key=lambda window:window["day_end"])
    candidates = [window for window in windows
                  if any(window["day_start"] <= day <= window["day_end"] for day in exact_dates)]
    require(sum(window["rows"] for window in windows) == native["observations"], "Incomplete native index")
    rows = {}
    terminal = None
    for window in [*candidates, *([] if max_window in candidates else [max_window])]:
        observed, ref = snapshot_row_group(window,groups,security_id)
        for row in observed:
            row = {**row,"date":str(row["date"]),"carrier":ref,"cache_row_group":window["cache_row_group"]}
            if row["date"] in exact_dates:
                require(row["date"] not in rows, "Ambiguous exact native quote")
                rows[row["date"]] = row
            if window == max_window and row["date"] == max_window["day_end"]:
                require(terminal is None,"Ambiguous terminal native quote")
                terminal = row
    require(terminal is not None, "Unable to bind terminal source witness")
    evidence = {
        "native_observations_covered": native["observations"],"native_windows":len(windows),
        "first_covered_session":min(w["day_start"] for w in windows),
        "last_covered_session":max_window["day_end"],
        "index":index_pin,"input_contract":input_contract_pin,"cache_completion":completion_pin,
        "sessions":{day:{"intersecting_windows":sum(w["day_start"] <= day <= w["day_end"] for w in windows),
                         "row":rows.get(day)} for day in sorted(exact_dates)},
        "terminal_source_witness":terminal,
    }
    return evidence


def size_stat(path):
    s = path.stat()
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns


def original_witnesses(source_path, source_record, evidence):
    rows = {}
    for item in evidence.values():
        witness_rows = [x["row"] for x in item["sessions"].values() if x["row"]] + [item["terminal_source_witness"]]
        for row in witness_rows:
            key = (row["original_row_group"],row["original_row_offset"])
            require(key not in rows or rows[key]["source_row_id"]==row["source_row_id"],"Ambiguous original offset")
            rows[key] = row
    groups=sorted({key[0] for key in rows})
    require(len(groups)<=24, "Original snapshot slice exceeded row-group count")
    original_stat = size_stat(source_path)
    require(original_stat[2:] == (source_record["source_bytes"],source_record["source_mtime_ns"]), "Source size/mtime drift")
    f = pq.ParquetFile(source_path, pre_buffer=False)
    require(f.metadata.num_rows==source_record["source_rows"] and f.num_row_groups==source_record["source_row_groups"],
            "Original snapshot Parquet footer does not match")
    indices = [f.schema_arrow.get_field_index(k) for k in ORIGINAL_FIELDS]
    bytes_in_columns = sum(f.metadata.row_group(g).column(i).total_compressed_size for g in groups for i in indices)
    require(bytes_in_columns < 64 * 1024 * 1024, "Original projected chunk budget exceeded")
    for g in groups:
        group=f.read_row_group(g,columns=ORIGINAL_FIELDS,use_threads=False)
        for (index_,offset),cache in rows.items():
            if index_!=g:
                continue
            raw = group.slice(offset,1).to_pylist()
            require(len(raw)==1 and raw[0]["ticker"]==cache["ticker"] and raw[0]["date"]==cache["date"],
                    f"Original locator mismatch {(g,offset)}")
            for key in ("open","volume"):
                value = raw[0][key]
                if cache[key] is not None:
                    require(Decimal(str(cache[key])) == Decimal(value), f"Original value mismatch {key}")
            raw_hash = hashlib.sha256(json.dumps(raw[0], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            cache["original_locator_sha256"] = raw_hash
    require(size_stat(source_path)==original_stat,"Original snapshot changed during reads")
    return {"historical_full_file_sha256":source_record["source_file_id"],"full_file_rehashed_this_run":False,
            "size_mtime_and_footer_checked":True,"original_row_groups_read":groups,
            "original_rows_exact_locator_verified":len(rows),"projected_encoded_column_bytes_upper":bytes_in_columns,
            "projected_columns":ORIGINAL_FIELDS}


def main():
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    gap_path = CONTROL/"same_pool_gap_trace.json"
    trace = doc(gap_path)
    check({"path":str(CONTRACT),"sha256":CONTRACT_HASH})
    contract = raw_json(CONTRACT)
    original_labels = label_inputs(trace)
    gaps = [row for row in trace["gaps"] if row["label_status"]=="missing_quote"]
    security_ids = sorted({g["security_id"] for g in gaps})
    numbers = [int(s.split(":")[1]) for s in security_ids]
    months = sorted({int(g["period"]) for g in gaps})
    require(len(gaps)==15 and len(numbers)==13 and len(months)==3, "Original task scope drift")
    require(Counter(len(g["missing_open_sides"]) for g in gaps)=={1:8,2:7},"Original side split drift")
    src_map = contract["inputs"]
    eligibility = index(table(src_map["eligibility"],None,
                              [("score_month","in",months),("permaticker","in",numbers)]),
                        lambda row:(str(row["score_month"]),row["security_id"]))
    plans = index(table(src_map["plans"],None,[("period_id","in",list(map(str,months))),
                 ("security_id","in",security_ids),("horizon_id","=","1m")]),
                 lambda row:(row["period_id"],row["security_id"]))
    events = table(src_map["actions"],
                   ["permaticker","date","action","ticker","contraticker","economic_role","allowed_route"],
                   [("permaticker","in",numbers),("date",">=","2021-04-30"),("date","<=","2021-08-02")])
    boundaries = index(csv_rows(REVIEW/"derived/listing_life_boundaries.csv"),lambda row:int(row["permaticker"]))
    official = doc(HERE/"official_events.json")
    descriptor = AREA/"研究推进_2026-12-01/阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json"
    origin = doc(descriptor)["source"]
    raw_path = Path(origin["source_path"])
    frozen_receipt = doc(SOURCE/"FROZEN_DELIVERY.json")
    frozen_candidate, = [row for row in frozen_receipt["files"] if row["path"]=="clean/stocks.parquet"]
    require(frozen_candidate["sha256"]==origin["source_file_id"] and
            frozen_candidate["bytes"]==origin["source_bytes"] and raw_path==SOURCE/"clean/stocks.parquet","No fixed source binding")
    pin(SOURCE/"source_docs/terms.html")
    pin(REVIEW/"review_batch_v2/修正与框架交接.md")
    cal_interface = doc(REVIEW/"review_batch_v2_1/batch_interface_v2_1.json")
    calendar_path = Path(cal_interface["calendar"]["path"])
    pin(calendar_path)
    with gzip.open(calendar_path,mode="rt",encoding="utf-8") as stream:
        sessions={r["session_date"]:r for r in csv.DictReader(stream)}
    all_dates = {n:{g[k] for g in gaps if g["security_id"]==f"SHARADAR:{n}" for k in ("entry","exit_at")} for n in numbers}
    coverage = {n:lookup(n,all_dates[n],origin["source_file_id"]) for n in numbers}
    physical_proof = original_witnesses(raw_path,origin,coverage)
    rows = []
    missing_keys = set()
    for gap in gaps:
        security = gap["security_id"]
        n=int(security.split(":")[1])
        key = gap["period"],security
        e=eligibility[key]
        label=original_labels[key]
        plan=plans[key]
        symbol=e["ticker_canonical"]
        public=official[symbol]
        last=boundaries[n]["last_trade_exit_dates"]
        require(bool(e["eligible"]) and e["exchange_reconstructed"]=="NASDAQ"
                and e["last_trade_exit_date"]==last==coverage[n]["last_covered_session"], "Frozen eligibility/source life mismatch")
        require(all(datetime.fromisoformat(plan[k]) == datetime.fromisoformat(label[k])
                    for k in ("expected_entry_at", "expected_exit_at", "signal_available_at")),
                "Source label and plan clocks disagree")
        clock=datetime.fromisoformat(plan["signal_available_at"])
        endpoints={}
        for side,label_col,trace_col in (("entry","expected_entry_at","entry"),("exit","expected_exit_at","exit_at")):
            timestamp=datetime.fromisoformat(plan[label_col])
            local=timestamp.astimezone(ZoneInfo("America/New_York"))
            day=local.date().isoformat()
            require(day==gap[trace_col] and day in sessions and local.strftime("%H:%M")=="09:30"
                    and timestamp == datetime.fromisoformat(sessions[day]["open"])
                    and clock < timestamp, "Incorrect opening session or timing")
            now=coverage[n]["sessions"][day]
            r=now["row"]
            if side in gap["missing_open_sides"]:
                require(r is None and now["intersecting_windows"]==0 and day>last and
                        day>=public["no_old_security_open_from"], "Unproven exact-date absence")
                missing_keys.add((n,day))
                state="NO_SAME_SECURITY_OPEN_AFTER_TRADING_ENDED"
            else:
                expected_quote=gap["entry_quote" if side=="entry" else "exit_quote"]
                require(expected_quote and r is not None and r["ticker"]==expected_quote["ticker"]
                        and r["open"]==expected_quote["open"], "Known boundary positive control did not match")
                state="ZERO_VOLUME_VENDOR_BAR_NO_TRADE_CONFIRMATION" if not r["volume"] else "EXACT_VENDOR_DAILY_OPEN_POSITIVE_VOLUME"
            endpoints[side]={"session":day,"open_at_utc":plan[label_col],"status":state,
                             "frozen_side_was_missing":side in gap["missing_open_sides"],
                             "window_match_count":now["intersecting_windows"],"exact_observation":r}
        if "entry" in gap["missing_open_sides"]:
            require(last==e["eligibility_asof_session"], "Missing entry was not the next session after terminal cutoff")
            route="NO_PURCHASE_ON_PLANNED_FIRST_OPEN_PRESERVE_FROZEN_SEAT"
        elif endpoints["entry"]["status"]=="ZERO_VOLUME_VENDOR_BAR_NO_TRADE_CONFIRMATION":
            route="ENTRY_TRADE_UNPROVEN_VERIFY_AUTHORIZED_TRADE_EVIDENCE_BEFORE_RIGHTS"
        elif public["event_type"]=="UNIT_SEPARATION":
            route="COMPONENT_RIGHTS_CANDIDATE_REQUIRE_SEPARATE_SECURITY_AND_EFFECTIVE_TIME_BINDINGS"
        else:
            route="CASH_RIGHT_CANDIDATE_REQUIRE_ENTITLEMENT_UNITS_AND_DIVIDEND_CHECK"
        rows.append({"score_month":gap["period"],"security_id":security,"ticker":symbol,
                     "frozen_eligibility":e,"provider_last_trading_session":last,
                     "endpoints":endpoints,"public_terminal_event":public,"route":route,
                     "relevant_frozen_actions":[r for r in events if r["permaticker"]==n and
                                 e["eligibility_asof_session"]<=r["date"]<=gap["exit_at"]],
                     "replacement_quote":None,"revised_label":None})
    require(len(missing_keys)==20,"Wrong number of unique missing security/date points")
    write(HERE/"exact_open_audit.json",{
        "scope":"15 frozen missing_quote slots only","security_count":len(numbers),"slots":len(rows),
        "missing_sides":sum(len(r["missing_open_sides"]) for r in gaps),"unique_missing_keys":len(missing_keys),
        "routes":dict(Counter(r["route"] for r in rows)),"vendor_source":origin,"raw_witnesses":physical_proof,
        "rows":rows,"native_evidence":coverage,"open_replacements":0,"revised_labels":0,
    })
    write(HERE/"input_pins.json",sorted(INPUT_PINS.values(),key=lambda r:r["path"]))
    print(json.dumps({"audited":len(rows),"missing_keys":len(missing_keys),
                      "routes":dict(Counter(r["route"] for r in rows)),"raw_witnesses":physical_proof},ensure_ascii=False))


if __name__=="__main__":
    main()
