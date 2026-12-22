"""Bounded archive lookups, with no fetch, write-back, valuation or registry change."""
import csv
from datetime import date, datetime, timezone
from hashlib import file_digest
import json
from pathlib import Path
import re
import sys

import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[4]
LANES=HERE.parents[1]
PROJECT_DATA=ROOT/"因子研究与量化选股/研究数据"
BUNDLE=PROJECT_DATA/"Sharadar全历史_2026-12-01"
CLEAN=BUNDLE/"clean"
REVIEW=PROJECT_DATA/"Sharadar研究适用性审查_2026-12-01/derived"
KIBOT=PROJECT_DATA/"纳斯达克免费数据获取_2026-11-30"
WAVE21=LANES/"selection/wave21"
WAVE28=HERE.parent/"wave28"
AT="2021-03-01T14:30:00+00:00"
DAY=AT[:10]
CUSIPS={"591697115","457821114","00788A113","00165R119"}
WARRANTS={"MILEW","INAQW","ADNWW","AMCIW","ADNHW"}
TICKERS=WARRANTS | {"INAQU","INAQU1","MILE","AMCIU","AMCIU1","ADN","ADNH"}
STEMS={re.sub(r"[^A-Z0-9]","",name.upper()) for name in WARRANTS}
SEARCH_TERMS=STEMS | CUSIPS


def require(check,code):
    if not check:
        raise ValueError(code)


def ref(path):
    with path.open("rb") as handle:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(handle,"sha256").hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    path.write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+"\n")


def compact(value):
    return re.sub(r"[^A-Z0-9]","",value.upper())


def is_target(value):
    if not value:
        return False
    text=compact(value)
    return any(text==target or re.fullmatch(re.escape(target)+r"[0-9]+",text) for target in SEARCH_TERMS)


def archive_rows(path,field,is_jsonl=False):
    with path.open(newline="") as source:
        dataset=(json.loads(line) for line in source if line.strip()) if is_jsonl else csv.DictReader(source)
        total=0
        result=[]
        control_count=0
        for row in dataset:
            total+=1
            require(field in row, "ARCHIVE_INDEX_SCHEMA_CHANGED:"+path.name)
            value=row.get(field,"")
            name=Path(value).stem if field.endswith("path") else value
            if name=="TMTSU":
                control_count+=1
            if is_target(name):
                result.append({k:row.get(k) for k in (field,"adjustment_mode","bytes","sha256","status")
                               if k in row})
    return dict(source=ref(path), rows_scanned=total, field=field, target_rows=result, TMTSU_control_rows=control_count)


def main():
    source_manifest=BUNDLE/"dedup_manifest.json"
    expected={r["table"]:r for r in read(source_manifest)["tables"]}
    prices={}
    for table in ("stocks","funds"):
        path=CLEAN/(table+".parquet")
        table_ref=ref(path)
        meta=expected[table]
        require(table_ref["bytes"]==meta["parquet_bytes"] and table_ref["sha256"]==meta["parquet_sha256"],
                "APPROVED_BUNDLE_HASH_MISMATCH:"+table)
        columns=["ticker","date","open","volume","close","closeunadj","lastupdated"]
        file=pq.ParquetFile(path)
        control={"SPY"} if table=="funds" else {"MILE","ADNH"}
        rows=pq.read_table(path,columns=columns,filters=[("date","==",DAY),("ticker","in",sorted(TICKERS | control))],
                           use_threads=False,pre_buffer=False).to_pylist()
        prices[table]=dict(source=table_ref,rows_in_snapshot=file.metadata.num_rows,members_of_known_keys=rows,
                           qualifying_name_or_alias=[r for r in rows if is_target(r["ticker"])],
                           positive_control_tickers=sorted({r["ticker"] for r in rows if r["ticker"] in control}))
        require(set(prices[table]["positive_control_tickers"])==control,"QUERY_POSITIVE_CONTROL_MISSING:"+table)
    require(prices["stocks"]["positive_control_tickers"]==["ADNH","MILE"],"TARGET_QUERY_POSITIVE_CONTROLS_MISSING")

    path=CLEAN/"tickers.parquet"
    identity_ref=ref(path)
    require(identity_ref["sha256"]==expected["tickers"]["parquet_sha256"],"TICKERS_SNAPSHOT_CHANGED")
    id_fields=["table","permaticker","ticker","name","exchange","cusips","category","firstpricedate","lastpricedate"]
    master=pq.read_table(path,columns=id_fields,use_threads=False).to_pylist()
    ids={k:[r for r in master if k in (r["cusips"] or "").split()] for k in sorted(CUSIPS)}
    alias_ids={k:[r for r in master if compact(r["ticker"] or "") == k] for k in sorted(WARRANTS)}
    origin=[r for r in master if r["table"]=="stocks" and r["ticker"] in
            {"INAQU","INAQU1","AMCIU","AMCIU1","MILE","ADNH"}]
    require({x["permaticker"] for x in origin} >= {"633455","633512","636504","636267","631916","113502"},
            "IDENTITY_POSITIVE_CONTROLS_CHANGED")

    cmp=read(WAVE21/"comparison.json")
    approved=cmp["input_refs"]["quotes"]
    frozen=Path(approved["path"])
    frozen_ref=ref(frozen)
    require(frozen_ref["sha256"]==approved["sha256"],"APPROVED_FROZEN_PRICES_CHANGED")
    raw=pq.read_table(frozen,columns=["permaticker","ticker","date","open","close","closeunadj","volume",
                                     "field_issue_mask","zero_volume"],
                      filters=[("date","==",date.fromisoformat(DAY)),("ticker","in",sorted(TICKERS))],
                      use_threads=False,pre_buffer=False).to_pylist()
    for row in raw:
        row["date"]=row["date"].isoformat()
    require({r["permaticker"] for r in raw} >= {631916,113502},"FROZEN_CONTROL_QUOTES_MISSING")

    p=REVIEW/"full_price_quality_summary.json"
    counts=read(p)
    unknown_provider=counts["unknown_metadata_symbols"]
    quality=archive_rows(REVIEW/"price_security_quality.csv","ticker")
    quality.update(full_audit_ref=ref(p), source_stocks_total=counts["counts"]["rows"],
                   provider_unmapped_alias_rows={s:v for s,v in unknown_provider.items() if is_target(s)},
                   published_scope="full stocks inventory by native key, separate direct Parquet session query")
    kibot_checks=[
        archive_rows(KIBOT/"price_manifest.jsonl","symbol",True),
        archive_rows(KIBOT/"snapshots/final_20261130T115334Z/price_manifest.jsonl","symbol",True),
        archive_rows(PROJECT_DATA/"历史资格研究批次与归档边界_2026-11-30/derived/archive_unique_objects.csv",
                     "canonical_local_path"),
        archive_rows(PROJECT_DATA/"历史资格研究批次与归档边界_2026-11-30/derived/archive_path_aliases.csv",
                     "local_path"),
    ]
    require(all(item["TMTSU_control_rows"]>0 for item in kibot_checks),"KIBOT_SCOPE_CONTROL_MISSING")
    direct_files=[]
    for prefix in (KIBOT/"raw/kibot",KIBOT/"snapshots/final_20261130T115334Z/raw/kibot"):
        for term in sorted(STEMS):
            for variant in ("raw","split","full"):
                p=prefix/variant/(term+".csv")
                if p.is_file():
                    direct_files.append(ref(p))
    save(HERE/"local_readback.json",dict(
        recorded_at=datetime.now(timezone.utc).isoformat(),horizon_utc=AT,
        approved_bundle_manifest=ref(source_manifest),tables=prices, security_master=identity_ref,
        official_cusip_to_vendor_records=ids,warrant_alias_security_rows=alias_ids,
        origin_and_common_control_rows=origin, frozen_prices=dict(source=frozen_ref,
          rows=raw,warrant_rows=[r for r in raw if is_target(r["ticker"])]),full_stocks_coverage=quality,
        kibot_index_checks=kibot_checks,kibot_symbol_files=direct_files))
    print(json.dumps(dict(raw_warrant_rows=sum(len(t["qualifying_name_or_alias"]) for t in prices.values()),
                         frozen_warrant_rows=sum(is_target(r["ticker"]) for r in raw),
                         matching_warrant_cusips=sum(len(x) for x in ids.values()),
                         kibot_matches=sum(len(x["target_rows"]) for x in kibot_checks)+len(direct_files))))


if __name__=="__main__":
    main()

