"""Versioned T7 source corrections. Keeps the immutable trial inputs separately addressable."""
from pathlib import Path
from zipfile import ZipFile,ZipInfo,ZIP_DEFLATED
from datetime import date
import hashlib
import json
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check,pinned
from gp_api_check import OUT as API
from gp_sources import STORE
from gp_history import OUT as GP
from gp_delta_filings import OUT as PATCH
from month_scope import publish
from roc_trial import commit

BASE=p.LIBRARY/"公共输入/核实更正"
OUT=BASE/"20261212-v1"
PRICE=API/"行情差异-v1"
SNAP=GP.parent/"财报快照影响-v1"
KEY=["security_id","dimension","date","reportperiod"]
AMOUNTS=["assets","gp","revenue","cor"]
ZIP="Nasdaq_2015-2025_源数据更正_20261212_v1.zip"


def verify():
    p.verify_plan_files()
    patch=p.load(PATCH/"差异处理清单.json")
    prices=p.load(PRICE/"汇总.json")
    for f,h in {**patch["references"],**prices["inputs"]}.items():
        check(p.digest(Path(f))==h,f)
    baseline=pinned(p.load(STORE/"版本索引.json")["pins"]["财报版本"])
    incoming=pinned(p.load(SNAP/"汇总.json")["API财报行"])
    correction=pinned(patch["correction"])
    quote=pinned(prices["quotes"])
    binding={str(f):p.digest(f) for f in [Path(__file__),PATCH/"差异处理清单.json",PRICE/"汇总.json",
        baseline,incoming,correction,quote,pinned(patch["snapshot_rows"]),pinned(patch["quarantine"])]}
    commit(OUT/"输入.json",binding)
    return patch,baseline,incoming,correction,quote


def financial(patch,baseline,incoming,correction):
    old=pd.read_parquet(baseline)
    api=pd.read_parquet(incoming)
    edits=pd.read_parquet(pinned(patch["snapshot_rows"])).rename(columns={"filing_date":"date"})
    check(not old.duplicated(KEY).any() and not edits.duplicated(KEY).any(),"nonunique keys")
    add=edits[edits.operation=="INSERT_IF_ABSENT"]
    preserve=edits[edits.operation=="PRESERVE_IF_PRESENT"]
    check(len(add)==36 and len(preserve)==1,"patch scope")
    check(old.merge(add,on=KEY).empty,"already present")
    rev=pd.read_parquet(correction).iloc[0]
    check(p.digest(incoming)==rev.source_sha256,"correction version")
    changed=api[api.ordinal==rev.ordinal].copy()
    check(len(changed)==1 and changed.security_id.item()==rev.security_id and
          changed.reportperiod.item()==rev.reportperiod and changed.date.item()==rev.filing_date and
          changed.dimension.item()==rev.dimension and int(changed.assets.item())==rev.expected_value,"asset match")
    changed["assets"]=str(rev.correct_value)
    changed["source_ticker"]=rev.original_ticker
    changed["accession"]=rev.accession
    changed["accepted_utc"]=pd.to_datetime(rev.accepted_utc,utc=True)
    changed["operation"]="CORRECT_VENDOR_FIELD"
    for e,target in [(add,api),(preserve,old)]:
        t=e[KEY+AMOUNTS].copy()
        t[AMOUNTS]=t[AMOUNTS].astype(str)
        check(len(target.merge(t,on=KEY+AMOUNTS,validate="1:1"))==len(e),"SEC values")
    additions=api.merge(add[KEY+["accession","accepted_utc","operation"]],on=KEY,validate="1:1")
    additions["source_ticker"]=additions.ticker
    delta=pd.concat([additions,changed],ignore_index=True)
    check(old.merge(delta,on=KEY).empty and not delta.duplicated(KEY).any(),"key conflict")
    delta["currency"]="USD"
    delta["source_version"]="api_20261212"
    delta["strict_known_at_proven"]=False
    delta["multiple_versions"]=False
    delta["release_state"]="HELD_CLOCK"
    old["source_version"]="local_20261201"
    old["source_ticker"]=old.ticker
    old["strict_known_at_proven"]=False
    old["release_state"]="HELD_CLOCK"
    merged=pd.concat([old,delta],ignore_index=True)
    merged["multiple_versions"]=merged.duplicated(["security_id","dimension","reportperiod"],keep=False)
    check(not merged.duplicated(["source_version","ordinal"]).any(),"row identity")
    check(merged.iloc[:len(old)][KEY+AMOUNTS].equals(old[KEY+AMOUNTS]),"frozen data changed")
    check(len(merged)==327825,"rows")
    return merged,delta,edits


def quote_changes(path):
    quotes=pd.read_parquet(path)
    row=quotes[quotes.operation=="INSERT_IF_ABSENT"].copy()
    check(len(row)==1 and row.ticker.item()=="FIGR" and row.day.item()=="2025-09-11" and
          float(row.new.item())==31.11,"quote")
    plan=p.load(Path(p.load(p.PLAN/"公共输入候选索引.json")["price"]["path"]))
    for part in plan["partitions"]:
        found=pq.read_table(part["path"],columns=["date"],filters=[
            ("permaticker","=",645208),("date","=",date(2025,9,11))])
        check(len(found)==0,"existing FIGR quote")
    row["close_usd_cents"]=3111
    row["release_state"]="HELD_CLOCK"
    row["source_sha256"]=p.load(API/"API全历史核对.json")["sha256"]["stocks.zip"]
    return row,quotes[quotes.operation.isin(["ALIAS_REVIEW_ONLY","HOLD_UNIT"])]


def package(files):
    data={name:Path(pinned(pin)).read_bytes() for name,pin in files.items()}
    metadata=dict(version=OUT.name,scope="Source records only. No signal release.",
        key=KEY,ordinal_key=["source_version","ordinal"],files={n:hashlib.sha256(v).hexdigest() for n,v in data.items()},
        rules=["Apply financial additions by key only if absent, keep SPDC, correct MACI only at the verified vendor version.",
               "FIGR is a closing price only. No fabricated OHLC, volume or arrival time.",
               "Exclude late accessions. Hold unresolved aliases and unit prices. Never overwrite frozen snapshots."])
    data["manifest.json"]=json.dumps(metadata,ensure_ascii=False,sort_keys=True,indent=2).encode()
    path=OUT/ZIP
    p.require_external_output(path)
    if not path.exists():
        with p.TemporaryDirectory(dir=OUT) as tmp:
            draft=Path(tmp)/ZIP
            with ZipFile(draft,"w") as z:
                for name,body in sorted(data.items()):
                    z.writestr(ZipInfo(name),body,compress_type=ZIP_DEFLATED)
            draft.rename(path)
    with ZipFile(path) as z:
        check(sorted(z.namelist())==sorted(data) and all(z.read(k)==v for k,v in data.items()),"archive readback")
    return dict(path=str(path),sha256=p.digest(path),bytes=path.stat().st_size)


def run():
    patch,baseline,incoming,correction,quote=verify()
    merged,delta,edits=financial(patch,baseline,incoming,correction)
    fig,holds=quote_changes(quote)
    source=pinned(patch["quarantine"])
    blocked=pd.read_parquet(source)
    check(len(blocked)==3 and blocked.late.all() if "late" in blocked else
          len(blocked)==3 and blocked.state.eq("HELD_CLOCK").all(),"holds")
    files={}
    for name,df in [("财报更正与补入",delta),("财报原件核对",edits),("金额条件",pd.read_parquet(correction)),
                    ("行情补入",fig),("行情待核",holds),("晚到隔离",blocked)]:
        files[name+".parquet"]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(df,preserve_index=False))
    report=dict(version=OUT.name,inputs=p.digest(OUT/"输入.json"),files=files,archive=package(files),
        financial=publish(OUT/"财报有效视图.parquet",pa.Table.from_pandas(merged,preserve_index=False)),
        quote_base=p.load(p.PLAN/"公共输入候选索引.json")["price"]["path"],strict_known_at_proven=False)
    commit(OUT/"版本.json",report)
    print(report["archive"],report["financial"]["rows"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
