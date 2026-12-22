"""Isolate confirmed late accessions and apply the documented KHC hold only to its scope."""
import csv
import io
from pathlib import Path
from zipfile import ZipFile
import pandas as pd
import pyarrow as pa
import 计划 as p
from gp_sec_index import RAW, OUT as SEC, STORE
from gp_sec_links import OUT as LINKS
from daily_scope import check,pinned
from month_scope import publish
from roc_trial import commit

OUT=LINKS.parent/"时点差异隔离-v1"


def run():
    overlay=Path(p.load(p.INTERFACE)["datasets"]["KHC_asset_version_overlay"])
    check(p.digest(overlay)==p.load(STORE/"输入.json")["files"][str(overlay)],overlay)
    o=p.load(overlay)
    check(p.digest(Path(o["source_path"]))==o["source_sha256"],"overlay source")
    sec=pd.read_parquet(pinned(p.load(SEC/"汇总.json")["申报索引"]))
    for acc,r in o["original_sources"].items():
        pinned(r)
        row=sec[(sec.cik=="0001637459") & (sec.accessionNumber==acc)]
        check(len(row)==1 and row.accepted_utc.iloc[0]==pd.Timestamp(r["acceptance_at_utc"]),acc)
    pins=p.load(LINKS/"汇总.json")
    monthly=pd.read_parquet(pinned(pins["逐月数值核对"]))
    candidates=pd.read_parquet(pinned(pins["原报候选"]))
    late=monthly[monthly.late].copy()
    trace=late.explode("ordinal").merge(candidates,on=["security_id","ordinal"])
    trace=trace[trace.accepted_utc>pd.to_datetime(trace.cutoff_utc,utc=True)]
    check(len(trace)==len(late)==3 and set(trace.accessionNumber)=={"0001075531-15-000074"},"late")
    fsds=[]
    hashes={}
    for q in [2,4]:
        path=RAW/"fsds"/f"2015q{q}.zip"
        hashes[str(path)]=p.digest(path)
        check(hashes[str(path)]==p.load(Path(str(path)+".meta.json"))["sha256"],path)
        with ZipFile(path) as z, z.open("sub.txt") as file:
            for r in csv.DictReader(io.TextIOWrapper(file,encoding="utf8"),delimiter="\t"):
                if r["cik"]=="1075531" and r["period"]=="20150331" and r["form"].startswith("10-Q"):
                    fsds.append({k:r[k] for k in ["adsh","period","filed","accepted","form"]})
    check(len(fsds)==1 and fsds[0]["adsh"]==trace.accessionNumber.iloc[0],"FSDS")
    accepted=pd.Timestamp(fsds[0]["accepted"],tz="America/New_York").tz_convert("UTC")
    check(trace.accepted_utc.dt.floor("min").eq(accepted.floor("min")).all(),"FSDS clock")
    trace["state"]="HELD_CLOCK"
    trace["reason"]="ACCESSION_ACCEPTED_AFTER_CUTOFF"
    khc=monthly[monthly.security_id==o["security_id"]].copy()
    t=pd.to_datetime(khc.cutoff_utc,utc=True)
    khc["in_hold"]=(t>=pd.Timestamp(o["nonreliance_at_utc"])) & (t<pd.Timestamp(o["corrected_10K_acceptance_utc"]))
    khc["asset_version"]="OTHER_PERIOD"
    same=khc.last_input_period==o["reportperiod"]
    khc.loc[same,"asset_version"]="ORIGINAL"
    khc.loc[same & khc.in_hold,"asset_version"]="HELD"
    khc.loc[same & (t>=pd.Timestamp(o["corrected_10K_acceptance_utc"])),"asset_version"]="CORRECTED"
    check((t[same]>=pd.Timestamp(o["original_acceptance_utc"])).all(),"KHC time")
    report=dict(inputs={str(k):p.digest(k) for k in [Path(__file__),overlay,LINKS/"汇总.json",SEC/"汇总.json"]},
                archives=hashes,fsds=fsds,late=len(trace),khc_versions=khc.asset_version.value_counts().to_dict(),
                khc_review=khc.loc[khc.in_hold,"observation_date"].tolist(),release=False)
    for name,data in [("晚到隔离",trace),("KHC版本核对",khc)]:
        report[name]=publish(OUT/(name+".parquet"),pa.Table.from_pandas(data,preserve_index=False))
    commit(OUT/"汇总.json",report)
    print(report["late"],report["khc_versions"],report["khc_review"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
