"""Test candidate aliases against historical symbols and exact SEC separation boundaries."""
from pathlib import Path
from decimal import Decimal
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from alias_sources import OUT as EVENT
from current_sources import CURRENT,Sources
from gp_api_check import OUT as API
from roc_history import OUT as ROC
from daily_scope import check,pinned
from month_scope import publish,calendar
from roc_trial import commit
import 计划 as p

OUT=ROC.parent/"证券沿革重放-v1"


def extract(path):
    result=[]
    offset=0
    for b in pq.ParquetFile(path).iter_batches(batch_size=131072):
        keep=pc.is_in(b.column("ticker"),value_set=pa.array(["BKHA","MACI","BKHAU","MACIU"]))
        if pc.any(keep).as_py():
            f=b.filter(keep).to_pandas()
            f["original_ordinal"]=pc.indices_nonzero(keep).to_numpy()+offset
            result.append(f)
        offset+=len(b)
    return pd.concat(result,ignore_index=True)


def run():
    sec=p.load(EVENT/"分拆日期原件.json")
    for v in sec.values():
        pinned(v["filing"])
    reader=Sources()
    raw=Path(reader.prices["source"]["path"])
    pairs=pinned(dict(path=API/"可补端点对照.parquet",sha256=p.load(API/"旧包与API端点对照.json")["file_sha"]))
    pins={str(f):p.digest(f) for f in [CURRENT,raw,pairs,EVENT/"分拆日期原件.json",ROC/"汇总.json",Path(__file__)]}
    commit(OUT/"输入.json",pins)
    original=extract(raw)
    ref=reader.review.copy()
    check(set(ref.share)=={"BKHA","MACI"} and len(ref)==800,"review")
    dates={"BKHA":"2024-05-13","MACI":"2024-07-17"}
    check(ref.share.map(dates).eq(ref.separation).all(),"SEC boundaries")
    ref["accession"]=ref.share.map({k:v["accession"] for k,v in sec.items()})
    ref["accepted_utc"]=pd.to_datetime(ref.share.map({k:v["accepted"] for k,v in sec.items()}),utc=True)
    orig=original.rename(columns={"ticker":"share","date":"day"})
    joined=ref.merge(orig,on=["share","day"],how="left",validate="1:1")
    joined["after_separation"]=joined.day>=joined.separation
    check(joined.after_separation.eq(joined.operation.eq("ALIAS_REVIEW_ONLY")).all(),"unit boundary")
    valid=joined[joined.after_separation].copy()
    print("daily",len(valid),"missing",valid.close.isna().sum(),"symbols",original.groupby("ticker").size().to_dict())
    check(valid.close.notna().all(),"missing ordinary prices")
    check(valid.close.map(Decimal).eq(valid.new.map(Decimal)).all(),"different closes")
    check(valid.close.map(Decimal).gt(0).all(),"invalid price")
    valid["zero_volume"]=valid.volume.map(Decimal).eq(0)
    valid["unit"]="USD"
    valid["release_state"]="HELD_CLOCK"
    eligible=pd.read_parquet(pairs)
    eligible=eligible[eligible.ticker.isin(["VESI","EVRL"])].copy()
    check(len(eligible)==780,"pairs")
    records=[]
    for r in p.load(ROC/"汇总.json")["months"]:
        if Path(r["path"]).stem<"2024-05":
            continue
        data=pq.ParquetFile(pinned(r)).read(columns=["security_id","observation_date","lag_day","numerical_status","cutoff_utc"]).to_pandas()
        records.append(data[data.security_id.isin(eligible.security_id)])
    keys=["security_id","observation_date","lag_day"]
    test=eligible.merge(pd.concat(records),on=keys+["numerical_status"],validate="1:1")
    check(len(test)==780 and test.numerical_status.eq("MISSING_REQUIRED_ENDPOINT").all(),"frozen keys")
    dates=list(calendar())
    ledger=valid.set_index(["security_id","day"])
    rows=[]
    for r in test.itertuples():
        check(dates.index(r.observation_date)-dates.index(r.lag_day)==10,"window")
        row=dict(security_id=r.security_id,observation_date=r.observation_date,lag_day=r.lag_day,
                 cutoff_utc=r.cutoff_utc,release_state="HELD_CLOCK",status="UNIT_BOUNDARY")
        if (r.security_id,r.lag_day) in ledger.index:
            a=ledger.loc[r.security_id,r.lag_day]
            b=ledger.loc[r.security_id,r.observation_date]
            check(a.share==b.share and a.accession==b.accession,"lineage")
            x,y=Decimal(a.close),Decimal(b.close)
            result=float(100*(y-x)/x)
            check(abs(result-r.model_roc_pct)<1e-10,"independent ROC")
            row.update(share=a.share,lag_row=int(a.original_ordinal),current_row=int(b.original_ordinal),
                       status="ANNOUNCEMENT_VISIBLE" if a.accepted_utc<=pd.Timestamp(r.cutoff_utc) else "RETROSPECTIVE_ONLY",
                       accession=a.accession,zero_volume=bool(a.zero_volume or b.zero_volume),roc_pct=result)
        rows.append(row)
    replay=pd.DataFrame(rows)
    check(replay.roc_pct.notna().sum()==758,"window count")
    for col in ["lag_row","current_row"]:
        replay[col]=replay[col].astype("Int64")
    report=dict(inputs=p.digest(OUT/"输入.json"),clock_proven=False,
                counts=replay.status.value_counts().to_dict(),zero_volume_pairs=int(replay.zero_volume.sum()),
                quotes=publish(OUT/"历史代码端点.parquet",pa.Table.from_pandas(valid,preserve_index=False)),
                replay=publish(OUT/"逐键对照.parquet",pa.Table.from_pandas(replay,preserve_index=False)))
    commit(OUT/"复核.json",report)
    print(report["counts"],report["zero_volume_pairs"])


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        run()
