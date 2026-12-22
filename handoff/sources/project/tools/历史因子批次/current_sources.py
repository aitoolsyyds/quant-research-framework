"""Read the selected historical research snapshot, independent of frozen trial readers."""
from datetime import date
from decimal import Decimal
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
from corrected_inputs import BASE,OUT,KEY
from daily_scope import pinned,check
from roc_trial import commit
import 计划 as p

CURRENT=BASE/"当前版本.json"


class Sources:
    def __init__(self,selection=None):
        pointer=p.load(CURRENT) if selection is None else selection
        manifest=pinned(pointer)
        check(manifest.resolve().is_relative_to(BASE.resolve()),"unexpected storage")
        p.require_external_output(manifest)
        self.meta=p.load(manifest)
        self.facts=pinned(self.meta["financial"])
        files=self.meta["files"]
        self.extra=pd.read_parquet(pinned(files["行情补入.parquet"]))
        self.held=pd.read_parquet(pinned(files["晚到隔离.parquet"]))
        self.review=pd.read_parquet(pinned(files["行情待核.parquet"]))
        self.prices=p.load(pinned(pointer["quotes"]))

    def financial(self,sid,cutoff=None):
        df=pq.read_table(self.facts,filters=[("security_id","=",sid)]).to_pandas()
        if cutoff is not None:
            at=pd.Timestamp(cutoff)
            check(at.tzinfo is not None,"cutoff needs timezone")
            df=df[(pd.to_datetime(df.modeled_utc,utc=True)<=at)&
                  (df.accepted_utc.isna() | (df.accepted_utc<=at))]
            held=self.held[self.held.security_id==sid]
            if len(held) and (pd.to_datetime(held.accepted_utc,utc=True)>at).any():
                # Quarantine the specific accession's report only, across all earlier cutoffs.
                df=df[~((df.reportperiod=="2015-03-31")&(df.date=="2015-05-07"))]
        return df

    def close_usd(self,sid,day):
        mask=lambda df:(df.security_id==sid)&(df.day==day)
        review=self.review[mask(self.review)]
        if len(review):
            return None,review.operation.item()
        extra=self.extra[mask(self.extra)]
        if len(extra):
            return Decimal(int(extra.close_usd_cents.item()))/100,"HELD_CLOCK"
        values=[]
        for part in self.prices["partitions"]:
            rows=pq.read_table(part["path"],columns=["close"],filters=[
                ("permaticker","=",int(sid.removeprefix("SHARADAR:"))),("date","=",date.fromisoformat(day))])
            values.extend(rows["close"].to_pylist())
        check(len(values)<=1,"duplicate quote")
        return (Decimal(str(values[0])),"HELD_CLOCK") if values else (None,"MISSING")


def test(reader):
    facts=pq.ParquetFile(reader.facts).read().to_pandas()
    check(len(facts)==327825 and not facts.duplicated(KEY).any(),"scope")
    check(facts.release_state.eq("HELD_CLOCK").all(),"unapproved release")
    check(len(reader.financial("SHARADAR:195214").query("source_version=='api_20261212'"))==36,"NLST")
    spdc=reader.financial("SHARADAR:124503")
    check(spdc[(spdc.date=="2016-02-16")&(spdc.dimension=="ARQ")].gp.item()=="988000","SPDC")
    maci=reader.financial("SHARADAR:641950")
    check(maci[maci.reportperiod=="2024-03-31"].assets.item()=="56435","MACI")
    check(reader.financial("SHARADAR:641950","2024-06-10T20:00:01Z").empty,"MACI clock")
    for row in reader.held.itertuples():
        df=reader.financial(row.security_id,row.cutoff_utc)
        check(not df.reportperiod.eq("2015-03-31").any(),"late statement")
    check(reader.financial("SHARADAR:196456","2015-12-31T21:00:01Z").reportperiod.eq("2015-03-31").any(),"later")
    check(reader.close_usd("SHARADAR:645208","2025-09-11")== (Decimal("31.11"),"HELD_CLOCK"),"FIGR")
    check(reader.close_usd("SHARADAR:645208","2025-09-25")[0]==Decimal("40.33"),"existing quote")
    for op,df in reader.review.groupby("operation"):
        row=df.iloc[0]
        check(reader.close_usd(row.security_id,row.day)==(None,op),op)


def activate():
    plan=p.load(p.PLAN/"公共输入候选索引.json")
    quote=Path(plan["price"]["path"])
    selection=dict(path=str(OUT/"版本.json"),sha256=p.digest(OUT/"版本.json"),
                   quotes=dict(path=str(quote),sha256=p.digest(quote)),reader_sha256=p.digest(Path(__file__)))
    test(Sources(selection))
    commit(CURRENT,selection)
    test(Sources())
    print(CURRENT,p.digest(CURRENT))


if __name__=="__main__":
    p.require_external_output(BASE)
    with p.external_output_lock(BASE/"activate.lock"):
        activate()
