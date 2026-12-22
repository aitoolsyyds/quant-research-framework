"""Distinguish zero-volume seeds from missing trading history without replacing prices."""
from decimal import Decimal
from pathlib import Path
import pandas as pd
import pyarrow as pa
from natr_unit_replay import OUT,raw_quotes
from daily_scope import check,pinned
from month_scope import publish,calendar
from roc_trial import commit
import 计划 as p


def run():
    meta=p.load(OUT/"汇总.json")
    facts=pd.read_parquet(pinned(meta["values"]))
    prices=Path(p.load(p.PLAN/"公共输入候选索引.json")["price"]["path"])
    raw=Path(p.load(prices)["source"]["path"])
    check(p.digest(raw)==p.load(OUT/"输入.json")[str(raw)],raw)
    data=raw_quotes(raw,facts.ticker.unique().tolist())
    sessions=list(calendar())
    rows=[]
    for ticker,group in facts.groupby("ticker"):
        first=group.iloc[0]
        seed=first.seed_date
        prices=data[(data.ticker==ticker)&(data.date>=first.sec_day)].set_index("date").sort_index()
        positive=prices[prices.volume.map(Decimal)>0]
        before=positive.loc[:seed]
        after=positive.loc[seed:]
        mark=before.index[-1] if len(before) else None
        following=after.index[0] if len(after) else None
        price=prices.loc[seed] if seed in prices.index else None
        stale=(sessions.index(seed)-sessions.index(mark)) if mark else None
        matches=bool(price is not None and mark and Decimal(price.close)==Decimal(before.iloc[-1].close))
        if seed<first.sec_day:
            kind="BEFORE_SEPARATION"
        elif first.seed_volume>0:
            kind="TRADED"
        elif mark is None:
            kind="NO_PRIOR_POSITIVE_VOLUME"
        else:
            kind="ZERO_VOLUME_PRIOR_TRADE"
        rows.append(dict(ticker=ticker,security_id=first.security_id,seed=seed,sec_day=first.sec_day,
            first_positive=positive.index.min(),last_positive_through_seed=mark,first_positive_from_seed=following,
            stale_sessions=stale,unchanged_close=matches,seed_volume=int(first.seed_volume),status=kind,
            affected_values=len(group),prior_raw_ordinal=int(before.iloc[-1].ordinal) if mark else None,
            seed_raw_ordinal=int(first.raw_seed_ordinal),strict_known_at_proven=False))
    frame=pd.DataFrame(rows)
    for col in ["prior_raw_ordinal","stale_sessions"]:
        frame[col]=frame[col].astype("Int64")
    check(frame.affected_values.sum()==12783,"population")
    print(frame[["ticker","first_positive","stale_sessions","unchanged_close","status"]].to_string(index=False))
    commit(OUT/"起算量核对.json",dict(inputs=p.digest(OUT/"汇总.json"),code=p.digest(Path(__file__)),
        by_state=frame.groupby("status").affected_values.sum().to_dict(),
        evidence=publish(OUT/"起算日前后成交.parquet",pa.Table.from_pandas(frame,preserve_index=False))))


if __name__=="__main__":
    p.require_external_output(OUT)
    with p.external_output_lock(OUT/"run.lock"):
        run()
