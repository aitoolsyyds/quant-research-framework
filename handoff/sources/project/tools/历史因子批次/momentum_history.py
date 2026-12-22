"""Reconstruct frozen 12–1 JKP windows and compare against the legacy pilot."""
import importlib.util
import json
import sys
from pathlib import Path
from collections import Counter
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from daily_scope import check, pinned
from month_scope import BASE, TASKS, calendar, publish
from price_grid import verify_inputs, Grid, OUT as QUOTES
from roc_trial import commit

SID="JKP153:ret_12_1"
OUT=p.LIBRARY/"指标/JKP153%3Aret_12_1/研究试算/月末v1"
KERNEL=p.BOARD/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_市场66与月窗组件_v8/JKP31_monthly_price_index_components_v1/monthly.py"
SHA="49a18d8b8e2af80d66bc7310c0e29759dcc44c80daf180d1d10258f9b4cd02e7"


def compute(limit):
    manifest=verify_inputs()
    check(p.digest(KERNEL)==SHA and p.digest(TASKS)==p.MVP_TABLE_SHA256,"source drift")
    spec=importlib.util.spec_from_file_location("monthly_kernel",KERNEL)
    kernel=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(kernel)
    tasks=[r for r in p.read_csv(TASKS) if r["mvp_source_id"]==SID]
    roster=p.load(BASE/"月末范围.json")
    contract=next(r for r in p.read_csv(p.PLAN/"指标与组件.csv") if r["source_id"]==SID)
    check(p.digest(Path(contract["definition"]))==contract["definition_sha256"],SID)
    params=json.loads(contract["parameters"])
    check((params["i"],params["j"],params["minimum_count"])==(1,12,13),params)
    old={}
    for r in tasks:
        month=r["month"]
        folder=p.WORKSPACE/"runs"/("pilot6-"+month.replace("-","")+"-delayed-v1")
        if (folder/"receipt.json").is_file():
            old[month]=dict(path=str(folder/"raw_factors.csv"),sha256=p.load(folder/"receipt.json")["values_sha256"])
    commit(OUT/"输入.json",dict(scope=p.digest(BASE/"月末范围.json"),price=p.digest(QUOTES/"行情核对.json"),
                               kernel=SHA,code=p.digest(Path(__file__)),contract=contract,legacy=old,
                               strict_known_at_proven=False,task_sha256=p.MVP_TABLE_SHA256))
    ends={d[:7]:d for d in calendar()}
    months=list(ends)
    grid=Grid(manifest,ends["2014-01"],ends["2025-12"],["closeadj"])
    pos={d:i for i,d in enumerate(grid.days)}
    starts={int(r["permaticker"]):r["source_min_date"][:7] for r in p.read_csv(Path(manifest["security_index"]))}
    records=[]
    totals=Counter()
    legacy=Counter()
    for task in tasks:
        month=task["month"]
        idx=months.index(month)
        window=months[idx-12:idx]
        dates=[ends[m] for m in window]
        keys=pq.read_table(pinned(roster[task["batch_id"]]))
        check(set(keys["observation_date"].to_pylist())=={ends[month]} and
              set(keys["formula_version"].to_pylist())=={contract["formula_version"]},month)
        _,j=grid.positions(keys)
        ix=np.ix_([pos[d] for d in dates],j)
        locs=grid.loc[ix].T
        prices=grid.data["closeadj"][ix].T
        check(not np.any(grid.mask[ix]&800) and np.all(prices[locs>=0]>0),month)
        values=[]
        states=[]
        prior={}
        if month in old:
            prior={r["security_id"]:r for r in p.read_csv(pinned(old[month])) if r["factor"]=="mom12_1"}
            check(len(prior)==400,month)
        for sid,ident,series in zip(keys["security_id"].to_pylist(),grid.ids[j],prices.tolist(),strict=True):
            slots=[]
            for n,x in enumerate(series):
                change=x/series[n-1]-1 if n and x>0 and series[n-1]>0 else None
                slots.append(dict(month=window[n],ret=change))
            slots.append(dict(month=month,ret=None))
            origin=starts[ident]
            if origin>window[0]:
                slots=[r for r in slots if r["month"]>=origin]
            result=kernel.calculate(slots,params)
            val=result["raw"]
            check((val is not None)==all(v>0 for v in series),sid)
            if val is not None:
                check(abs(val-(series[-1]/series[0]-1))<1e-11*max(1,abs(val)),sid)
            values.append(val)
            states.append(result["status"])
            if sid in prior:
                row=prior[sid]
                if row["state"]=="FINITE" and val is not None:
                    legacy["match" if np.isclose(float(row["raw"]),val,atol=1e-12,rtol=1e-12) else "different"]+=1
                else:
                    legacy["both_missing" if row["state"]!="FINITE" and val is None else "missing_diff"]+=1
        table=keys.append_column("modeled_return",pa.array(values,type=pa.float64()))
        for name,column in dict(numerical_status=pa.array(states),release_state=pa.repeat("HELD_CLOCK",len(keys)),
             closeadj=pa.FixedSizeListArray.from_arrays(pa.array(prices.ravel(),mask=locs.ravel()<0),12),
             source_row_ids=pa.FixedSizeListArray.from_arrays(pa.array(locs.ravel(),mask=locs.ravel()<0),12)).items():
            table=table.append_column(name,column)
        record=publish(OUT/(month+".parquet"),table)
        record.update(month=month,endpoint_dates=dates,counts=dict(Counter(states)),binding=p.digest(OUT/"输入.json"))
        commit(OUT/(month+".json"),record)
        records.append(record)
        totals.update(states)
        if len(records)==limit or month.endswith("-12"):
            print(month,totals,legacy,flush=True)
        if len(records)==limit:
            return
    check(len(records)==132 and sum(totals.values())==346942,"coverage")
    commit(OUT/"汇总.json",dict(counts=dict(totals),months=records,legacy_comparison=dict(legacy),strict_known_at_proven=False))


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        compute(int(sys.argv[1]) if len(sys.argv)>1 else None)

