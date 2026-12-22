"""NATR model-clock reconstruction, fixed start per version, no prefix restarts."""
from collections import Counter
import importlib.util
from pathlib import Path
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import 计划 as plan
from daily_scope import check, pinned
from price_grid import Grid, verify_inputs, OUT as QUOTES
from roc_trial import commit

BASE = plan.BOARD / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
LIB = BASE / "A_OHLCV与递归组件_v3"
SID = "TALIB::NATR"
FROZEN = "PROJECT_STATE_SEED20180102_DAILY_v1"
EARLY = "RESEARCH_SEED20140102_DAILY_v1"
ROOT = plan.LIBRARY / "指标/TALIB%3A%3ANATR/研究试算"
PROFILES = {FROZEN: ("2018-01-02","2018-01","2025-12"), EARLY: ("2014-01-02","2015-01","2017-12")}


def freeze(version, folder):
    manifest = verify_inputs()
    seed, start, end = PROFILES[version]
    paths = {LIB/"native.py":"7fc7796b717bcb2bfb34655b139af0b62f4bf988d4c0a1acfe68476e674691d9",
             LIB/"source_reference.dylib":"dcfd617392d9524bd95cf7d5625217e79b1eacc49811c1a630d02dc3cdb551fd",
             LIB/"contract.json":"31565a7b47953dbcc2cae38df79a38f5e206f219b26e66e72baba5f336193f16",
             plan.PLAN/"MVP首批任务表.csv":plan.MVP_TABLE_SHA256}
    for path, sha in paths.items():
        check(plan.digest(path)==sha, path)
    config = plan.load(LIB/"contract.json")["functions"][SID]
    pinned(config["source_C"])
    check(config["category"]=="STRICT_PREFIX_STATE" and config["parameters"]=={"optInTimePeriod":14}, SID)
    tasks = [r for r in plan.read_csv(plan.PLAN/"MVP首批任务表.csv")
             if r["mvp_source_id"]==SID and start<=r["month"]<=end]
    check(len(tasks)==(36 if version==EARLY else 96), "months")
    keys = {}
    for task in tasks:
        r = plan.load(Path(task["batch_root"])/"资格预检/候选键预检.json")
        check(r["batch_id"]==task["batch_id"] and task["formula_version"]==FROZEN and
              r["task_sha256"]==plan.MVP_TABLE_SHA256 and r["audit_sha256"]==plan.digest(Path(r["audit"])),r["batch_id"])
        keys[task["month"]] = dict(path=r["file"],sha256=r["sha256"],rows=r["keys"])
    for path in (Path(__file__), Path(__file__).with_name("price_grid.py"), QUOTES/"行情核对.json"):
        paths[path] = plan.digest(path)
    commit(folder/"输入.json",dict(profile=version,seed=seed,period=14,keys=keys,reset=False,
        scope="MODELED_ONLY", strict_known_at_proven=False, files={str(k):v for k,v in paths.items()},
        source=config["source_C"],early_rationale="one complete calendar year of warmup before 2015; no splice"))
    spec=importlib.util.spec_from_file_location("natr_oracle",LIB/"native.py")
    native=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    return manifest, tasks, keys, native


def calculate(grid, native):
    h,l,c = (grid.data[k] for k in ("high","low","close"))
    n,w = c.shape
    valid = grid.loc>=0
    check(not np.any(grid.mask & 782), "HLC flags")
    check(np.all((h>=l)[valid]) and np.all((l>0)[valid]) and np.all((c>0)[valid]),"HLC")
    stop = np.where(valid.all(axis=0),n,(~valid).argmax(axis=0))
    atr = np.full_like(c,np.nan)
    total = np.zeros(w)
    beta = 13.0/14.0
    for i in range(1,n):
        tr = np.maximum.reduce((h[i]-l[i], np.abs(h[i]-c[i-1]),np.abs(l[i]-c[i-1])))
        if i<=14:
            total += tr
            if i==14:
                atr[i] = total/14
        else:
            atr[i]=(1-beta)*tr+beta*atr[i-1]
        atr[i,stop<=i]=np.nan
    pct=(atr/c)*100
    check(not np.any(np.isfinite(pct[:14])), "warmup")
    max_error=0.
    for j,last in enumerate(stop):
        check(not np.isfinite(pct[last:,j]).any(),"reset")
        if last<=14:
            continue
        start,ref=native.call(SID,{k:v[:last,j] for k,v in grid.data.items()})
        expected=np.asarray(ref["outReal"])
        actual=pct[14:last,j]
        check(start==14 and expected.shape==actual.shape and
              np.allclose(expected,actual,atol=1e-11,rtol=1e-12),int(grid.ids[j]))
        max_error=max(max_error,float(np.abs(expected-actual).max()))
    print("oracle",grid.days[0],int((stop>14).sum()),max_error,flush=True)
    return stop,atr,pct,max_error

def run(version,folder,limit):
    manifest,tasks,keys,native=freeze(version,folder)
    binding=plan.digest(folder/"输入.json")
    seed=PROFILES[version][0]
    grid=Grid(manifest,seed,tasks[-1]["last_observation"],["high","low","close"])
    stop,atr,pct,error=calculate(grid,native)
    days=np.array(grid.days)
    counts=Counter()
    receipts=[]
    for task in tasks:
        month=task["month"]
        table=pq.read_table(pinned(keys[month]))
        check(len(table)==keys[month]["rows"] and
              set(table["source_id"].to_pylist())=={SID} and set(table["component"].to_pylist())=={"outReal"}
              and set(table["formula_version"].to_pylist())=={FROZEN} and
              not any(table["strict_known_at_proven"].to_pylist()),month)
        i,j=grid.positions(table)
        check(set(days[i])=={d for d in grid.days if d.startswith(month)},month)
        missing=stop[j]<=i
        ready=(~missing)&(i>=14)
        check(np.array_equal(np.isfinite(pct[i,j]),ready),month)
        status=np.select([ready,missing & (stop[j]==0),missing],
                        ["VALID","MISSING_SEED","BROKEN_PREFIX"],default="WARMUP")
        if version!=FROZEN:
            table=table.set_column(table.schema.get_field_index("formula_version"),"formula_version",pa.repeat(version,len(i)))
        columns=dict(seed_date=pa.repeat(seed,len(i)),prefix_sessions=pa.array(i+1),
            first_missing_day=pa.array(days[np.minimum(stop[j],len(days)-1)],mask=~missing),
            atr=pa.array(atr[i,j],mask=~ready), close=pa.array(grid.data["close"][i,j],mask=grid.loc[i,j]<0),
            modeled_natr_pct=pa.array(pct[i,j],mask=~ready), numerical_status=pa.array(status),
            release_state=pa.repeat("HELD_CLOCK",len(i)))
        for k,v in columns.items():
            table=table.append_column(k,v)
        path=folder/(month+".parquet")
        plan.require_external_output(path)
        if not path.exists():
            with plan.TemporaryDirectory(dir=folder) as tmp:
                draft=Path(tmp)/path.name
                pq.write_table(table,draft,compression="zstd")
                check(pq.read_table(draft).equals(table),month)
                draft.rename(path)
        check(pq.read_table(path).equals(table),path)
        record=dict(path=str(path),sha256=plan.digest(path),counts=dict(Counter(status.tolist())),binding=binding)
        commit(folder/(month+".json"),record)
        counts.update(record["counts"])
        receipts.append(record)
        if len(receipts)==limit or month.endswith("-12"):
            print(month,counts,flush=True)
        if len(receipts)==limit:
            return
    check(sum(counts.values())==sum(r["rows"] for r in keys.values()),"coverage")
    verify_inputs()
    commit(folder/"汇总.json",dict(profile=version,counts=dict(counts),months=receipts,
        native_max_abs_pct_points=error,strict_known_at_proven=False))


if __name__=="__main__":
    version=FROZEN if sys.argv[1]=="frozen" else EARLY
    check(sys.argv[1] in ("early","frozen"),"profile")
    folder=ROOT/version
    plan.require_external_output(folder)
    folder.mkdir(parents=True,exist_ok=True)
    with plan.external_output_lock(folder/"run.lock"):
        run(version,folder,int(sys.argv[2]) if len(sys.argv)>2 else None)

