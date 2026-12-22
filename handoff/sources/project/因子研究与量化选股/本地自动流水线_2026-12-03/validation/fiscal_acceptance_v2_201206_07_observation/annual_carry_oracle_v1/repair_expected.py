"""Rebuild only the frozen annual oracle branch using author-defined overlap priority."""
from collections import Counter, defaultdict
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import gzip
import importlib.util
import io
import json
import os
import sys

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[2]
NUM=PIPE.parent/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
ENGINE=NUM/"C_财报162逐年独立预期入口_v116/year_oracle.py"
ENGINE_SHA="85f6f7d86670c020b8f8473250afe3bcf575d65c4e40f27a24e11c52b1f66f8c"
OWNER_RULE=PIPE.parent/"数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/DataDownloads/CompustatAnnual.py"
OWNER_SHA="231343c3f9d54c88d4fbc303b28556571e07e09f778134519f5d45595b68701d"
FROZEN=NUM/"C_财报162逐年独立预期通用适配_v118/runs/year_2012_v1/READY.json"
FROZEN_SHA="3bfdf7530ea4535e92b3c815576e2c2ff8efc2ae2e3b14e899be3ae4ef8d843a"
PERIODS=("201206","201207","201208","201209")


def month_grid(reports, since):
    """Same 12-month carry after +6, with the latest report winning a collision."""
    grid={}
    for month, report in sorted(reports.items()):
        for active in range(month+6,min(month+18,since+1)):
            grid[active]=report
    return grid


def require(ok,why):
    if not ok:
        raise ValueError(why)


def pinned(path,digest,cap=4<<20):
    require(path.is_absolute() and path.resolve()==path and path.stat().st_size<=cap,"PIN_BOUNDS")
    data=path.read_bytes()
    require(sha256(data).hexdigest()==digest,"PIN_CHANGED:"+str(path))
    return data


def jsonable(value):
    return json.loads(json.dumps(value,default=str,ensure_ascii=False))


def norm(value):
    return json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(",",":")).encode()


def key(row):
    return (row["security_id"],row["source_id"],row["period_id"],row["component_id"])


def boot():
    src=pinned(OWNER_RULE,OWNER_SHA).decode().splitlines()
    require("keep='last'" in src[268] and "keep='last'" in src[271] and "datadate" in src[267] and
            "datadate" in src[270],"AUTHOR_RULE_MISMATCH")
    pinned(ENGINE,ENGINE_SHA)
    spec=importlib.util.spec_from_file_location("_annual_carry_frozen_year_oracle",ENGINE)
    eng=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(eng)
    old=json.loads(pinned(FROZEN,FROZEN_SHA))
    return eng,old


def run():
    eng,old=boot()
    hist=eng.load(eng.HIST,"_historical")
    carrier=eng.load(eng.CARRIER,"_pinned_carrier")
    _,_,cards,_,_,_,flows=hist.scope()
    mods=hist.modules()
    annual=[c for c in cards if c["group"]==hist.A]
    require(len(annual)==28,"EXACT_ANNUAL_BRANCH_COUNT")
    scopes=eng.month_specs(json.loads(eng.read(eng.SAMPLE,eng.PUBLIC[eng.SAMPLE])),cards,PERIODS)
    vectors={}
    lines={}
    for m in PERIODS:
        pin=old["months"][m]["expected_rows"]
        raw=pinned(Path(pin["path"]),pin["sha256"])
        require(len(raw)==pin["bytes"],"FROZEN_EXPECTATION_INPUT_SIZE")
        lines[m]=gzip.decompress(raw).splitlines(keepends=True)
        vectors[m]={key(row):row for row in map(json.loads,lines[m])}
        require(set(vectors[m])==scopes[m]["keys"] and len(lines[m])==2916,"EXACT_FROZEN_KEY_AXIS")
    output=HERE/"expected_candidate"
    output.mkdir()
    runs=defaultdict(list)
    for m,s in scopes.items():
        for native in s["natives"]:
            runs[native].append(m)
    changed={m:{} for m in PERIODS}
    diff={m:[] for m in PERIODS}
    collisions={m:[] for m in PERIODS}
    exact_count=0
    ready_pin=old["inputs"]["carrier_ready"]
    with closing(carrier.Carrier(ready_pin,"REAL")) as source:
        oracle=hist.AtDate(mods,cards,flows)
        jkp=oracle.T.Reference(source.reference)
        osap=oracle.Ann.Reference(source.reference)
        for native,periods in sorted(runs.items()):
            records=tuple(source.records(native))
            for m in periods:
                clock=oracle.T.instant(scopes[m]["cutoff"])
                ctx=oracle.prepare(native,m,clock,records,jkp,osap)
                grid=month_grid(ctx["reports"],ctx["target"])
                require(set(grid)==set(ctx["grid"]),"GRID_KEY_DRIFT")
                shifted=[oracle.Ann.monthtext(k) for k,v in sorted(grid.items()) if v is not ctx["grid"][k]]
                if shifted:
                    collisions[m].append(dict(native=native,grid_months=shifted))
                for spec in annual:
                    k=(native,spec["source_id"],m,"raw_exact")
                    was=jsonable(oracle.answer(ctx,spec))
                    baseline=vectors[m][k]
                    require(was==baseline,"ORIGINAL_ORACLE_FAILED_EXACT_REPRODUCTION:"+str(k))
                    exact_count+=1
                    if not shifted:
                        continue
                    new=jsonable(oracle.answer(ctx|{"grid":grid},spec))
                    if new!=baseline:
                        changed[m][k]=new
                        fields=[f for f in new if new[f]!=was.get(f)]
                        diff[m].append(dict(key=k,actual_changed_fields=fields,old_state=was["state"],new_state=new["state"],
                                            old_raw_exact=was["raw_exact"],new_raw_exact=new["raw_exact"],
                                            old_input_clock=was["latest_input_available_at"],
                                            new_input_clock=new["latest_input_available_at"]))
    months={}
    for m in PERIODS:
        rows={k:v for k,v in vectors[m].items()}|changed[m]
        require(set(rows)==scopes[m]["keys"],"REGENERATED_KEY_SCOPE")
        counts=dict(Counter(v["state"] for v in rows.values()))
        buf=io.BytesIO()
        with gzip.GzipFile(filename="",fileobj=buf,mode="wb",compresslevel=4,mtime=0) as out:
            for line in lines[m]:
                k=key(json.loads(line))
                out.write(norm(rows[k])+b"\n" if k in changed[m] else line)
        body=buf.getvalue()
        p=output/(m+".ndjson.gz")
        with p.open("xb") as f:
            f.write(body)
        months[m]=old["months"][m]|dict(states=counts,expected_rows=dict(path=str(p),bytes=len(body),sha256=sha256(body).hexdigest()))
    receipt=dict(status="INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE",pid=os.getpid(),effects=False,
                 author={"path":str(OWNER_RULE),"sha256":OWNER_SHA,"lines":[243,252,267,268,269,271,272]},
                 physical_scope=PERIODS,former_rows_reproduced=exact_count,original_table_opens=0,producer_result_opens=0,
                 carrier_ready=ready_pin,prepared_709_opens=0,monthly_rows=months,
                 changed_rows=diff,changed_grid=collisions,raw_or_state_changes={
                    m:sum(x["old_state"]!=x["new_state"] or x["old_raw_exact"]!=x["new_raw_exact"] for x in diff[m])
                    for m in PERIODS})
    with (output/"READY.json").open("x") as f:
        json.dump(receipt,f,ensure_ascii=False,indent=2)
        f.write("\n")
    print(json.dumps(dict(pid=receipt["pid"],original_annual_rows=exact_count,
                          raws=receipt["raw_or_state_changes"],clocks_or_values={m:len(x) for m,x in diff.items()}),ensure_ascii=False))


if __name__=="__main__":
    run()
