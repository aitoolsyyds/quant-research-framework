"""Model-clock gross profit / assets, no retrospective use of revisions."""
from bisect import bisect_right
from collections import defaultdict, Counter
from datetime import datetime
from functools import lru_cache
from fractions import Fraction
from pathlib import Path
import importlib.util
import sys
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import 计划 as p
from month_scope import BASE,TASKS,calendar,publish
from gp_sources import STORE
from roc_trial import commit
from daily_scope import check,pinned

BASE6=p.BOARD/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
V=BASE6/"D_JKP流量比率算子_v10"
F=BASE6/"D_财报155上下文缺失与合并修复_v31/fiscal_context.py"
OUT=p.LIBRARY/"指标/JKP153%3Agp_at/研究试算/月末v1"
SID="JKP153:gp_at"
sys.path.insert(0,str(V))
import flow_context as flow
import operators as op
spec=importlib.util.spec_from_file_location("fiscal_v31",F)
rules=importlib.util.module_from_spec(spec)
spec.loader.exec_module(rules)
FIELDS=("assets","gp","revenue","cor")


def month(day):
    return int(day[:4])*12+int(day[5:7])-1


@lru_cache(maxsize=200000)
def ratio(dim,rows):
    records={}
    labels={}
    for row in rows:
        m=month(row.reportperiod)
        cells={}
        for name in FIELDS:
            v=getattr(row,name)
            cells[name]=dict(state="VALID" if v else "SOURCE_MISSING",
                             value=Fraction(v) if v else None,refs=())
        records[m]=cells
        labels[m]=row.fiscalperiod
    end=max(records)
    if dim=="ARQ":
        records,_=flow.strict_four_quarters(records,labels)
    context=flow.PurposeContext(records,end,dim)
    try:
        value=op.calculate("gp_at",context,len(records))
    except flow.InputIssue as exc:
        return None,rules.classify(exc.code),exc.code
    return value,"FINITE","VALUE"


def select_branch(dim,history,t,cutoff,anchors):
    visible={}
    labels={}
    for row in history:
        if row.modeled_utc>cutoff:
            continue
        m=month(row.reportperiod)
        if not (t-32<=m<=t-4):
            continue
        if m in visible and (visible[m].reportperiod!=row.reportperiod or labels[m]!=row.fiscalperiod):
            return dict(value=None,state="HELD",dimension=dim,reportperiod=None,reason="REPORT_AXIS_CONFLICT",rows=[],anchor=None)
        visible[m]=row
        labels[m]=row.fiscalperiod
    if not visible or max(visible)<t-18:
        return dict(value=None,state="SOURCE_NULL",dimension=dim,reportperiod=None,reason="NO_ACTIVE_DECLARED_REPORT",rows=[],anchor=None)
    latest=max(visible)
    rows=tuple(visible[k] for k in sorted(visible)[-4 if dim=="ARQ" else -1:])
    anchor=anchors[latest+4]
    if anchor>cutoff:
        val,state,reason=None,"HELD","MODEL_ANCHOR_AFTER_CUTOFF"
    elif any(r.same_day_tie for r in rows):
        val,state,reason=None,"HELD","SAME_DAY_TIE"
    else:
        val,state,reason=ratio(dim,rows)
    return dict(value=val,state=state,dimension=dim,reportperiod=rows[-1].reportperiod,
                reason=reason,rows=[r.ordinal for r in rows],anchor=anchor)


def compute(limit):
    p.verify_plan_files()
    index=p.load(STORE/"版本索引.json")
    check(index["inputs"]==p.digest(STORE/"输入.json"),"source binding")
    for path,h in p.load(STORE/"输入.json")["files"].items():
        check(p.digest(Path(path))==h,path)
    facts=pd.read_parquet(pinned(index["pins"]["财报版本"]))
    notices=pd.read_parquet(pinned(index["pins"]["可靠性通知"]))
    check(not index["unclocked"] and not index["same_day_rows"],"clock or tie")
    history=defaultdict(list)
    for row in facts.itertuples(index=False):
        history[row.security_id,row.dimension].append(row)
    sessions=calendar()
    days=list(sessions)
    anchors={month(d):sessions[n].isoformat() for d,n in zip(days,days[1:]) if d[:7]!=n[:7]}
    notice={}
    for sid,d in notices.groupby("security_id").filing_date.min().items():
        i=bisect_right(days,d)
        if i<len(days):
            notice[sid]=sessions[days[i]].isoformat()
    tasks=[r for r in p.read_csv(TASKS) if r["mvp_source_id"]==SID]
    scope=p.load(BASE/"月末范围.json")
    pins=[Path(__file__),F,V/"operators.py",V/"flow_context.py",STORE/"版本索引.json",BASE/"月末范围.json",
          BASE6/"D_JKP共享余额算子_v5/context_v5_1.py",BASE6/"D_JKP共享余额算子_v5/operators_v5_1.py"]
    commit(OUT/"输入.json",dict(pins={str(f):p.digest(f) for f in pins},strict_known_at_proven=False,
          notice_policy="flag any visible non-reliance history for review, not automatic rejection",
          cutoff="month-end close plus one second",branch_anchor="next session close after fourth month-end"))
    binding=p.digest(OUT/"输入.json")
    totals=Counter()
    receipts=[]
    for task in tasks:
        period=task["month"]
        t=month(period)
        keys=pq.read_table(pinned(scope[task["batch_id"]]))
        rows=[]
        for key in keys.to_pylist():
            sid=key["security_id"]
            cutoff=key["cutoff_utc"]
            branches={d:select_branch(d,history.get((sid,d),()),t,cutoff,anchors) for d in ("ARY","ARQ")}
            a,q=branches["ARY"],branches["ARQ"]
            chosen,why,needed=rules.resolve_merge(branches,flow.merge)
            value=chosen["value"]
            reason=chosen["reason"]
            if (sid,"ARQ") not in history and (sid,"ARY") not in history:
                reason="NO_DIRECT_NATIVE_SOURCE"
            rows.append(dict(**key,modeled_ratio=float(value) if value is not None else None,
                  exact=str(value) if value is not None else None,reason=reason,
                  numerical_state=chosen["state"],route=chosen["dimension"],reportperiod=chosen["reportperiod"],
                  annual_ordinals=a["rows"],quarter_ordinals=q["rows"],annual_reason=a["reason"],quarter_reason=q["reason"],
                  annual_anchor=a["anchor"],quarter_anchor=q["anchor"],merge=why,required=needed,
                  notice_review=notice.get(sid,"9999")<=cutoff,release_state="HELD_CLOCK"))
        result=pa.Table.from_pylist(rows)
        record=publish(OUT/(period+".parquet"),result)
        record.update(month=period,binding=binding,counts=dict(Counter(r["reason"] for r in rows)))
        commit(OUT/(period+".json"),record)
        totals.update(record["counts"])
        receipts.append(record)
        if len(receipts)==limit or period.endswith("-12"):
            print(period,totals.most_common(5),flush=True)
        if len(receipts)==limit:
            return
    check(len(receipts)==132 and sum(totals.values())==346942,"coverage")
    commit(OUT/"汇总.json",dict(counts=dict(totals),months=receipts,strict_known_at_proven=False))


if __name__=="__main__":
    p.require_external_output(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    with p.external_output_lock(OUT/"run.lock"):
        compute(int(sys.argv[1]) if len(sys.argv)>1 else None)

