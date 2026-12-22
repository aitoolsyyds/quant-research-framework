"""Build artificial carriers and frozen literal expectations before computation."""
from datetime import date,datetime,time,timedelta,timezone
from fractions import Fraction as F
from hashlib import sha256
import json
from math import fsum,sqrt
from pathlib import Path
from random import Random

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from support import CAPS,HERE,SOURCES,STAGE,STATE_CODES,VERSION,clock,document,load,pin,save

MASKS={"open":897,"high":898,"low":900,"close":776,"volume":784}
NATIVES=(1004,1068)


def pearson(a,b):
    mx=fsum(a)/len(a);my=fsum(b)/len(b)
    dx=[x-mx for x in a];dy=[x-my for x in b]
    return fsum(x*y for x,y in zip(dx,dy))/sqrt(fsum(x*x for x in dx)*fsum(y*y for y in dy))


def rank(items):
    final=items[-1]
    # Average of the one-based positional ranks occupied by the last value.
    ranks=[i for i,v in enumerate(sorted(items),1) if v==final]
    return F(sum(ranks),len(ranks)*len(items))


def literals(r,t):
    def block(field,n,end=t):
        return [F.from_float(r[k][field]) for k in range(end-n+1,end+1)]
    o,h,l,c=(F.from_float(r[t][s]) for s in ("open","high","low","close"))
    h20=block("high",20)
    imbalances=[]
    for k in (t-9,t):
        q=r[k];a=F.from_float(q["close"])-F.from_float(q["low"])
        imbalances.append(1-(F.from_float(q["high"])-F.from_float(q["close"]))/a)
    volume_ranks=[rank(block("volume",5,j)) for j in range(t-6,t+1)]
    high_ranks=[rank(block("high",5,j)) for j in range(t-6,t+1)]
    cp=block("close",33)
    ret=[b/a-1 for a,b in zip(cp,cp[1:])]
    return {
        "006":-pearson(block("open",10),block("volume",10)),
        "023":h20[-3]-h20[-1] if h20[-1]>sum(h20)/20 else F(0),
        "026":-max(pearson(volume_ranks[i:i+5],high_ranks[i:i+5]) for i in range(3)),
        "035":rank(block("volume",32))*(1-rank([c+h-l for c,h,l in zip(block("close",16),block("high",16),block("low",16))]))*(1-rank(ret)),
        "053":imbalances[0]-imbalances[1],
        "054":-(l-c)*o**5/((l-h)*c**5),
    }


def build(name, *, append_future=False):
    d=HERE/"synthetic"/name
    d.mkdir(parents=True)
    source_plan=document(pin(HERE/"FIRST_BUCKET_PLAN.json"))
    start=date(2009,11,16)
    days=[start+timedelta(days=i) for i in range(110) if (start+timedelta(days=i)).weekday()<5]
    closes=[datetime.combine(day,time(21),tzinfo=timezone.utc) for day in days]
    sessions=[dict(date=day.isoformat(),close_at=closes[i].isoformat(),ready_at=closes[i+1].isoformat())
              for i,day in enumerate(days[:-1])]
    t=43
    pick=[t,t+1,t+2,t+3,t+4]
    apps=[]
    for j in pick:
        s=sessions[j]
        apps.append(dict(observation_session=s["date"],decision_session=days[j+1].isoformat(),
                         qualification_asof_at=s["ready_at"],quote_ready_at=s["ready_at"],
                         score_at=(clock(s["ready_at"])+timedelta(seconds=1)).isoformat(),
                         actual_available_at=None,actual_published_at=None))
    cal=save(d/"calendar.json",{"calendar":sessions})
    qual=save(d/"qualification.json",dict(appointments=apps,state_codes=STATE_CODES,
             actual_available_at=None,actual_published_at=None))
    np.savez_compressed(d/"mask.npz",native=np.asarray(NATIVES,dtype="int64"),
                       date=np.asarray([a["decision_session"] for a in apps]),
                       state=np.asarray([[1,1],[2,1],[1,0],[0,1],[1,0]],dtype="uint8"))
    mask=pin(d/"mask.npz")
    census=save(d/"census.json",dict(rows=[dict(native=n) for n in NATIVES]))
    frame=load(source_plan["code"]["frame"],"_other39_fixture_c89")
    parts=[]
    window_map={}
    numerical={}
    for i,n in enumerate(NATIVES):
        rng=Random(297+n)
        rows=[]
        for j,day in enumerate(days[:(t+7 if append_future else t+5)]):
            k=rng.randrange(1,200)
            o=float(16+j/8+k/10)
            c=float(o+1+rng.randrange(9)/10)
            l=float(o-1)
            h=float(c+1+rng.randrange(9)/10)
            v=float(rng.randrange(7,100)*3+9)
            bits=1 if i==1 and j==t+1 else 0
            assume=closes[j+2] if i==1 and j==t+3 else closes[j+1]
            if i==0 and j==t+2:
                o=h=l=c=21.0
            row=dict(native_security_id=n,origin="ARTIFICIAL",date=day,source_namespace_id=1,
                     source_row_id=i*1000+j,open=o,high=h,low=l,close=c,volume=v,
                     field_issue_mask=bits,assumed_available_at=assume,published_at=None,available_at=None)
            for f, m in MASKS.items():
                row[f+"_purpose_quality_ready"]=not bool(bits&m)
                row[f+"_domain_ready"]=True
            rows.append(row)
        numerical[n]=rows
        # Keep the final input container valid, including one native's missing
        # endpoint and the optional appended future sessions.
        packed=[z for k,z in enumerate(rows) if not(i==1 and k==t)]
        typed = pa.Table.from_pylist(packed)
        cols = [pa.field(f.name,pa.timestamp("us","UTC")) if f.name in {"available_at","published_at"} else f
                for f in typed.schema]
        tab=pa.Table.from_pylist(packed,schema=pa.schema(cols))
        path=d/f"native{n}.parquet";pq.write_table(tab,path)
        ref=pin(path);parts.append(ref)
        window_map[str(n)]=dict(windows=[dict(path=str(path),part_sha256=ref["sha256"],cache_row_group=0,
             rows=len(tab),day_start=str(tab["date"][0].as_py()),day_end=str(tab["date"][-1].as_py()),
             hash=frame.frame_digest(tab))])
    idx=save(d/"native_index.json",dict(observations=window_map,natives_without_observations=[],
                                       blocking_input_issues=False,native_coverage_unresolved=[],duplicate_native_date_rows=0))
    scope=dict(bucket=44,year="2010",year_range=[2010,2025],observations=len(apps),candidates=len(NATIVES),
               first_session=apps[0]["observation_session"],last_session=apps[-1]["observation_session"],
               calendar_start=sessions[0]["date"],basis="next_XNAS_close_plus_one_second",output_domain="ARTIFICIAL")
    expected=[]
    for suffix,v in literals(numerical[NATIVES[0]],t).items():
        row=dict(key=[days[t].isoformat(),NATIVES[0],"FORMULAIC101:"+suffix,"raw"],state="FINITE")
        if isinstance(v,F):row["exact"]=str(v)
        else:row["raw"]=v
        expected.append(row)
    for native,j,suffix,state,reason in (
            (NATIVES[1],t,"006","SOURCE_NULL","SOURCE_NULL"),
            (NATIVES[1],t+1,"006","HELD","G2_PURPOSE_QUALITY"),
            (NATIVES[0],t+2,"053","SOURCE_NULL",None),
            (NATIVES[0],t+2,"054","SOURCE_NULL",None),
            (NATIVES[1],t+3,"054","HELD","INPUT_AFTER_OWN_ASOF")):
        row=dict(key=[days[j].isoformat(),native,"FORMULAIC101:"+suffix,"raw"],state=state)
        if reason:row["reason"]=reason
        expected.append(row)
    expected.append(dict(key=[days[t+1].isoformat(),NATIVES[1],"FORMULAIC101:053","raw"],state="FINITE",
                         exact=str(literals(numerical[NATIVES[1]],t+1)["053"])))
    gold=save(d/"literal_expected.json",dict(status="OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY",
                    origin="ARTIFICIAL",scope=scope,method="Independent literal reference",values=expected,
                    tolerance={"abs":1e-12,"rel":1e-12},effects=False))
    window=dict(code=source_plan["code"],sources=source_plan["sources"],version=VERSION,caps=CAPS,scope=scope,
                qual_index=qual,qual_npz=mask,calendar=cal,native_index=idx,census=census,parts=parts,
                exact_candidate_frame_count=len(parts),mask_encoded_cap=mask["bytes"],
                prepared_encoded_cap=sum(r["bytes"] for r in parts),
                logical_encoded_bytes=sum(r["bytes"] for r in [*parts,mask,cal]))
    out=HERE/"outputs"/name
    request=save(d/"request.json",dict(schema_version=1,stage=STAGE,efficacy_authorized=False,mode="synthetic",
               origin="ARTIFICIAL",execution_enabled=False,output=str(out),carrier=window,independent_ready=gold))
    return dict(request=request,expected=gold,output=str(out))


if __name__=="__main__":
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("name");p.add_argument("--append-future",action="store_true")
    a=p.parse_args()
    if not a.name.isidentifier():p.error("use an identifier")
    print(json.dumps(build(a.name,append_future=a.append_future),ensure_ascii=False))
