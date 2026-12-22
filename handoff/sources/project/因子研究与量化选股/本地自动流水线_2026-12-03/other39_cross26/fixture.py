"""Independent literals and dated synthetic carriers with cross-bucket rank members."""
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
from pathlib import Path
from random import Random
import argparse
import json
import subprocess
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from common import CAPS,FIELDS,HERE,STAGE,VERSION,frozen_code,load,pin,save,specs

N=(1004,1068,1010,1011,1012)
BASE=0
BITS=dict(open=897, high=898, low=900, close=776, volume=784)


def avg_rank(vals,who):
    v=vals.get(who)
    if v is None:return None
    ordered=sorted(x for x in vals.values() if x is not None)
    indexes=[i for i,x in enumerate(ordered,1) if x==v]
    return Fraction(sum(indexes),len(indexes)*len(ordered))


def build(name, future):
    home=HERE/"fixtures"/name
    home.mkdir(parents=True)
    base=date(2009,1,12)
    dates=[base+timedelta(days=i) for i in range(430) if (base+timedelta(days=i)).weekday()<5]
    clocks=[datetime(q.year,q.month,q.day,21,tzinfo=timezone.utc) for q in dates]
    a=260; last=a+5
    days=[d.isoformat() for d in dates]
    length=last+3 if not future else last+9
    cal=[dict(period_id=days[i],close_at=clocks[i].isoformat(),input_ready_at=clocks[i+1].isoformat())for i in range(length)]
    code=frozen_code()
    core=load(code["frame"],"_cross_fixture_c89")
    tables={}
    for i,n in enumerate(N):
        rng=Random(3154+n)
        rows=[]
        for k in range(length):
            o=float(20+i+rng.randrange(9)+k%31/8)
            c=o+1+rng.randrange(7)/8
            h=c+2+rng.randrange(17)/8
            low=o-2-rng.randrange(11)/8
            v=float(1+rng.randrange(200))
            if k==a:
                o,c=((10.,20.) if n in (N[0],N[2]) else (13.,20.))
                low,h=8.,22.
            row=dict(native_security_id=n,origin="ARTIFICIAL",date=dates[k],source_namespace_id=1,
                     source_row_id=i*10000+k,open=o,close=c,high=h,low=low,volume=v,field_issue_mask=0,
                     assumed_available_at=clocks[k+1],published_at=None,available_at=None)
            if k==a and n==N[4]:
                row["open"]=None
            for f in FIELDS:
                row[f+"_purpose_quality_ready"]=True
                row[f+"_domain_ready"]=True if row[f] is not None else None
            rows.append(row)
        tables[n]=rows
    shards=[]
    for b in sorted({x%64 for x in N}):
        ids=[n for n in N if n%64==b]
        parts=[];obs={}
        for n in ids:
            rows=tables[n]
            schema=pa.Table.from_pylist(rows).schema
            schema=pa.schema([pa.field(f.name,pa.timestamp("us","UTC")) if f.name in {"published_at","available_at"} else f for f in schema])
            t=pa.Table.from_pylist(rows,schema=schema)
            p=home/f"native{n}.parquet";pq.write_table(t,p)
            handle=pin(p);parts.append(handle)
            obs[str(n)]=dict(windows=[dict(path=handle["path"],part_sha256=handle["sha256"],rows=len(rows),cache_row_group=0,
                      day_start=days[0],day_end=days[length-1],hash=core.frame_digest(t))])
        idx=save(home/f"index{b}.json",dict(observations=obs,natives_without_observations=[],
                 blocking_input_issues=False,native_coverage_unresolved=[],duplicate_native_date_rows=0))
        shards.append(dict(bucket=b,native_index=idx,parts=parts))
    # The bucket-44 next-session outputs differ from the own-node historical pools.
    start=a-9
    reference=np.ones((last-start+1,len(N)),dtype="uint8")
    reference[::2,1]=0
    reference[::3,3]=0
    reference[a-start]=[1,0,1,1,1]
    reference[a+1-start,4]=2
    reference[a+2-start,4]=0
    output=np.array([[1,1,1,0,2],[1,0,1,0,0],[1,2,1,1,0],[0,1,1,0,0],[1,0,1,1,0],[1,0,1,1,0]],dtype="uint8")
    np.savez_compressed(home/"ref.npz",native=np.asarray(N),state=reference,dates=np.asarray(days[start:last+1]))
    np.savez_compressed(home/"out.npz",native=np.asarray(N),state=output,observations=np.asarray(days[a:last+1]),
                        date=np.asarray(days[a+1:last+2]))
    proofs=[]
    for k in range(start,last+1):
        proofs.append(dict(period=days[k],known_at=clocks[k+1 if k==a+4 else k].isoformat(),
                           asof_at=clocks[k].isoformat(),complete=True,locator=f"ARTIFICIAL:{days[k]}"))
    proof=save(home/"proofs.json",dict(origin="ARTIFICIAL",nodes=proofs,actual_published_at=None,actual_available_at=None))
    calendar=save(home/"cal.json",dict(calendar=cal))
    s,binding=specs()
    scope=dict(year=days[a][:4],bucket=44,candidates=len(N),output_sessions=last-a+1,
               first=days[a],last=days[last],origin="ARTIFICIAL")
    r=dict(schema_version=1,stage=STAGE,efficacy_authorized=False,version=VERSION,mode="synthetic",real_enabled=False,
          scope=scope,code=code,sources=s,source_receipts=binding,endpoint_block=1 if future else 6,
          input=dict(calendar=calendar,reference_mask=pin(home/"ref.npz"),output_mask=pin(home/"out.npz"),
                     node_proofs=proof,quote_buckets=shards))
    def expected(k,n,sid,state="FINITE",v=None):
        return dict(key=[days[k],n,"FORMULAIC101:"+sid,"raw"],state=state,exact=None if v is None else str(v))
    def members(k):return [n for i,n in enumerate(N) if reference[k-start,i]==1]
    def ratio(k,n):
        x=tables[n][k];return None if x["open"] is None else Fraction(x["open"])/Fraction(x["close"])
    gold=[expected(a,N[0],"033",v=avg_rank({n:ratio(a,n) for n in members(a)},N[0])),
          expected(a,N[1],"033","SOURCE_NULL"),
          expected(a+1,N[0],"033","HELD"),expected(a+2,N[0],"033",v=avg_rank({n:ratio(a+2,n) for n in members(a+2)},N[0])),
          expected(a+4,N[0],"033","HELD")]
    ranks=[avg_rank({n:Fraction(tables[n][k]["low"]) for n in members(k)},N[0]) for k in range(a-8,a+1)]
    gold.append(expected(a,N[0],"004",v=-avg_rank(dict(enumerate(ranks)),len(ranks)-1)))
    q=Fraction(-1)
    for f in ("high","close","low"):
        q*=avg_rank({n:Fraction(tables[n][a]["open"])-Fraction(tables[n][a-1][f]) for n in members(a) if tables[n][a]["open"] is not None},N[0])
    gold.append(expected(a,N[0],"020",v=q))
    # A literal 250-return branch uses the leading pre-output quote history.
    def close250(n):
        q=tables[n]
        return 1+sum(Fraction(q[k]["close"])/Fraction(q[k-1]["close"])-1 for k in range(a-249,a+1))
    close=tables[N[0]]
    motion=(close[a]["close"]>close[a-7]["close"])-(close[a]["close"]<close[a-7]["close"])
    gold.append(expected(a,N[0],"019",v=-motion*(1+avg_rank({n:close250(n) for n in members(a)},N[0]))))
    gold.append(expected(a+2,N[0],"003","HELD"))
    goldref=save(home/"gold.json",dict(scope=scope,arithmetic="Independent exact literals",values=gold,effects=False))
    req=save(home/"request.json",r)
    return dict(request=req,gold=goldref,shared=str(home/"shared"),output=str(home/"output"))


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("name");p.add_argument("--future",action="store_true")
    args=p.parse_args()
    if not args.name.isidentifier():p.error("identifier")
    print(json.dumps(build(args.name,args.future),ensure_ascii=False))
