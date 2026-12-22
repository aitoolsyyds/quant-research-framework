"""Open authorized shared members once, with no production calculation imports."""
from bisect import bisect_right
from collections import Counter
import csv
from datetime import date,datetime
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import resource
import sys
from types import ModuleType

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from oracle import BOUND,FIELDS,Panel,clock,output,qualified_notices,rank_cohort,raw_quality,rd_cohort
from prespec import HERE,SHARED,controls,doc,need,pin,read,wire

ORD='parquet_physical_ordinal'
OUT=HERE/'actual_201001_v1'


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def frozen_math(ref):
    code=read(ref)
    m=ModuleType('_independent_c24_math')
    m.__file__=ref['path']
    exec(compile(code,ref['path'],'exec'),vars(m))
    return m


def put(p,obj):
    with p.open('xb') as f:
        f.write(wire(obj))
        f.flush()
        os.fsync(f.fileno())
    return pin(p)


class Reader:
    def __init__(self,scope,logfd):
        self.scope={r['path']:r for r in scope['refs']}
        self.opens={}
        self.bytes=0
        self.logfd=logfd

    def take(self,ref):
        path=ref['path']
        need(path not in self.opens and self.scope[path]==ref and Path(path).is_relative_to(SHARED),
             'BODY_READ_EXACT_SINGLE_OPEN')
        self.logfd.write(wire(dict(event='BEFORE_OPEN',ref=ref)))
        self.logfd.flush()
        buf=read(ref)
        self.opens[path]=ref
        self.bytes+=len(buf)
        self.logfd.write(wire(dict(event='VERIFIED_ONCE',ref=ref)))
        self.logfd.flush()
        need(rss()<1<<30,'INDEPENDENT_RSS_CAP')
        return buf


def arrow(rd,ref):
    return pq.read_table(pa.BufferReader(rd.take(ref)),use_threads=False)


def select_sessions(raw):
    r=csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig')))
    day_key=next((k for k in ('session_date','date','session') if k in r.fieldnames),r.fieldnames[0])
    pairs=[(date.fromisoformat(x[day_key]),clock(x['close'])) for x in r]
    ds,cs=zip(*pairs,strict=True)
    need(list(ds)==sorted(set(ds)) and all(d==c.date() for d,c in pairs),'OWN_FILING_CALENDAR')
    return ds,cs


def insert(panel,p,desc,rd,sessions):
    desc=desc['files']
    f,q,k=(arrow(rd,desc[n]) for n in ('facts','quality','keys'))
    record=json.loads(gzip.decompress(rd.take(desc['binding'])))
    fs,qs,ks=(t.to_pylist() for t in (f,q,k))
    physical=record['physical_evidence']
    axis=[r[ORD] for r in fs]
    need(axis==[r[ORD] for r in qs]==[r[ORD] for r in ks]==[r['ordinal'] for r in physical]
         and axis==sorted(set(axis)) and all(f[t].type==pa.decimal256(76,18) for t in FIELDS),
         'THREE_INDEPENDENT_LANES_ALIGN')
    values={r[ORD]:(r,x,l,e) for r,x,l,e in zip(fs,qs,ks,physical,strict=True)}
    ds,cs=sessions
    once=set()
    for row in record['candidates']:
        native,ordinal,rp=row['native'],row['ordinal'],row['report']
        need((native,ordinal,rp) not in once,'CANDIDATE_UNIQUE_LOCATOR')
        once.add((native,ordinal,rp))
        fact,quality,keys,evidence=values[ordinal]
        native_dec=f"SHARADAR:{fact['native_security_id']}" if fact.get('native_security_id') else None
        need(native_dec==row['decoded_native']==evidence['decoded_native'] and native_dec in (None,native),
             'DIRECT_NATIVE_NOT_SNAPSHOT_TICKER_REWRITE')
        filing=date.fromisoformat(row['filing']) if row['filing'] else None
        at=clock(row['model_available_at'])
        fields={}
        if row['binding']==BOUND:
            i=bisect_right(ds,filing)
            need(at==cs[i] and fact['date']==filing and fact['public_date']==filing
                 and str(fact['reportperiod'])==rp and fact['dimension']=='ARY' and native_dec==native
                 and keys['source_key_context_equal'] is True and evidence['source_key_context_equal'] is True,
                 'INDEPENDENT_VISIBLE_ARY_CLOCK_AND_PHYSICAL_KEY')
            fields={c:raw_quality(fact[c],quality[c],quality['domain__'+c]) for c in FIELDS}
            need({c:res[1] for c,res in fields.items()}==row['fields_before_vintage_selection'],
                 'INDEPENDENT_FIELD_QUALITY_VS_SIDECAR')
        panel.data[native][rp].append(dict(part=p,ordinal=ordinal,filing=filing,at=at,
           bind=row['binding'],currency=row['currency'],fiscal=fact['fiscalperiod'],fields=fields,
           quality={name:quality[name] for c in FIELDS for name in (c,'domain__'+c)}))
    cross_only=0
    for row in record['diagnostic_only_or_unscoped']:
        native=row['candidate_native']
        if row['decoded_native'] not in (None,native):
            cross_only+=1
            continue
        ordinal=row['ordinal']
        fact,quality,lex,evidence=values[ordinal]
        possible=set()
        if fact['dimension']=='ARY' and type(fact['reportperiod']) is date:
            possible.add(str(fact['reportperiod']))
        if not lex['source_key_context_equal'] and lex['k1']=='ARY':
            try:
                possible.add(date.fromisoformat(lex['k3']).isoformat())
            except (TypeError,ValueError):
                pass
        filing=date.fromisoformat(row['filing']) if row['filing'] else None
        r=dict(part=p,ordinal=ordinal,filing=filing,at=clock(row['model_available_at']),fiscal=None)
        if possible:
            for rp in possible:
                panel.unknown[native][rp].append(r)
        else:
            panel.unscoped[native].append(r)
    return axis,cross_only


def serial(a):
    if isinstance(a,dict):
        return {k:serial(v) for k,v in a.items()}
    if isinstance(a,(list,tuple)):
        return [serial(v) for v in a]
    if isinstance(a,(date,datetime)):
        return a.isoformat()
    if isinstance(a,Decimal):
        return str(a)
    return a


def main(plan_path):
    prespecified=pin(plan_path)
    plan=doc(prespecified)
    need(plan['status']=='PRESPECIFIED_NO_FINANCIAL_BODY_OPENED' and plan['full_key_count']==5190
         and len(plan['sample_keys'])==48 and all(pin(Path(r['path']))==r for r in plan['code'].values()),
         'FROZEN_EXPECTATION_CODE_AND_COORDINATES')
    a,b,ready,manifest,pi,index,c=controls()
    need(c==plan['pins'],'PRESPEC_SHARED_CONTROL_BINDING')
    p=plan['refs']
    need(sum(x['bytes'] for x in p)==plan['shared_bytes'] and plan['shared_bytes']<(32<<20)
         and len(p)==len({x['path'] for x in p})==711,'BOUNDED_SINGLE_SHARED_READSET')
    math=frozen_math(plan['selected_math'])
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    OUT.mkdir()
    with (OUT/'read_ledger.jsonl').open('xb') as io_log:
        rd=Reader(plan,io_log)
        members=manifest['members']
        with np.load(io.BytesIO(rd.take(members['nodes.npz'])),allow_pickle=False) as z:
            axis={'native':z['native'],'state':z['state']}
        ref=json.loads(gzip.decompress(rd.take(members['reference_evidence.json.gz'])))
        sessions=select_sessions(rd.take(members['session_calendar.csv.gz']))
        notices=qualified_notices(ref['notices'],*sessions)
        del ref
        panel=Panel(index,axis,notices,math)
        observed=set()
        crossed=0
        for i,(k,m) in enumerate(sorted(pi['parts'].items())):
            nums,ignored=insert(panel,k,m,rd,sessions)
            need(not observed.intersection(nums) and len(nums)==m['number']
                 and nums[0]>=m['ordinal_range'][0] and nums[-1]<=m['ordinal_range'][1],
                 'DISJOINT_PHYSICAL_ORDINALS')
            observed.update(nums)
            crossed+=ignored
            if (i+1)%40==0:
                print(json.dumps(dict(parts=i+1,retained_rows=len(observed),read_bytes=rd.bytes)),flush=True)
        need(len(observed)==180986 and rd.opens==rd.scope and rd.bytes==plan['shared_bytes'],'FULL_ONCE_SHARED_READ')
    ranks={edge['rank']:rank_cohort(panel,edge['rank'],edge['lag']) for edge in a['ranks']}
    rds={key:rd_cohort(panel,key) for key in a['candidate_rd_cohorts']}
    census={}
    for key,(vals,recs) in ranks.items():
        states=Counter(z['state'] for z in recs.values())
        need(sum(states.values())==len(panel.members[key]),'RANK_REFERENCE_CENSUS')
        census[key+' rank']=dict(values=len(vals),asof=panel.cuts[key].isoformat(),
                                full_native_axis=21052,financial_states=states,
                                own_qualification=index['nodes'][key]['census'])
    for key,(vals,recs,error) in rds.items():
        states=Counter(z['state'] for z in recs.values())
        need(sum(states.values())==len(panel.members[key]),'RD_REFERENCE_CENSUS')
        census[key+' rd']=dict(values=len(vals),asof=panel.cuts[key].isoformat(),full_native_axis=21052,
                                financial_states=states,strict_error=error,
                                own_qualification=index['nodes'][key]['census'])
    results=[]
    conditional=[]
    for period,source,sid,when in plan['sample_keys']:
        results.append(output(panel,a,sid,source,ranks,rds,strict=True))
        conditional.append(output(panel,a,sid,source,ranks,rds,strict=False))
    need(len(results)==len(conditional)==48 and rss()<1<<30,'INDEPENDENT_SAMPLE_COUNTS_AND_BUDGET')
    p1=put(OUT/'strict_expected_rows.json',serial(results))
    p2=put(OUT/'diagnostic_conditional_not_adopted.json',serial(conditional))
    p3=put(OUT/'reference_census.json',serial(census))
    summary=lambda xs:{s:dict(Counter(r['value_status'] for r in xs if r['source_id']==s)) for s in a['source_ids']}
    done=put(OUT/'EXPECTED_READY.json',dict(status='INDEPENDENT_HISTORY2_FIRST_MONTH_EXPECTATIONS_READY',pid=os.getpid(),
          scope=prespecified,output_target_keys=5190,sample_keys=48,
          strict_rows=p1,conditional_diagnostic_not_adopted=p2,full_reference_census=p3,
          strict_states=summary(results),conditional_states=summary(conditional),
          source_context_pins=c,independent_arithmetic=plan['selected_math'],retained_physical_rows=len(observed),
          reference_nodes=18,shared_body_files=len(rd.opens),shared_body_bytes=rd.bytes,
          source_original_reads=0,cross_native_diagnostics_not_bound=crossed,
          peak_rss_bytes=rss(),actual_available_at=None,actual_published_at=None, effects=False,
          read_ledger=pin(OUT/'read_ledger.jsonl')))
    print(json.dumps(done),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]))
