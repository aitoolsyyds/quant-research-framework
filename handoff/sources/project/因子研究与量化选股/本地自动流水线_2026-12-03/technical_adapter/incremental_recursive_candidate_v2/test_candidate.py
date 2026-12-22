"""Public test and paired measurement for the exact endpoint adapter."""
import argparse
from contextlib import nullcontext
from datetime import date,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from time import perf_counter,process_time
from types import ModuleType

from candidate import Reuse,Scope,endpoint_scope,using_reuse

HERE=Path(__file__).resolve().parent
OLD=HERE.parent/'price_production_real'
sys.path.insert(0,str(OLD))
from annual import BASE,NUM,module,need,pin
from seed_candidate import fixture as original_fixture,NATIVE,SOURCE,SOURCE_SHA


def key(r):
    return r['period_id'],r['source_id'],r['component_id']


def make_fixture(origin,case):
    raw,cal,_,prov=original_fixture(origin,constant=True)
    if case!='flat':
        for j,r in enumerate(raw):
            v=83+(j*j%77)/8+j/64
            for f in ('open','close','closeadj','closeunadj'):
                r[f]=v
            r['high'],r['low']=v+1,v-1
    days=[cal[i]['date'] for i in (87,96,102,110)]
    if case=='gap':
        raw=[r for r in raw if r['date']!=date.fromisoformat(cal[100]['date'])]
    if case=='late':
        for r in raw:
            if str(r['date'])==cal[100]['date']:
                r['assumed_available_at']+=timedelta(days=40)
    if case=='first_late':
        raw=[r for r in raw if r['date']>=date.fromisoformat(cal[89]['date'])]
    if case=='future_edit':
        for r in raw:
            if str(r['date'])>days[-2]:
                for f in ('open','close','closeadj','closeunadj','high','low'):
                    r[f]*=1000
    return raw,cal,days,prov


def reader():
    base=module(pin(BASE),'_incremental_frozen_batch')
    rt=base.runtime(artificial=True)
    need(pin(SOURCE)['sha256']==SOURCE_SHA,'EXACT_C131_SOURCE')
    c131=module(pin(SOURCE),'_incremental_frozen_c131')
    return rt,c131


def execute(rt,c131,data,*,new,subset=None, unknown=False):
    core,_,api,bridge,_,full=rt
    raw,cal,all_days,prov=data
    days=subset or all_days
    rows=[]
    init=c131.Boundary(api.origin,NATIVE,1,cal[0]['date'],days[-1],c131.ART_BOUND,
                       'ARTIFICIAL:INCREMENTAL_REUSE',None,None,None)
    scope=endpoint_scope(api,init,prov,c131.PROFILE)
    mgr=using_reuse(api,scope) if new else nullcontext()
    wall,cpu=perf_counter(),process_time()
    with mgr as reuse:
        # Last-to-first ensures the longest admitted trajectory is computed
        # once. C131 still builds and clears each endpoint's own context.
        for day in sorted(days,reverse=new):
            slots=[s for s in cal if s['date']<=day]
            records=[r for r in raw if str(r['date'])<=day]
            obs,opening=bridge.cache_rows(records,NATIVE,(slots[0]['date'],day),api,origin=api.origin)
            bound=c131.Boundary(api.origin,NATIVE,1,slots[0]['date'],day,
                                c131.UNKNOWN if unknown else c131.ART_BOUND,'ARTIFICIAL:INCREMENTAL_REUSE',
                                None,None,None)
            if reuse:
                reuse.require_scope(endpoint_scope(api,bound,prov,c131.PROFILE))
            ready=slots[-1]['ready_at']
            score=(c131.instant(ready)+timedelta(seconds=1)).isoformat()
            app=dict(observation_session=day,score_at=score,quote_ready_at=ready,qualification_asof_at=ready)
            rows.extend(c131.run(api,bound,slots,obs,opening,prov,[app],
                                 [s for s in full if s in api.engine.seeds],stc_profile=c131.STC_PROFILE))
    elapsed=dict(wall_seconds=perf_counter()-wall,cpu_seconds=process_time()-cpu,
                 peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                 counters=dict(reuse.counts) if reuse else {})
    return sorted(rows,key=key),elapsed


def exact(core,baseline,candidate,label):
    need(len(baseline)==len(candidate) and len({key(r) for r in baseline})==len(baseline),'COMPLETE_EXACT_KEYS')
    diff=[dict(key=key(x),fields=sorted(k for k in x.keys()|y.keys() if core.wire(x.get(k))!=core.wire(y.get(k))))
          for x,y in zip(baseline,candidate,strict=True) if core.wire(x)!=core.wire(y)]
    if diff:
        print(json.dumps(dict(case=label,differences=diff),ensure_ascii=False),flush=True)
        raise ValueError('NON_EQUIVALENT_WIRE '+label)
    return sha256(core.wire(baseline)).hexdigest()


def validate(out):
    rt,c131=reader()
    candidate_rt,_=reader()
    core,_,api,_,_,_=rt
    records=[]
    base_runs={}
    current={}
    for case in ('nonflat','flat','gap','late','first_late','future_edit','unknown'):
        fixture_mode='nonflat' if case=='unknown' else case
        data=make_fixture(api.origin,fixture_mode)
        baseline,old=execute(rt,c131,data,new=False,unknown=case=='unknown')
        candidate,new=execute(candidate_rt,c131,data,new=True,unknown=case=='unknown')
        hashes=exact(core,baseline,candidate,case)
        need(len(candidate)==428 and len({r['source_id'] for r in candidate})==77,'EXACT_77_107_EACH_ENDPOINT')
        base_runs[case]=baseline
        current[case]=candidate
        records.append(dict(case=case,rows=len(candidate),canonical_sha256=hashes,baseline=old,candidate=new))
    regular=current['nonflat']
    early=make_fixture(api.origin,'nonflat')[2][:-1]
    exact(core,[r for r in regular if r['period_id'] in early],
          [r for r in current['future_edit'] if r['period_id'] in early],'future_revised_after_early')
    for label in ('gap','late'):
        rows=[r for r in current[label] if r['period_id']==current[label][-1]['period_id']
              and r['source_id'] in ('TALIB::EMA','TALIB::RSI','TALIB::STC')]
        need(len(rows)==3 and all(r['raw'] is None and r['observation_anchor']==regular[0]['observation_anchor'] for r in rows),
             'NO_RESEED_AFTER_GAP_OR_LATE')
    need(all(r['status']=='HELD' and r['seed_identity'] is None for r in current['unknown']),'UNKNOWN_BOUNDARY_HELD')
    missing=[r for r in current['first_late'] if r['period_id']==early[0]]
    need(len(missing)==107 and all(r['raw'] is None and r['observation_anchor'] is None for r in missing),'FIRST_LATER_OBSERVATION_IS_NOT_VISIBLE')
    data=make_fixture(api.origin,'nonflat')
    old_format=sum((execute(candidate_rt,c131,data,new=True,subset=days)[0] for days in (data[2][:2],data[2][2:])),[])
    exact(core,regular,sorted(old_format,key=key),'fresh_runtime_cache_after_batch_boundary')
    exact(core,[r for r in regular if r['period_id'] in early],
          execute(candidate_rt,c131,data,new=True,subset=early)[0],'prefix_without_future_appended')
    pool=Reuse(None,None,Scope(1,1,'ARTIFICIAL_NATIVE_SHAPE','snapshot','calendar','close',c131.PROFILE))
    need(pool.get(('test',),[0.0,1.0],lambda:1)==1 and pool.get(('test',),[-0.0],lambda:2)==2,
         'SIGNED_ZERO_CHANGED_PREFIX_REBUILDS')
    need(pool.get(('test',),[-0.0],lambda:5)==2,'UNCHANGED_PREFIX_USES_SAVED_STATE')
    require_hits=records[0]['candidate']['counters']
    need(all(require_hits[n+'_hits']>0 for n in ('ht','rsi','stc')),'ACTUAL_SHARED_TRAJECTORIES')
    record=dict(pid=os.getpid(),synthetic_only=True,precise_checks=records,zero_mismatch=True,
                all_sources=77,shared_numeric_sources=6,ordinary_unchanged_sources=71,
                restoration='new in-memory cache per independent chunk; no state file',
                total_fixture_rows=sum(r['rows'] for r in records),real_inputs=0,effects=False)
    with out.open('x') as f:
        json.dump(record,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps(dict(pid=os.getpid(),cases=len(records),rows=record['total_fixture_rows'],hits=require_hits)),flush=True)


def bench(out,variant):
    rt,c131=reader()
    data=make_fixture(rt[2].origin,'nonflat')
    rows,stats=execute(rt,c131,data,new=variant=='candidate')
    result=dict(pid=os.getpid(),variant=variant,keys=len(rows),canon=sha256(rt[0].wire(rows)).hexdigest(),**stats)
    with out.open('x') as f:
        json.dump(result,f);f.write('\n')
    print(json.dumps(result),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('out',type=Path)
    p.add_argument('--bench',choices=('baseline','candidate'))
    a=p.parse_args()
    if a.bench:
        bench(a.out,a.bench)
    else:
        validate(a.out)
