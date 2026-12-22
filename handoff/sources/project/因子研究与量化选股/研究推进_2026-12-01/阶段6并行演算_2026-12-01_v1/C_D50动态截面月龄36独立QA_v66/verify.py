"""Independent artificial calls to D50. No producer fixtures or real data."""
from bisect import bisect_left
from calendar import monthrange
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import gzip
import importlib.util
from importlib.machinery import SourceFileLoader
import json
import math
import os
import resource
import sys
import time
import traceback

O = Path(__file__).resolve().parent
N = O.parent
PROJECT = N.parents[1]
D = N / 'D_动态截面月龄36跨日期人工适配_v50'
PIN = '4fc6b6a7b1dcac42f1865dc5cb84c25e3d3a7be8c060faa12992375e5c87c15b'
AGE,FAM,MOMVOL,MOMREV = ('OSAP:2026.10:'+s for s in ('FirmAge','FirmAgeMom','MomVol','MomRev'))
R033,R013 = ('FORMULAIC101:'+s for s in ('033','013'))
IDS = [f'ARTIFICIAL:{841+i*3}' for i in range(12)]
OUT = IDS[:2]
DAYS, MONTHS = (222,241), (42,43)
RULE_UNITS = dict.fromkeys(('close','high','low','open'),'USD_PER_SNAPSHOT_SPLIT_SHARE')
RULE_UNITS.update(volume='SNAPSHOT_SPLIT_SHARES',price_index='VENDOR_ADJUSTED_PRICE_INDEX',
                  monthly_volume='SNAPSHOT_SPLIT_SHARES_MONTHSUM')
AGE_UNITS = dict(age='OBSERVED_MONTH_COUNT',nominal='USD_PER_UNADJUSTED_CLASS_SHARE',
                 monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN',
                 daily_return='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN')
ALLOWED = {D/f for f in ('delivery_manifest.json','executable_input_pins.json','adapter.py')}
OPENS, CHECKS, DETAILS = [], {}, {}
TOTAL = 0


def meter(event,args):
    global TOTAL
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT) or p.is_relative_to(O):
        return
    if p.suffix=='.pyc' and not p.exists():
        return
    if p not in ALLOWED or p.suffix not in {'.py','.json','.md','.txt'}:
        raise RuntimeError(f'C66_UNLISTED_CONTROL:{p}')
    size=p.stat().st_size
    if TOTAL+size>64*2**20:
        raise ValueError('C66_CONTROL_CAP')
    TOTAL+=size
    OPENS.append(dict(path=str(p),bytes=size))


def record(name,ok,evidence=None):
    CHECKS[name]=dict(ok=bool(ok),evidence=evidence)


def reject(name,call,token):
    try:call()
    except ValueError as e:record(name,token in str(e),str(e))
    else:record(name,False,'accepted')


def stamp(d,h):
    return d.isoformat()+f'T{h:02d}:00:00+00:00'


def cell(sid,per,f,v,ready,state='VALID'):
    return dict(value=None if v is None else float(v),state=state,unit=RULE_UNITS[f],
               currency_basis='USD_FIXED_SNAPSHOT',available_at=ready,locator=f'ARTIFICIAL:C66:{sid}:{per}:{f}')


def group():
    return dict(ids=IDS[:],calendar=[],pools=[],rows=[],endpoints=[])


def position(group,per,close,ready,signal,membership,endpoint):
    group['calendar'].append(dict(period_id=per,close_at=close,input_ready_at=ready))
    group['pools'].append(dict(period_id=per,expected_members=list(membership),members=list(membership),
        unknown_candidates=[],known_at=ready,evidence_ref=f'ARTIFICIAL:C66:POOL:{per}'))
    if endpoint:
        group['endpoints'].append(dict(period_id=per,signal_available_at=signal,eligible_output_ids=OUT[:],
                                       eligibility_known_at=ready))


def month(i):
    y,m=divmod(2016*12+8+i,12)
    return date(y,m+1,monthrange(y,m+1)[1])


def fixture():
    daily,monthly,census=group(),group(),[]
    d=date(2020,3,2)
    for t in range(246):
        while d.weekday()>=5:d+=timedelta(days=1)
        per=d.isoformat()
        close,ready,signal=(stamp(d,h) for h in (18,20,22))
        members=IDS[:9] if t<221 else IDS[:8]+IDS[9:11] if t<233 else IDS[:8]+IDS[10:]
        position(daily,per,close,ready,signal,members,t in DAYS)
        for i,sid in enumerate(IDS):
            p=110+t/16+((i*17+t*13+i*t)%43)/8
            c=p+((t*t+3*i*t+7*i)%37)/16
            o=p+((i+2*t)%11-5)/8
            if t in DAYS:
                c=128
                o=sorted([119,121,125,127,130,137,143,147,149,151,154,157])[i]
                if i in (0,1):o=132
            vals=dict(open=o,close=c,high=max(o,c)+1.75,low=min(o,c)-0.625,
                      volume=500+t+(i*23+t*i*11)%137)
            fs={f:cell(sid,per,f,v,ready) for f,v in vals.items()}
            if t==DAYS[1] and i==5:fs['open']=cell(sid,per,'open',None,ready,'SOURCE_NULL')
            # Non-missing logic for rank does not read this high role.
            if t==DAYS[1] and i==1:fs['high']=cell(sid,per,'high',None,ready,'UNKNOWN_QUALITY')
            daily['rows'].append(dict(security_id=sid,index=t,fields=fs))
        d+=timedelta(days=1)
    starts=(19,18,17,15,14,12,10,8,6,4,2,0)
    for t in range(45):
        end=month(t)
        nxt=end+timedelta(days=1)
        per=end.strftime('%Y%m')
        close,ready,signal=stamp(end,20),stamp(nxt,18),stamp(nxt,21)
        members=IDS[:-1] if t<=MONTHS[0] else IDS[:-2]+IDS[-1:]
        position(monthly,per,close,ready,signal,members,t in MONTHS)
        for i,sid in enumerate(IDS):
            start=starts[i]
            observed=t>=start and (i,t) not in {(0,25),(7,12)}
            f=None
            if observed:
                f=dict(vendor_left_censored=False,vendor_history_origin=month(start).replace(day=9).isoformat(),
                     units=AGE_UNITS.copy(),nominal_price_quality_ready=True,last_observed_closeunadj=18.+i,
                     monthly_price_index_return_last_observed=float(F((i+3)*(1 if t%2 else -1)+t%7,512)),
                     monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=ready)
            census.append(dict(security_id=sid,month=per,state='OBSERVED' if observed else 'CONFIRMED_NO_OBSERVATION',
                known_at=ready,locator=f'ARTIFICIAL:C66:CENSUS:{sid}:{per}',age_row=f))
            vals=dict(price_index=110+t*(3+i)/4+((i+2*t)%5)/64,monthly_volume=(1000-45*i if i<2 else 602-22*i)+t/8)
            fields={k:cell(sid,per,k,v if observed else None,ready,'VALID' if observed else 'SOURCE_NULL')
                    for k,v in vals.items()}
            monthly['rows'].append(dict(security_id=sid,index=t,fields=fields))
    return dict(origin='ARTIFICIAL',daily=daily,monthly=monthly,observation_census=census)


def index_rows(group):
    return {(r['security_id'],r['index']):r['fields'] for r in group['rows']}


def ranks(values):
    order=sorted(values,key=values.get)
    result={}
    lo=0
    while lo<len(order):
        hi=lo+1
        while hi<len(order) and values[order[hi]]==values[order[lo]]:
            hi+=1
        for p in order[lo:hi]:result[p]=F(lo+hi+1,2*len(order))
        lo=hi
    return result


def bins(values,q):
    # Independent scalar linear percentile interpolation with right-closed
    # bins and duplicate edges dropped. All tested labels are unambiguous.
    vals=sorted(values.values())
    if not vals:return {}
    edges=[]
    for j in range(q+1):
        a,b=divmod(j*(len(vals)-1),q)
        x=vals[a] if not b else (vals[a]*(q-b)+vals[a+1]*b)/q
        if not edges or x!=edges[-1]:edges.append(x)
    return {} if len(edges)<2 else {p:max(1,bisect_left(edges,v)) for p,v in values.items()}


def rowkey(r):
    return r['source_id'],r['period_id'],r['security_id'],r['component_id']


def mapped(rows):
    return {rowkey(r):r for r in rows}


def pinread(path,pin):
    raw=path.read_bytes()
    assert len(raw)==pin['bytes'] and sha256(raw).hexdigest()==pin['sha256'],path
    return raw


def bootstrap():
    sys.addaudithook(meter)
    raw=(D/'delivery_manifest.json').read_bytes()
    assert sha256(raw).hexdigest()==PIN
    mf={Path(r['path']):r for r in json.loads(raw)['files']}
    record('frozen_manifest_and_14_stats',len(mf)==14 and all(p.stat().st_size==r['bytes'] for p,r in mf.items()))
    pins=D/'executable_input_pins.json'
    pinmap={Path(x['path']):x for x in json.loads(pinread(pins,mf[pins]))['pins']}
    ALLOWED.update(pinmap)
    controls={p.name:json.loads(pinread(p,ref)) for p,ref in pinmap.items() if
              p.name in {'source_index527.json','catalog.json','正式样本计算共用规则_v1.json'}}
    runtime={p:pinread(p,b) for p,b in pinmap.items() if p.suffix=='.py'}
    DETAILS['verified_runtime_controls']=len(runtime)
    adapter=D/'adapter.py'
    runtime[adapter]=pinread(adapter,mf[adapter])
    old_code=SourceFileLoader.get_code

    def verified_only(loader,name):
        source=Path(loader.path).resolve()
        if source in runtime:
            return compile(runtime[source],str(source),'exec')
        return old_code(loader,name)

    SourceFileLoader.get_code=verified_only
    try:
        spec=importlib.util.spec_from_file_location('c66_d50',adapter)
        module=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        SourceFileLoader.get_code=old_code
    record('source_set_from_independent_frozen_partition',len(set(module.SOURCES))==36 and set(module.SOURCES)=={
        row['source_id'] for row in controls['source_index527.json']['rows'] if row['family'] in {'DYNAMIC34','AGEFAM2'}})
    return module,controls['catalog.json']['records']


def verify():
    a,catalog=bootstrap()
    doc=fixture()
    raw=json.dumps(doc,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    identity=sha256(raw).hexdigest()
    req=[]
    for source in a.SOURCES:
        freq='daily' if source.startswith('FORMULAIC101:') else 'monthly'
        req.extend(dict(source_id=source,period_id=e['period_id'],security_ids=OUT[:]) for e in doc[freq]['endpoints'])
    actual,receipt=a.calculate(doc,req,expected_input_sha256=identity)
    whole=mapped(actual)
    expected={(q['source_id'],q['period_id'],p,'value' if q['source_id'] in {AGE,FAM} else 'raw')
              for q in req for p in OUT}
    record('full_144_keys_36_sources_and_detached_input',len(actual)==len(whole)==len(expected)==144 and whole.keys()==expected
           and a.digest(doc)==identity==receipt['input_sha256'] and receipt['prepared_census_keys']==len(doc['observation_census']))
    states=Counter(r['state'] for r in actual)
    meta=[]
    for r in actual:
        source=r['source_id']
        d=r['period_id']
        g=doc['daily' if source.startswith('FORMULAIC101:') else 'monthly']
        e=next(e for e in g['endpoints'] if e['period_id']==d)
        exp_type='integer' if source==AGE else 'float64'
        legal_value=(type(r['raw_value']) is (int if source==AGE else float)
                     if r['state']=='FINITE' else r['raw_value'] is None)
        latest=r['latest_input_available_at']
        rec=catalog[source]
        expected_unit={'OSAP:2026.10:FirmAge':'OBSERVED_MONTH_COUNT',
                       'OSAP:2026.10:FirmAgeMom':'SIMPLE_PRICE_INDEX_MOMENTUM'}.get(source,'BOUND_SOURCE_COMPONENT_UNITS')
        order=latest is None or latest<=e['signal_available_at']
        if not (legal_value and r['raw_kind']==exp_type and order and r['unit_basis']==expected_unit and
          r['signal_available_at']==e['signal_available_at'] and r['actual_published_at'] is None and
          r['actual_available_at'] is None and r['origin']=='ARTIFICIAL' and
          r['source_version']==rec['source_version'] and r['project_version']==rec['effective_project_version']):
            meta.append(dict(key=rowkey(r),unit=r['unit_basis'],source=r['source_version'],project=r['project_version'],
                expected_project=rec['effective_project_version'],latest=latest,reason=r.get('reason',r.get('reasons'))))
    record('full_types_versions_unit_clocks_and_state',not meta and set(states)=={'SOURCE_NULL','HELD','FINITE'},
           dict(counts=dict(states),mismatch_count=len(meta),sample=meta[:8]))

    d,m=doc['daily'],doc['monthly']
    dtable,mtable=index_rows(d),index_rows(m)
    census={(v['security_id'],v['month']):v for v in doc['observation_census']}
    saved_loc={c['locator']:c for r in d['rows']+m['rows'] for c in r['fields'].values()}
    saved_obs={r['locator']:r for r in doc['observation_census']}
    bad_refs=[]
    for r in actual:
        per=r['period_id'];freq=d if '-' in per else m
        evidence=r['dependency_evidence']
        if r['source_id'] in (AGE,FAM):
            loc=r['input_locators']
            if any(f not in saved_obs or saved_obs[f]['month']>per for f in loc) or (
                r['state']=='FINITE' and (not loc or max(saved_obs[f]['age_row']['assumed_available_at'] for f in loc)!=r['latest_input_available_at'])):
                bad_refs.append(rowkey(r))
            continue
        for leaf in evidence['used_cells']:
            f=leaf['field']
            c=saved_loc.get(leaf['locator'])
            if f=='observation_count':
                c=saved_obs.get(leaf['locator'])
                correct=c is not None and c['month']==leaf['period_id']
            else:
                correct=c is not None and all(leaf[k]==c[k] for k in ('state','unit','available_at'))
            if leaf['period_id']>per or freq['calendar'][leaf['index']]['period_id']!=leaf['period_id'] or not correct:
                bad_refs.append(rowkey(r))
                break
    record('full_emitted_operand_locators_roundtrip_without_future_leaf',not bad_refs,
           {'bad':bad_refs[:10],'count':len(bad_refs)})

    saw_different_pools=False
    independent_values=0
    for t in DAYS:
        per=d['calendar'][t]['period_id'];members=d['pools'][t]['members']
        vs={p:F(dtable[p,t]['open']['value'])/F(dtable[p,t]['close']['value'])-1
            for p in members if dtable[p,t]['open']['state']=='VALID'}
        answer=ranks(vs)
        local={}
        for k in range(t-4,t+1):
            pool=d['pools'][k]['members']
            local[k]={f:ranks({p:F(dtable[p,k][f]['value']) for p in pool}) for f in ('close','volume')}
        covariance={}
        for p in members:
            if all(p in local[k]['close'] for k in local):
                xs=[r['close'][p] for r in local.values()]
                ys=[r['volume'][p] for r in local.values()]
                covariance[p]=sum((x-sum(xs)/5)*(y-sum(ys)/5) for x,y in zip(xs,ys))/4
        two=ranks(covariance)
        saw_different_pools |= any(d['pools'][k]['members']!=members for k in local)
        for p in OUT:
            for source,value in ((R033,answer[p]),(R013,-two[p])):
                r=whole[source,per,p,'raw']
                record(f'{source} exact {per} {p}',r['state']=='FINITE' and r['exact_fraction'] is not None and
                       F(r['exact_fraction'])==value and r['raw_value']==float(value),
                       dict(rational=str(value),actual=r['exact_fraction'],valid=len(vs) if source==R033 else len(covariance),
                            declared=len(members)))
                independent_values+=1
            nodes=whole[R013,per,p,'raw']['dependency_evidence']['rank_pools']
            record(f'013 historical dated pools {per} {p}',{
                n['index']:(n['members'],n['known_at'],n['reference_locator']) for n in nodes}=={
                k:(d['pools'][k]['members'],d['pools'][k]['known_at'],'ARTIFICIAL_'+d['pools'][k]['evidence_ref']) for k in local})
        record(f'033 tie stays equal {per}',answer[OUT[0]]==answer[OUT[1]] and
               len(vs)==len(members)-(t==DAYS[1]),{'valid':len(vs),'expected':len(members)})
    record('013_fixture_crosses_historical_membership_boundaries',saw_different_pools)

    for t in MONTHS:
        per=m['calendar'][t]['period_id']
        members=m['pools'][t]['members']
        available={p:sum(v['state']=='OBSERVED' for (sid,k),v in census.items() if sid==p and k<=per) for p in members}
        eligible={p:F(n) for p,n in available.items() if n>=12 and census[p,per]['age_row']['last_observed_closeunadj']>=5}
        agebin=bins(eligible,5)
        momentum={}
        reversal={}
        size={}
        for p in members:
            for book,frm,to in ((momentum,6,1),(reversal,37,13)):
                vals=[mtable[p,k]['price_index']['value'] for k in range(t-frm,t-to+1)]
                if all(x is not None for x in vals):book[p]=F(vals[-1])/F(vals[0])-1
            vs=[mtable[p,k]['monthly_volume']['value'] for k in range(t-5,t+1)]
            valid=[F(v) for v in vs if v is not None]
            if len(valid)>=5:size[p]=sum(valid)/len(valid)
        q10,q3,q5short,q5long=bins(momentum,10),bins(size,3),bins(momentum,5),bins(reversal,5)
        for p in OUT:
            age=whole[AGE,per,p,'value'];fam=whole[FAM,per,p,'value']
            mom=whole[MOMVOL,per,p,'raw'];rev=whole[MOMREV,per,p,'raw']
            depo=age['dependency_evidence']['observation_count']
            record(f'Age observed count {per} {p}',age['raw_value']==available[p] and
                   depo['lower']==depo['upper']==available[p] and depo['locator']==census[p,per]['locator'],available[p])
            product=F(1)
            for k in range(t-1,t-6,-1):
                row=census[p,m['calendar'][k]['period_id']]['age_row']
                product*=1+F(row['monthly_price_index_return_last_observed'])
            expected_fam=float(product-1) if agebin.get(p)==1 else None
            detail=fam['dependency_evidence']['native_detail']
            record(f'FAM five separate months and prior full age cut {per} {p}',detail.get('age_quintile')==agebin.get(p) and
                   detail.get('rank_reference_n')==len(eligible) and
                   (fam['raw_value'] is None if expected_fam is None else type(fam['raw_value']) is float and
                    abs(fam['raw_value']-expected_fam)<=16*math.ulp(1.0)),
                   dict(expected=expected_fam,actual=fam['raw_value'],bin=agebin.get(p),reference=len(eligible)))
            expected_mom=q10.get(p) if available[p]>=24 and q3.get(p)==3 else None
            count=[x for x in mom['dependency_evidence']['used_cells'] if x['field']=='observation_count']
            record(f'MomVol independent q10 q3 and observed threshold {per} {p}',len(count)==1 and
                   count[0]['lower']==count[0]['upper']==available[p] and mom['raw_value']==expected_mom and
                   mom['latest_input_available_at']==m['calendar'][t]['input_ready_at'],
                   dict(expected=expected_mom,actual=mom['raw_value'],count=available[p],q10=q10.get(p),volume_q3=q3.get(p)))
            code=q5short.get(p),q5long.get(p)
            expected_rev={(5,1):1,(1,5):0}.get(code)
            record(f'MomRev independent two horizon bins {per} {p}',rev['raw_value']==expected_rev,{'bins':code,'expected':expected_rev})
            independent_values+=4
    early_m,late_m=(m['calendar'][t]['period_id'] for t in MONTHS)
    early_d,late_d=(d['calendar'][t]['period_id'] for t in DAYS)
    record('explicit_23_to_24_changes_MomVol_gate',whole[MOMVOL,early_m,OUT[0],'raw']['raw_value'] is None
           and whole[MOMVOL,late_m,OUT[0],'raw']['state']=='FINITE')

    def run(data,source,per,ids=None,pin=None):
        q=dict(source_id=source,period_id=per,security_ids=OUT[:] if ids is None else ids)
        return a.calculate(data,[q],expected_input_sha256=pin)[0]

    def only(q,p):
        return dict(q,security_ids=[p])

    selected=[only(q,OUT[1]) for q in req]
    record('all_72_output_subset_leaves_pool_and_trace_unchanged',
           mapped(a.calculate(doc,selected,expected_input_sha256=identity)[0])=={k:v for k,v in whole.items() if k[2]==OUT[1]})
    out2=a.calculate(doc,[dict(q,security_ids=q['security_ids'][::-1]) for q in req[::-1]])[0]
    record('full_reverse_order_all_144_same_fields',mapped(out2)==whole)
    blocks=[]
    for i in range(0,len(req),24):
        blocks+=a.calculate(doc,req[i:i+24],expected_input_sha256=identity)[0]
    record('full_144_keys_split_source_period_requests',mapped(blocks)==whole)
    older=deepcopy(doc)
    for freq,t in (('daily',DAYS[0]),('monthly',MONTHS[0])):
        g=older[freq];g['ids'].remove(IDS[-1]);g['calendar']=g['calendar'][:t+1];g['pools']=g['pools'][:t+1]
        g['endpoints']=g['endpoints'][:1]
        g['rows']=[r for r in g['rows'] if r['index']<=t and r['security_id']!=IDS[-1]]
    older['observation_census']=[r for r in older['observation_census'] if r['month']<=early_m and r['security_id']!=IDS[-1]]
    early_req=[q for q in req if q['period_id'] in (early_d,early_m)]
    small=a.calculate(older,early_req)[0]
    record('all_early_keys_same_after_future_append_and_new_class',mapped(small)=={k:v for k,v in whole.items() if k[1] in (early_m,early_d)})

    t=DAYS[0]-3
    hole=deepcopy(doc)
    hole['daily']['pools'][t]['members'].pop()
    held=run(hole,R013,early_d)
    record('older_missing_reference_member_holds_both_keys_not_silent_drop',all(r['state']=='HELD' and
       f'INCOMPLETE_OR_UNKNOWN_REFERENCE_POOL:{t}' in r['reasons'] for r in held),[r['reasons'] for r in held])
    record('older_pool_gap_does_not_affect_current_only_033',
           mapped(run(hole,R033,early_d))=={k:r for k,r in whole.items() if k[:2]==(R033,early_d)})
    delayed=deepcopy(doc)
    delayed['daily']['pools'][t]['known_at']=stamp(date.fromisoformat(d['calendar'][t]['period_id']),21)
    late_pool=run(delayed,R013,early_d)
    record('pool_known_later_than_its_own_day_does_not_enter_historical_rank',
           all(r['state']=='HELD' and f'FUTURE_POOL_KNOWLEDGE:{t}' in r['reasons'] for r in late_pool))
    broken=deepcopy(doc)
    broken['monthly']['pools'][MONTHS[1]]['members'].pop()
    r=run(broken,FAM,late_m)
    record('FAM_missing_reference_member_explicitly_held',all(x['state']=='HELD' and x['reason']=='HELD_TARGET_POOL_CONTEXT' for x in r))

    def mutate(data,target,freq,t,f,**edit):
        live=next(r for r in data[freq]['rows'] if r['security_id']==target and r['index']==t)
        live['fields'][f].update(edit)

    wrong=deepcopy(doc)
    mutate(wrong,IDS[2],'monthly',MONTHS[1],'monthly_volume',unit='RAW_SHARES')
    r=run(wrong,MOMVOL,late_m)
    record('wrong_monthly_volume_unit_withholds_rank_but_leaves_Age_unchanged',all(
        x['state']=='HELD' and any('UNKNOWN_OR_WRONG_UNIT' in s and 'monthly_volume' in s for s in x['reasons']) for x in r)
        and mapped(run(wrong,AGE,late_m))=={k:r for k,r in whole.items() if k[:2]==(AGE,late_m)})
    after_ready=deepcopy(doc)
    c=next(r for r in after_ready['observation_census'] if r['security_id']==OUT[0] and r['month']==late_m)
    c['known_at']=m['endpoints'][1]['signal_available_at']
    aged=run(after_ready,AGE,late_m)
    mv=run(after_ready,MOMVOL,late_m)
    record('late_census_does_not_become_completed_by_finite_price',
           aged[0]['state']=='HELD' and 'UNKNOWN_MONTHLY_HISTORY' in aged[0]['reason']
           and mv[0]['state']=='HELD' and 'UNKNOWN_OBSERVATION_AGE_NOT_IPO' in mv[0]['reasons'] and
           aged[1]==whole[AGE,late_m,OUT[1],'value'],
           [aged[0].get('reason'),mv[0].get('reasons')])

    lagged=deepcopy(doc)
    lag_month=m['calendar'][MONTHS[1]-1]['period_id']
    fact=next(r for r in lagged['observation_census'] if r['security_id']==OUT[0] and r['month']==lag_month)['age_row']
    decision=datetime.fromisoformat(m['endpoints'][1]['signal_available_at'])
    fact['assumed_available_at']=(decision+timedelta(minutes=5)).isoformat()
    before=whole[FAM,late_m,OUT[0],'value']
    after=run(lagged,FAM,late_m)[0]
    record('required_FAM_return_after_signal_prevents_releasing_value',
           before['state']=='FINITE' and after['state']=='HELD' and after['raw_value'] is None
           and after['reason'] in ('FUTURE_REQUIRED_CONTEXT_CLOCK','HELD_REQUIRED_FAM_LAG:HELD_NATIVE_OBSERVATION_CLOCK'),
           dict(before=before['state'],after=after['state'],reason=after['reason']))

    def pair(f,per,sid,field,edit):
        changed=deepcopy(doc)
        if f=='census':
            next(r for r in changed['observation_census'] if r['security_id']==sid and r['month']==per)['age_row'].update(edit)
        elif f=='index':
            changed['daily']['rows'][0]['index']=1
        else:
            t=next(i for i,c in enumerate(changed[f]['calendar']) if c['period_id']==per)
            mutate(changed,sid,f,t,field,**edit)
        return changed

    changes=[
        pair('daily',early_d,OUT[0],'open',{'value':126.0}),
        pair('index',early_d,OUT[0],'open',{}),
        pair('monthly',late_m,OUT[0],'monthly_volume',{'available_at':m['endpoints'][1]['signal_available_at']}),
        pair('census',late_m,OUT[0],'',{'last_observed_closeunadj':4.75}),
    ]
    for name,alt in zip(('same_coordinate_leaf','row_index','monthly_leaf_clock','census_price_role'),changes):
        reject('old_digest_rejects_'+name,lambda:run(alt,R033,early_d,pin=identity),'SUPPLIED_INPUT_HASH_MISMATCH')
    new=run(changes[0],R033,early_d)
    new_rank=whole[R033,early_d,OUT[0],'raw']['exact_fraction']
    record('new_digest_valid_same_coordinate_input_changes_calculation',new[0]['exact_fraction']!=new_rank,
           dict(original=new_rank,new=new[0]['exact_fraction']))
    reject('duplicate_output_key',lambda:a.calculate(doc,req[:1]*2),'DUPLICATE_OUTPUT_KEY')
    reject('precomputed_count_cannot_be_injected',lambda:a.calculate(dict(doc,prepared_census={}),req[:1]),'EXACT_ARTIFICIAL_PACKET_FIELDS')
    reject('REAL_origin_not_relabelled',lambda:a.calculate(dict(doc,origin='REAL'),req[:1]),'ARTIFICIAL_ORIGIN_REQUIRED')
    reject('wrong_component_source_has_no_fallback',lambda:run(doc,'FORMULAIC101:999',early_d),'EXACT_SOURCE_AND_OUTPUT_SET')
    reject('unqualified_ID_not_promoted_to_eligible',lambda:run(doc,R033,early_d,[IDS[-1]]),'EXACT_PERIOD_AND_ELIGIBLE')

    # Compare the exact old rank-cache replay with the frozen D50 wrapper
    # using the same math and distinct request contexts.
    current=a.C.Access.ranked
    fixed=mapped(run(doc,MOMREV,early_m))
    try:
        a.C.Access.ranked=a.C38.ranked_isolated
        old=mapped(run(doc,MOMREV,early_m))
    finally:
        a.C.Access.ranked=current
    mask=lambda x:{k:v for k,v in x.items() if k!='reasons'}
    changes_in_reasons={str(k):{'before':old[k]['reasons'],'after':fixed[k]['reasons']}
                        for k in fixed if old[k]['reasons']!=fixed[k]['reasons']}
    record('MomRev_rank_cache_patch_changes_only_replayed_known_NULL_reasons',
           fixed.keys()==old.keys() and all(mask(fixed[k])==mask(old[k]) for k in fixed)
           and len(changes_in_reasons)==1 and all('SOURCE_NULL' in change['after'] and
              'SOURCE_NULL' not in change['before'] for change in changes_in_reasons.values()),changes_in_reasons)

    # Known absence becomes usable after qualification but by the decision.
    # Its availability must be propagated on an explicit NULL too.
    absent=deepcopy(doc)
    current=next(r for r in absent['observation_census'] if r['security_id']==OUT[0] and r['month']==late_m)
    current.update(state='CONFIRMED_NO_OBSERVATION',age_row=None)
    for f in ('price_index','monthly_volume'):
        mutate(absent,OUT[0],'monthly',MONTHS[1],f,value=None,state='SOURCE_NULL')
    absent['monthly']['pools'][MONTHS[1]]['known_at']=m['calendar'][MONTHS[1]]['close_at']
    evidence={}
    for source in (AGE,FAM):
        r=run(absent,source,late_m,[OUT[0]])[0]
        proof=r['dependency_evidence']['observation_count']
        evidence[source]=dict(state=r['state'],reason=r['reason'],latest_input_available_at=r['latest_input_available_at'],
            required_absence_known_at=current['known_at'],qualified_at=absent['monthly']['pools'][MONTHS[1]]['known_at'],
            observation_count_locator=proof['locator'],count_evidence_clock=proof['available_at'],input_locators=r['input_locators'],
            signal_available_at=r['signal_available_at'])
    record('known_absence_clock_is_carried_into_explicit_age_fam_null',
           all(x['state']=='SOURCE_NULL' and x['reason']=='NO_OBSERVED_TARGET_MONTH'
               and x['latest_input_available_at']==x['required_absence_known_at'] for x in evidence.values()),evidence)
    DETAILS.update(keys=len(whole),sources=len(set(a.SOURCES)),states=dict(states),artificial_daily_periods=len(d['calendar']),
         artificial_monthly_periods=len(m['calendar']),artificial_namespace=len(IDS),independent_representative_answers=independent_values,
         inputs_sha256=identity,real_prices_and_qualifications=0,prior_factor_answers=0,labels_or_effects=0,
         declared_score_periods={'daily':[early_d,late_d],'monthly':[early_m,late_m]})
    return actual,doc


def write(name,data):
    p=O/(os.environ.get('C66_ATTEMPT','')+name)
    if p.suffix=='.gz':
        with gzip.open(p,'xt',encoding='utf-8') as fh:json.dump(data,fh,ensure_ascii=False,allow_nan=False)
    else:
        with p.open('x') as fh:json.dump(data,fh,ensure_ascii=False,allow_nan=False,indent=2)


if __name__=='__main__':
    start=time.monotonic()
    print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
    try:
        rows,doc=verify()
        write('artificial_rows.json.gz',rows)
        write('artificial_input.json.gz',doc)
    except Exception:
        DETAILS['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failed=[k for k,r in CHECKS.items() if not r['ok']]
    status=2 if failed or 'exception' in DETAILS or rss>2**30 else 0
    result=dict(status='ISSUES' if status else 'PASS_LIMITED_ARTIFICIAL',pid=os.getpid(),exit=status,checks=len(CHECKS),failed=failed,
        wall_s=time.monotonic()-start,peak_rss_bytes=rss,control_bytes=TOTAL,details=DETAILS)
    write('result.json',result)
    write('checks.json',CHECKS)
    write('read_ledger.json',OPENS)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(status)
