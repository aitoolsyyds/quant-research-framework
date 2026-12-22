"""Actual independent synthetic Arrow supply to the frozen B50 contract."""
from calendar import monthrange
from collections import Counter
from copy import deepcopy
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import json
import math
import os
import resource
import sys
import time
import traceback
import types

import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
P=N/'B_首批61真实供给绑定候选_v50'
BOARD=N.parents[1]
RUNTIME=N.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
FROZEN='5ae5c6f5a69976c30840fc5428f5180b6c0ab080d3d39621f9f195a6cc80930f'
CHECKS=[]
DETAIL={}
READS=Counter()
ALLOWED=set()
TOTAL=0
FIELDS=('high','low','close','closeadj','closeunadj','volume')


def audit(event,args):
    global TOTAL
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H):return
    runtime_code=p.is_relative_to(RUNTIME) and p.suffix in {'.py','.pyc','.so'}
    if p not in ALLOWED and not runtime_code:
        raise RuntimeError('UNDECLARED_C64_READ:'+str(p))
    if p.is_file():
        TOTAL+=p.stat().st_size
        if TOTAL>64*2**20:raise ValueError('PUBLIC_CONTROL_CAP')
        READS[str(p)]+=1


def read(p,pin=None):
    ALLOWED.add(p)
    b=p.read_bytes()
    if pin and (len(b)!=pin['bytes'] or sha256(b).hexdigest()!=pin['sha256']):raise ValueError('PIN:'+str(p))
    return b


def load(name,path,pin):
    module=types.ModuleType(name)
    module.__file__=str(path)
    sys.modules[name]=module
    exec(compile(read(path,pin),str(path),'exec'),vars(module))
    return module


def check(name,success,info=None):
    CHECKS.append(dict(name=name,passed=bool(success),evidence=info))


def rejects(name,f,msg):
    try:f()
    except (ValueError,TypeError)as e:check(name,msg in str(e),str(e))
    else:check(name,False,'accepted')


def at(d):return datetime.combine(d,datetime.min.time(),timezone.utc).replace(hour=21)
def day(s):return date.fromisoformat(s)


def calendar(api,dense=False,extra=0):
    end=date(2026,1,2)
    bymonth={}
    for p in api.schedule.values():
        d=day(p['observation_endpoint'])
        bymonth[d.strftime('%Y%m')]=d
    boundaries={day(p['observation_endpoint']):api.mod.aware(p['score_at']).date() for p in api.schedule.values()}
    closure=set(boundaries.values())
    skipped={start+timedelta(days=i) for start,end in boundaries.items() for i in range(1,(end-start).days)}
    dates=[]
    for i in range((end-api.start).days+1):
        d=api.start+timedelta(days=i)
        m=d.strftime('%Y%m')
        e=bymonth.get(m,date(d.year,d.month,monthrange(d.year,d.month)[1]))
        if d>e or d in skipped:continue
        keep=d in closure or (d.weekday()<5 if dense else (d in (e,date(d.year,d.month,1)) or (m=='202012' and d.weekday()<5)))
        if keep:dates.append(d)
    dates=sorted(set(dates+list(bymonth.values())))
    if extra:
        excluded=set(dates)|skipped
        for i in range((end-api.start).days+1):
            d=api.start+timedelta(days=i)
            if d in excluded or d>bymonth.get(d.strftime('%Y%m'),end):continue
            dates.append(d)
            extra-=1
            if not extra:break
        dates.sort()
    out=[]
    for i,d in enumerate(dates):
        c=at(d)
        nxt=at(dates[i+1]) if i+1<len(dates) else at(end+timedelta(days=4))
        for sched in api.schedule.values():
            if d==day(sched['observation_endpoint']):
                nxt=api.mod.aware(sched['score_at'])
            elif d==api.mod.aware(sched['score_at']).date():
                c=api.mod.aware(sched['score_at'])
        out.append(dict(date=str(d),close_at=c.isoformat(),input_ready_at=nxt.isoformat()))
    return out


def wire(api,s,rows):
    schema=pa.schema(list(s.SOURCE_BASE_TYPES.items()),metadata=s.PROJECTION_METADATA)
    return pa.Table.from_pylist(rows,schema=schema)


def fixture(api,s):
    sessions=calendar(api)
    early=api.readset['samples'][0]['native_ids'][1]
    null_id,nan_id=api.readset['samples'][2]['native_ids'][2:]
    roles={}
    clocks={a['date'][:7].replace('-',''):b['close_at'] for a,b in zip(sessions,sessions[1:]) if a['date'][:7]!=b['date'][:7]}
    max_clock=max(api.mod.aware(q['score_at'])for q in api.schedule.values())
    target_end=api.schedule['202012']['observation_endpoint']
    prior_day=next(r['date']for r in reversed(sessions)if r['date']<target_end and r['date'].startswith('2020-12'))
    first_day=next(r['date']for r in sessions if r['date'].startswith('2020-12'))
    early_end=api.schedule['201001']['observation_endpoint']
    # Each namespace gets different nonconstant price paths. Only the two
    # High52 observations share a constructed local price extremum pattern.
    for j,pid in enumerate(sorted(api.selected)):
        for i,c in enumerate(sessions):
            d=c['date']
            if day(d)>api.end or (pid==early and d=='2009-12-31'):continue
            v=49.0+j/8+i/32+(i%7)/64
            p=v
            mask=0
            if pid in (null_id,nan_id):
                if d==first_day:p=160.0
                if d==prior_day:p=100.0
                if d==target_end:
                    p=None if pid==null_id else float('nan')
                    mask=8
            if pid==null_id and d==first_day:mask|=128
            values=dict(high=v+2,low=v-2,close=p,closeadj=v*1.25,closeunadj=v*3,volume=0.0 if i%37==0 else float(401+i*i))
            ready=api.mod.aware(c['input_ready_at'])
            if pid==early and d==early_end:
                ready+=timedelta(days=1)
            ordinal=i+j*2000
            row=dict(ticker=f'SYN_{j}',date=day(d),native_security_id=pid,security_id=f'SHARADAR:{pid}',source_row_id=ordinal,
              source_file_id='SYNTHETIC_A61_C64_FILE',source_snapshot_id='SYNTHETIC_A61_C64_SNAPSHOT',
              source_row_group=ordinal//100,source_row_offset=ordinal%100,parquet_physical_ordinal=ordinal,
              field_issue_mask=mask,native_key_state='EXACT_SNAPSHOT_JOIN',ordinary_observation_ready=None,
              unit_version=api.d['unit_version'],availability_model_id=s.MODE,source_lastupdated_date=day(d),
              available_at=None,published_at=None,assumed_available_at=ready,assumed_ready_by_request=(ready<=max_clock),**values)
            for f,x in values.items():
                # Independent G2 reference. Globally invalid bits are 8/9,
                # bit7 applies only to high and low among these six leaves.
                bit={'high':1,'low':2,'close':3,'volume':4,'closeadj':5,'closeunadj':6}[f]
                q=not (mask & (768|(1<<bit)|(128 if f in ('high','low')else 0)))
                domain=None if x is None else math.isfinite(x) and (x>=0 if f=='volume'else x>0)
                row[f+'_purpose_quality_ready']=q
                row[f+'_domain_ready']=domain
                row[f+'_usable_by_request']=False if not(q and ready<=max_clock) else domain
            roles[pid,d]=row
    masked='2020-12-11'
    ff=[dict(date=r['date'],state='KNOWN',market_nonmissing=r['date']!=masked,locator='SYNTHETIC_A61:C64_FF:'+r['date'],
        assumed_available_at=clocks.get(r['date'][:7].replace('-',''))) for r in sessions]
    rf=[dict(month=m,state='VALID',value=Decimal('0.63') if m=='202012' else Decimal('0.21'),
        assumed_available_at=t,locator='SYNTHETIC_A61:C64_RF:'+m) for m,t in clocks.items()]
    return wire(api,s,list(roles.values())),dict(fixture_only=True,sessions=sessions,references=api.reference_dto(ff,rf)),roles,(early,null_id,nan_id,masked,prior_day)


def verify():
    sys.addaudithook(audit)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    raw=read(P/'delivery_manifest.json')
    assert sha256(raw).hexdigest()==FROZEN
    manifest={x['relative_path']:x for x in json.loads(raw)['files']}
    check('frozen_manifest_and_14_sizes',len(manifest)==14 and all((P/k).stat().st_size==v['bytes'] for k,v in manifest.items()))
    pins=json.loads(read(P/'bindings.json',manifest['bindings.json']))
    ALLOWED.update(Path(x['path']) for x in pins.values())
    ancestor=next(Path(v['path']) for v in pins.values() if Path(v['path']).name=='public_pins.json')
    ancestor_pin=next(v for v in pins.values() if v['path']==str(ancestor))
    ALLOWED.update(Path(x['path']) for x in json.loads(read(ancestor,ancestor_pin)).values())
    load('kernel_binding',P/'kernel_binding.py',manifest['kernel_binding.py'])
    s=load('supply',P/'supply.py',manifest['supply.py'])
    api=s.Pilot(s.FIXTURE)
    table,refs,synthetic,(early,null_id,nan_id,masked,prior)=fixture(api,s)
    ledger={'complete':True,'fixture_only':True,'counts':{'selected':table.num_rows}}
    supply=api.prepare(table,ledger,refs)
    bound=supply.describe()
    preparations=[]
    samples={}
    original=api.engine.prepare

    def trace(packet):
        pid=int(packet['ids'][0].split(':')[1])
        preparations.append((pid,len(packet['rows'])))
        for r in packet['rows']:
            if (pid==early and r['date'] in ('2009-12-31','2010-01-29')) or (
                    pid in (null_id,nan_id) and r['date']=='2020-12-31'):
                samples[pid,r['date']]=deepcopy(r)
        return original(packet)

    api.engine.prepare=trace
    try:rows=supply.calculate(bound)
    finally:api.engine.prepare=original
    indexed={(r['source_id'],r['native_security_id'],r['period_id'],r['component_id']):r for r in rows}
    scope={(src,pid,x['period_id'],'raw')for x in api.readset['samples']for pid in x['native_ids']for src in api.readset['first_sources']}
    extra=api.readset['extra_regression']
    scope.update((src,extra['native_id'],extra['period_id'],'raw')for src in extra['source_ids'])
    state_counts=Counter(r['state'] for r in rows)
    check('four_anchors_full_987_and_15_natives',len(rows)==len(indexed)==len(scope)==987 and indexed.keys()==scope and len({x[1]for x in scope})==15)
    check('artificial_origin_and_actual_null_all_rows',all(r['origin']==r['factor_input_origin']=='ARTIFICIAL_NATIVE_SHAPE' and r['actual_published_at'] is None and r['actual_available_at'] is None for r in rows))
    check('all_states_kind_anchor_clock',{'FINITE','HELD','SOURCE_NULL'}<=set(state_counts) and all(
        r['raw_kind']=='float64' and (type(r['raw_value'])is float if r['state']=='FINITE'else r['raw_value']is None)
        and api.mod.aware(r['signal_available_at'])==api.mod.aware(api.schedule[r['period_id']]['score_at'])
        and (r['latest_input_available_at'] is None or api.mod.aware(r['latest_input_available_at'])<=api.mod.aware(r['signal_available_at'])) for r in rows),dict(state_counts))
    check('one_prepared_context_per_native_shared_between_anchors',len(preparations)==15 and len({x[0]for x in preparations})==15 and
          all(x[1]==len(refs['sessions']) and x[1]<=7400 for x in preparations)and sum(x[1]for x in preparations)<=111000,preparations)

    def out(source,pid,period):return indexed[source,pid,period,'raw']
    def loc(r,field):return f"SYNTHETIC_A61:P:{r['source_row_group']}:{r['source_row_offset']}:{r['source_row_id']}:{field}"
    nominal=out('OSAP:2026.10:Price',early,'201001')
    early_obs=synthetic[early,api.schedule['201001']['observation_endpoint']]
    check('maximum_load_true_does_not_admit_earlier_anchor',
          early_obs['assumed_ready_by_request'] and nominal['state']=='HELD' and nominal['raw_value'] is None and
          nominal.get('rejected_future_dependency_clock')==early_obs['assumed_available_at'].isoformat(),nominal.get('reason'))
    empty=samples[early,'2009-12-31']
    check('missing_grid_has_no_fabricated_physical_locator', not empty['present'] and empty['locator']==f'SYNTHETIC_A61:ABSENT:{early}:2009-12-31' and
          empty['assumed_available_at'] is None and all(v is None for v in empty['values'].values()))
    check('zero_volume_is_observed_and_has_good_domain',any(r['volume']==0 and r['volume_domain_ready'] is True and r['volume_purpose_quality_ready'] for r in synthetic.values()))
    snap_null=samples[null_id,'2020-12-31'];snap_nan=samples[nan_id,'2020-12-31']
    good=out('OSAP:2026.10:High52',null_id,'202012')
    bad=out('OSAP:2026.10:High52',nan_id,'202012')
    check('High52_literal_and_source_vs_NaN',good['state']=='FINITE' and good['raw_value']==float(F(5,8)) and
          good['unit_basis']=='DIMENSIONLESS_PRICE_RATIO' and bad['state']=='HELD' and
          'close' in snap_null['observed_null'] and 'close' not in snap_nan['observed_null'],
          {'valid':good['raw_value'],'unknown_state':bad['state'],'good_details':good.get('details')})
    q=out('OSAP:2026.10:Price',null_id,'202012')
    target=synthetic[null_id,'2020-12-31']
    check('physical_locator_roundtrips_nominal_endpoint_role',q['dependency_locators']==[loc(target,'closeunadj')] and
          q['raw_value']==math.log(target['closeunadj']))

    dates=[c['date'] for c in refs['sessions']]
    dates_dec=[d for d in dates if d.startswith('2020-12') and d!=masked]
    returns=[float(F(synthetic[null_id,d]['closeadj'])/F(synthetic[null_id,dates[dates.index(d)-1]]['closeadj']))-1
             for d in dates_dec]
    rfmax=out('JKP153:rmax1_21d',null_id,'202012')
    check('RF_mask_role_and_independent_RMAX',
          rfmax['raw_value']==max(returns) and rfmax['selected_rows']==len(returns)
          and any(x['date']==masked and 'MASK_FALSE'in x['reason'] for x in rfmax['excluded'])
          and rfmax['research_use_not_before']==api.schedule['202012']['score_at'],rfmax.get('reason'))
    # C58 role arithmetic with different literal percent. Inspect the actual
    # prepared reference method after setting its real calculation clock.
    refs_copy=deepcopy(refs)
    near=api.schedule['202012']
    probe_pid='SHARADAR:'+str(null_id)
    _,_,parts=supply._parts
    raw_rows=[]
    for c in refs['sessions']:
        d=day(c['date'])
        row=parts[null_id].get(d)
        if row is None:
            row=dict(origin=api.origin,security_id=probe_pid,date=c['date'],present=False,
                values=dict.fromkeys(FIELDS),quality=dict.fromkeys(FIELDS,False),observed_null=[],field_issue_mask=0,
                assumed_available_at=None,actual_published_at=None,actual_available_at=None,
                locator=f'SYNTHETIC_A61:ABSENT:{null_id}:{c["date"]}')
        raw_rows.append(row)
    prepared=api.engine.prepare(dict(origin=api.origin,snapshot=api.provenance+'STOCKS',calendar_id=api.provenance+'XNAS',
                ids=[probe_pid],sessions=refs_copy['sessions'],rows=raw_rows,units=api.mod.FIELDS,reference=refs_copy['references']))
    qc=dict(near,output_ids=[probe_pid])
    api.engine.calculate(prepared,api.engine.bind(prepared,[qc],['JKP153:rmax1_21d']))
    rf_proxy=prepared._rf.rf_daily_proxy('2020-12-15')
    check('RF_monthly_percent_conversion_native_clock',rf_proxy==float(F(63,100))/100/21 and F(63,100)/2100==F(3,10000))
    t=extra['native_id']
    long=out('OSAP:2026.10:MomSeason16YrPlus',t,'202012')
    ends={}
    for d in dates:
        if day(d)<=api.end:ends[d[:7]]=d
    anchor=2020*12+11
    def label(i):
        y,m=divmod(i,12)
        return f'{y:04d}-{m+1:02d}'
    series=[]
    for lag in range(191,240,12):
        top=synthetic[t,ends[label(anchor-lag)]]['closeadj']
        bot=synthetic[t,ends[label(anchor-lag-1)]]['closeadj']
        series.append(float(F(top)/F(bot))-1.0)
    expected_long=float(sum(map(F,series)))/5
    check('long_five_annual_lags_exact_and_extra11_only',
          long['raw_value']==expected_long and sum(r['state']=='FINITE' for r in rows if r['native_security_id']==t)==11 and
          sum(r['native_security_id']==t for r in rows)==11,{'expected':expected_long,'actual':long['raw_value']})

    def col(tab,k,x):
        i=tab.schema.get_field_index(k)
        return tab.set_column(i,k,pa.array(x,type=tab.schema.field(k).type))
    ready=table['assumed_ready_by_request'].to_pylist();ready[0]=not ready[0]
    rejects('max_load_flag_drift_rejected',lambda:api.prepare(col(table,'assumed_ready_by_request',ready),ledger,refs),'A61_MAX_LOAD_TIMING_FLAG_DRIFT')
    qual=table['high_purpose_quality_ready'].to_pylist();qual[0]=not qual[0]
    rejects('role_quality_flag_drift_rejected',lambda:api.prepare(col(table,'high_purpose_quality_ready',qual),ledger,refs),'A61_LEAF_MASK_OR_DOMAIN_DRIFT')
    ident=table['source_row_id'].to_pylist();ident[0]=-1
    rejects('physical_row_id_mismatch_rejected',lambda:api.prepare(col(table,'source_row_id',ident),ledger,refs),'A61_EXACT_UNIQUE_PHYSICAL_LOCATOR')
    wrong=deepcopy(refs);wrong['references']['rf']['unit']='DECIMAL_PER_MONTH'
    # Reference schema of the synthetic lane is checked when building its calculation context.
    rejects('RF_wrong_unit_refused_by_actual_calculate',lambda: (lambda a:a.calculate(a.describe()))(api.prepare(table,ledger,wrong)),'MONTHLY_PERCENT')
    rejects('manifest_scope_hash_substitution',lambda:supply.calculate(dict(bound,scope_sha256='x')),'EXACT_BOUND_NATIVE_SUPPLY_MANIFEST')
    rejects('manifest_origin_swap',lambda:supply.calculate(dict(bound,origin=s.REAL)),'EXACT_BOUND_NATIVE_SUPPLY_MANIFEST')
    prior_k=api.catalog['OSAP:2026.10:Price']['source_version']
    api.catalog['OSAP:2026.10:Price']['source_version']='C64_ARTIFICIAL_DRIFT'
    try:rejects('source_version_change_rejected',lambda:supply.calculate(bound),'A60_OUTPUT_SCOPE_OR_SOURCE_VERSION_DRIFT')
    finally:api.catalog['OSAP:2026.10:Price']['source_version']=prior_k
    rec=parts[null_id][day('2020-12-31')]
    orig=rec['values']['closeadj'];rec['values']['closeadj']=99999.
    try:rejects('prepared_groups_tamper_rejected',lambda:supply.calculate(bound),'EXACT_BOUND_NATIVE_SUPPLY_MANIFEST')
    finally:rec['values']['closeadj']=orig

    rejects('fixture_cannot_claim_real_completion',lambda:api.prepare(table,ledger,refs,completion={},expected_run_id='a'*32),'FIXTURE_CANNOT_USE_REAL_COMPLETION')
    real=s.Pilot(s.REAL)
    check('real_and_fixture_kernel_origins_distinct',real.mod.NATIVE_ORIGIN==s.REAL and api.mod.NATIVE_ORIGIN==s.FIXTURE)
    rejects('unadopted_real_gate_precedes_payload_parsing',lambda:real.prepare(None,None,None),'REAL_PRODUCER_LIFECYCLE_ADOPTION_PENDING')
    digest='f'*64;readset='e'*64;projection='d'*64
    receipt_ledger={'run_id':'9'*32,'complete':True,'counts':{'selected':table.num_rows}}
    completed=dict(run_id=receipt_ledger['run_id'],state='EXHAUSTED_SUCCESS',producer_manifest_sha256=digest,
                   readset_sha256=readset,projection_sha256=projection,ledger_sha256=api.mod.hash_object(receipt_ledger))
    s.verify_completion(receipt_ledger,completed,digest,readset,projection,api.mod.hash_object,expected_run_id=receipt_ledger['run_id'])
    check('completed_pair_exact_artificial_tokens',True)
    rejects('old_ledger_receipt_pair_new_run_id_refused',
        lambda:s.verify_completion(receipt_ledger,completed,digest,readset,projection,api.mod.hash_object,expected_run_id='8'*32),'A61_CURRENT_RUN_ID_DRIFT')
    rejects('receipt_projection_pin_substitution_refused',
        lambda:s.verify_completion(receipt_ledger,completed,digest,readset,'c'*64,api.mod.hash_object,expected_run_id=receipt_ledger['run_id']),'A61_FRESH_RUN_COMPLETION_BINDING')

    upper=calendar(api,dense=True)
    assert 4096<len(upper)<7400
    maximal=calendar(api,dense=True,extra=7400-len(upper))
    check('exact_7400_artificial_calendar_construction',len(maximal)==7400)
    p0,t0=api.readset['samples'][-1]['native_ids'][0],api.schedule['202512']
    stid=f'SHARADAR:{p0}'
    stress_rows=[]
    for i,c in enumerate(maximal):
        v=80.0 + i/16
        stress_rows.append(dict(origin=s.FIXTURE,security_id=stid,date=c['date'],present=True,
          values=dict(high=v+3,low=v-3,close=v,closeadj=v+5,closeunadj=v*2,volume=500.0),
          quality=dict.fromkeys(FIELDS,True),observed_null=[],field_issue_mask=0,assumed_available_at=c['input_ready_at'],
          actual_published_at=None,actual_available_at=None,locator=f'SYNTHETIC_A61:P:0:{i}:{i}'))
    big=dict(origin=s.FIXTURE,snapshot=api.provenance+'STOCKS',calendar_id=api.provenance+'XNAS',ids=[stid],
       sessions=maximal,rows=stress_rows,units=api.mod.FIELDS,reference=api.reference_dto([],[]))
    big_context=api.engine.prepare(big)
    result=api.engine.calculate(big_context,api.engine.bind(big_context,[dict(t0,output_ids=[stid])],['OSAP:2026.10:Price']))[0]
    check('7400_sessions_single_security_actual_calculation',result['state']=='FINITE' and result['raw_value']==
          math.log(next(r['values']['closeunadj']for r in stress_rows if r['date']==t0['observation_endpoint'])))
    over=dict(refs,sessions=maximal+[dict()])
    rejects('7401_sessions_rejected_before_axis',lambda:api.prepare(table,ledger,over),'A60_SESSION_GRID_BUDGET')
    check('111000_row_limit_matches_15x7400',s.MAX_SELECTED==15*7400)
    DETAIL.update(states=dict(state_counts),keys=len(indexed),selected_natives=len(api.selected),artificial_arrow_rows=table.num_rows,
      peak_prepared_cells_in_main=max(x[1]for x in preparations),total_prepared_cells_in_main=sum(x[1]for x in preparations),single_native_stress_sessions=len(maximal),
      no_adoption_pin_in_real='active_real_projection_adoption' not in real.buffers,
      real_prices_reference_bodies=0,old_answers=0,labels=0,effects=0)


if __name__=='__main__':
    started=time.monotonic()
    print(json.dumps({'stage':'START','pid':os.getpid()}),flush=True)
    try:verify()
    except Exception:DETAIL['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failures=[x['name']for x in CHECKS if not x['passed']]
    code=2 if failures or 'exception'in DETAIL or rss>1024**3 else 0
    summary=dict(status='ISSUES' if code else 'PASS_ARTIFICIAL_NATIVE_SHAPE_ONLY',native_exit=code,pid=os.getpid(),
      checks=len(CHECKS),failures=failures,rss_peak_bytes=rss,elapsed_s=time.monotonic()-started,control_bytes=TOTAL,details=DETAIL)
    for name,value in [('result',summary),('checks',CHECKS),('read_ledger',{'opens':dict(READS),'control_bytes':TOTAL})]:
        with (H/(os.getenv('C64_ATTEMPT','')+name+'.json')).open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2,default=str)
    print(json.dumps(summary,ensure_ascii=False),flush=True)
    sys.exit(code)
