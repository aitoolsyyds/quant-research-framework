"""Native shape fixtures through the actual A61 leaf projection; no market bytes."""
from calendar import monthrange
from copy import deepcopy
from datetime import date,timedelta,timezone,datetime
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
import time

import pyarrow as pa
from supply import FIXTURE,REAL,FIELDS,MODE,MAX_SELECTED,Pilot,module,source_day,verify_completion

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
runtime=N.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
pin_raw=(H/'bindings.json').read_bytes()
allowed={Path(r['path']) for r in json.loads(pin_raw).values()}
ancestor=next(p for p in allowed if p.name=='public_pins.json')
base_raw=ancestor.read_bytes()
allowed.update(Path(p['path']) for p in json.loads(base_raw).values())
allowed.update({H/'bindings.json',H/'supply.py',H/'kernel_binding.py'})
reads={str(H/'bindings.json'):1,str(ancestor):1}
read_bytes=len(pin_raw)+len(base_raw)
def audit(event,args):
    global read_bytes
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if not p.is_relative_to(BOARD):
        return
    if p.name=='fixture_result.json' and p.parent==H:
        return
    if p not in allowed and not(p.is_relative_to(runtime) and p.suffix in {'.py','.pyc','.so'}):
        raise RuntimeError('NONPUBLIC_PROJECT_OPEN:'+str(p))
    read_bytes+=p.stat().st_size
    if read_bytes>64*2**20:
        raise RuntimeError('CONTROL_BUDGET')
    reads[str(p)]=reads.get(str(p),0)+1
sys.addaudithook(audit)
start=time.monotonic()
api=Pilot(FIXTURE)
proj=module('a61_public_leaf',api.pins['a61_projection.py'],api.buffers['a61_projection.py'])
legacy=module('g2_public_leaf',api.pins['g2_leaf_adapter'],api.buffers['g2_leaf_adapter'])
checks={}
def ck(k,x):
    checks[k]=bool(x)
    if not x:
        raise AssertionError(k)

def drop(k,fun,reason):
    try:
        fun()
    except (ValueError,TypeError) as e:
        ck(k,reason in str(e))
    else:
        raise AssertionError(k)

def at(d):
    return datetime.combine(d,datetime.min.time(),timezone.utc).replace(hour=21)

def calendar():
    months=[(1997+i//12,1+i%12) for i in range(349)]
    dates={date(y,m,monthrange(y,m)[1]) for y,m in months if date(y,m,monthrange(y,m)[1])>=api.start}
    dates={d for d in dates if d<=api.end}
    for s in api.schedule.values():
        d=source_day(s['observation_endpoint'])
        dates={x for x in dates if x.strftime('%Y%m')!=s['period_id']}
        dates.add(d);dates.add(datetime.fromisoformat(s['score_at']).date())
    d=date(2020,12,1)
    while d<=date(2020,12,31):
        if d.weekday()<5:dates.add(d)
        d+=timedelta(days=1)
    dates=sorted(dates)
    return [dict(date=d.isoformat(),close_at=at(d).isoformat(),
                 input_ready_at=at(dates[i+1] if i+1<len(dates) else d+timedelta(days=3)).isoformat())
            for i,d in enumerate(dates)]

def make():
    sessions=calendar()
    close_month={}
    for a,b in zip(sessions,sessions[1:]):
        if a['date'][:7]!=b['date'][:7]:
            close_month[a['date'][:7].replace('-','')]=b['close_at']
    raw=[]
    delay_pid=api.readset['samples'][0]['native_ids'][0]
    null_pid=api.readset['samples'][2]['native_ids'][0]
    nan_pid=api.readset['samples'][2]['native_ids'][1]
    for pid in sorted(api.selected):
        for i,s in enumerate(sessions):
            d=source_day(s['date'])
            if d>api.end:
                continue
            if pid==delay_pid and d.isoformat()=='2009-12-31':
                continue
            v=50.+i*.25+((i%7)-3)*.125+(pid%10)/8
            av=datetime.fromisoformat(s['input_ready_at'])
            if pid==delay_pid and d.isoformat()=='2010-01-29':
                av=datetime(2010,2,2,21,tzinfo=timezone.utc)
            close=v;mask=0
            if d.isoformat()=='2020-12-31' and pid in {null_pid,nan_pid}:
                close=None if pid==null_pid else float('nan')
                mask=8
            volume=0. if i%53==0 else 1_200.0+i
            raw.append(dict(ticker=f'T{pid}',date=d,permaticker=pid,source_row_id=len(raw),
                            field_issue_mask=mask,lastupdated=d,available_at=av,high=v+1.,low=v-1.,
                            close=close,closeadj=v*1.125,closeunadj=v*2,volume=volume))
    types={'ticker':pa.string(),'date':pa.date32(),'permaticker':pa.int64(),'source_row_id':pa.int64(),
           'field_issue_mask':pa.uint16(),'lastupdated':pa.date32(),'available_at':pa.timestamp('ns','UTC'),
           **{f:pa.float64() for f in FIELDS}}
    frame=pa.Table.from_pylist(raw,schema=pa.schema(list(types.items())))
    desc=deepcopy(api.d)
    desc['source']['source_file_id']='SYNTHETIC_A61_FILE'
    desc['source']['source_snapshot_id']='SYNTHETIC_A61_SNAPSHOT'
    desc['source']['source_rows']=len(raw)
    desc['source_row_group_prefix']=[0]
    adapter=object.__new__(legacy.LegacyStocks);adapter.spec=desc
    final=max(datetime.fromisoformat(x['score_at']) for x in api.schedule.values())
    table=proj._purpose_table(adapter,frame,pa.scalar(final,pa.timestamp('ns','UTC')))
    ff=[dict(date=s['date'],state='KNOWN',market_nonmissing=True,locator=f'SYNTHETIC_A61:FF3:{i}',
             assumed_available_at=close_month.get(s['date'][:7].replace('-',''))) for i,s in enumerate(sessions)]
    rf=[dict(month=month,state='VALID',value=Decimal('0.12345678901234567890123456789'),
             assumed_available_at=ready,locator='SYNTHETIC_A61:RF:'+month) for month,ready in close_month.items()]
    refs=dict(fixture_only=True,sessions=sessions,references=api.reference_dto(ff,rf))
    return table,refs,(delay_pid,null_pid,nan_pid)

table,refs,(delay_pid,null_pid,nan_pid)=make()
ledger=dict(complete=True,fixture_only=True,counts=dict(selected=table.num_rows))
supply=api.prepare(table,ledger,refs)
manifest=supply.describe()
out=supply.calculate(manifest)
indexed={(r['source_id'],r['native_security_id'],r['period_id'],r['component_id']):r for r in out}
ck('987_exact_keys_four_anchors_and_15_selected',len(indexed)==len(out)==987 and indexed.keys()==api.requests)
ck('fixture_never_claims_REAL',all(r['origin']==r['factor_input_origin']==FIXTURE for r in out))
ck('actualpub_NULL_and_aware_assumed_at',all(r['actual_published_at'] is None and r['actual_available_at'] is None and
       (r['latest_input_available_at'] is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at'])) for r in out))
ck('real_source_window_null_and_local_held_preserved',{'FINITE','SOURCE_NULL','HELD'}=={r['state'] for r in out})
def row(s,p,t):
    return indexed[s,p,t,'raw']
early=row('OSAP:2026.10:Price',delay_pid,'201001')
ck('max_load_flag_does_not_make_early_score_usable',early['state']=='HELD' and early['raw_value'] is None and early['rejected_future_dependency_clock']=='2010-02-02T21:00:00+00:00')
hi_null=row('OSAP:2026.10:High52',null_pid,'202012')
hi_nan=row('OSAP:2026.10:High52',nan_pid,'202012')
ck('real_typed_NULL_proof_distinct_from_NaN',hi_null['state']=='FINITE' and hi_nan['state']=='HELD' and hi_nan['raw_value'] is None)
ck('confirmed_inputs_preserve_zero_volume',0. in table['volume'].to_pylist())
prc=row('OSAP:2026.10:Price',null_pid,'202012')
ck('physical_locator_and_nominal_role',prc['state']=='FINITE' and prc['dependency_locators'][0].startswith('SYNTHETIC_A61:P:') and prc['dependency_locators'][0].endswith(':closeunadj'))
mo=row('OSAP:2026.10:Mom6m',null_pid,'202012')
ck('derived_month_keeps_original_physical_endpoint_terms',mo['raw_value'] is not None and any(v and all('P:'in s for s in v) for v in mo['physical_month_dependencies'].values()))
ck('A60_extra11_only',len([r for r in out if r['native_security_id']==197642])==11)
ck('RF_path_actual_typed_finite',row('JKP153:rmax1_21d',null_pid,'202012')['state']=='FINITE')
ck('exact_source_output_scope_not_fixed_selectedcells',len({r['signal_available_at'] for r in out})==4 and {r['period_id'] for r in out}==set(api.schedule))
ck('real_plan_budget_not_artificial_4096_cap',MAX_SELECTED==111000 and MAX_SELECTED>15*4096)
for k in ('origin','typed_projection_sha256','scope_sha256','source_contract_sha256','reference_sha256','calculation_code_sha256','read_ledger_sha256'):
    bad=dict(manifest,**{k:'mismatch'})
    drop('manifest_'+k,lambda:supply.calculate(bad),'EXACT_BOUND_NATIVE_SUPPLY_MANIFEST')
orig=api.catalog['OSAP:2026.10:Price']['project_version']
api.catalog['OSAP:2026.10:Price']['project_version']='DRIFT'
drop('live_source_project_mutation',lambda:supply.calculate(manifest),'A60_OUTPUT_SCOPE_OR_SOURCE_VERSION_DRIFT')
api.catalog['OSAP:2026.10:Price']['project_version']=orig
wrong=dict(ledger,complete=False)
drop('partial_projection_ledger',lambda:api.prepare(table,wrong,refs),'COMPLETED_A61_SUPPLY_LEDGER_REQUIRED')
drop('stale_ledger_count',lambda:api.prepare(table,dict(ledger,counts=dict(selected=1)),refs),'COMPLETED_A61_SUPPLY_LEDGER_REQUIRED')
drop('fixture_rejects_real_completion',lambda:api.prepare(table,ledger,refs,completion={}), 'FIXTURE_CANNOT_USE_REAL_COMPLETION')
publication=pa.repeat(pa.scalar(datetime(2020,1,1,tzinfo=timezone.utc),pa.timestamp('ns','UTC')),table.num_rows)
bad=table.set_column(table.schema.get_field_index('published_at'),'published_at',publication)
drop('actual_pub_forbidden',lambda:api.prepare(bad,ledger,refs),'REAL_ACTUAL_PUBLICATION')
b=deepcopy(refs);next(s for s in b['sessions'] if s['date']=='2010-01-29')['input_ready_at']='2010-02-01T20:00:00+00:00'
drop('prior_anchor_clock_not_relabellable',lambda:api.prepare(table,ledger,b),'A60_ANCHOR')
p=table.schema.get_field_index('unit_version')
bad=table.set_column(p,'unit_version',pa.repeat(pa.scalar('WRONG_SIZE_BASIS'),table.num_rows))
drop('wrong_unit_version',lambda:api.prepare(bad,ledger,refs),'A61_PRICE_SHARE')
p=table.schema.get_field_index('source_row_offset')
r=table['source_row_offset'].to_pylist();r[0]=-1
bad=table.set_column(p,'source_row_offset',pa.array(r,pa.int64()))
drop('bad_physical_locator',lambda:api.prepare(bad,ledger,refs),'A61_EXACT_UNIQUE_PHYSICAL_LOCATOR')
# Confirm runtime real-origin adapter is constructible, and REAL consumption
# stays inactive while the fresh-lifecycle upstream candidate is unresolved.
production=Pilot(REAL)
ck('real_origin_kernel_retains_REAL_boundary',production.origin==REAL and production.mod.NATIVE_ORIGIN==REAL)
drop('stale_A61_complete_cannot_release_REAL',lambda:production.prepare(table,ledger,{}),'REAL_PRODUCER_LIFECYCLE_ADOPTION_PENDING')
# Exercise the completion binding itself with abstract tokens. They do not
# activate the REAL lane or claim A63 adoption.
expected_producer='1'*64
plan='2'*64;projection='3'*64
full=dict(run_id='a'*32,complete=True,counts={'selected':3})
seal=dict(run_id=full['run_id'],state='EXHAUSTED_SUCCESS',producer_manifest_sha256=expected_producer,
          readset_sha256=plan,projection_sha256=projection,ledger_sha256=api.mod.hash_object(full))
verify_completion(full,seal,expected_producer,plan,projection,api.mod.hash_object,expected_run_id=full['run_id'])
ck('fresh_token_joint_binding_pass',True)
drop('stale_completed_token_same_count',lambda:verify_completion(dict(full,run_id='b'*32),seal,
     expected_producer,plan,projection,api.mod.hash_object,expected_run_id='b'*32),'FRESH_RUN_COMPLETION_BINDING')
drop('fresh_token_with_partial_ledger',lambda:verify_completion(dict(full,complete=False),seal,
     expected_producer,plan,projection,api.mod.hash_object,expected_run_id=full['run_id']),'FRESH_RUN_COMPLETION_REQUIRED')
drop('fresh_token_but_diff_projection',lambda:verify_completion(full,seal,
     expected_producer,plan,'4'*64,api.mod.hash_object,expected_run_id=full['run_id']),'FRESH_RUN_COMPLETION_BINDING')

drop('old_complete_pair_rejected_for_new_run_id',lambda:verify_completion(full,seal,
     expected_producer,plan,projection,api.mod.hash_object,expected_run_id='b'*32),'CURRENT_RUN_ID_DRIFT')

# A weekday upper-bound calendar exercises the native engine well above 4096
# without supplying any source rows from the actual pilot.
d=api.start
days=[]
while d<=date(2026,1,2):
    if d.weekday()<5 and d!=date(2026,1,1):
        days.append(d)
    d+=timedelta(days=1)
long_sessions=[dict(date=d.isoformat(),close_at=at(d).isoformat(),
                   input_ready_at=at(days[i+1] if i+1<len(days) else date(2026,1,5)).isoformat())
               for i,d in enumerate(days)]
long_rows=[]
native='SHARADAR:107345'
for i,s in enumerate(long_sessions):
    v=64.+i/128.
    long_rows.append(dict(origin=FIXTURE,security_id=native,date=s['date'],
                          present=True,values=dict(high=v+2.,low=v-2.,close=v,closeadj=v,closeunadj=v*2,volume=4096.),
                          quality=dict.fromkeys(FIELDS,True),observed_null=[],field_issue_mask=0,
                          assumed_available_at=s['input_ready_at'],actual_available_at=None,actual_published_at=None,
                          locator=f'SYNTHETIC_A61:P:0:{i}:{i}'))
large=api.engine.prepare(dict(origin=FIXTURE,snapshot='SYNTHETIC_A61_STOCKS',calendar_id='SYNTHETIC_A61_XNAS',
                             ids=[native],sessions=long_sessions,rows=long_rows,units=api.mod.FIELDS,
                             reference=api.reference_dto([],[])))
q=dict(api.schedule['202512'],output_ids=[native])
value=api.engine.calculate(large,api.engine.bind(large,[q],['OSAP:2026.10:Price']))[0]
ck('candidate_single_native_over4096_positive',len(long_sessions)>4096 and value['state']=='FINITE')
stats={state:sum(r['state']==state for r in out) for state in ('FINITE','SOURCE_NULL','HELD')}
res=dict(status='PASS_ARTIFICIAL_NATIVE_SHAPE_ONLY',pid=os.getpid(),checks=checks,exit=0,
         native_selected=len(api.selected),keys=len(out),counts=stats,
         projected_fixture_rows=len(table),projected_fixture_bytes=table.nbytes,fixture_calendar_sessions=len(refs['sessions']),
         a63_candidate_identity=api.pins['a63_manifest'],max_candidate_grid_cells=MAX_SELECTED,synthetic_single_native_stress_sessions=len(long_sessions),explicit_project_control_bytes=read_bytes,project_read_opens=reads,
         peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,elapsed_s=time.monotonic()-start,
         real_projection_opens=0,market_or_reference_body_opens=0,old_results=0,effect_runs=0,argv=sys.argv)
with (H/'fixture_result.json').open('x') as f:
    json.dump(res,f,ensure_ascii=False,indent=2)
print(json.dumps({k:res[k] for k in ('status','pid','keys','counts','projected_fixture_rows','explicit_project_control_bytes','peak_rss_bytes','elapsed_s')}),flush=True)
