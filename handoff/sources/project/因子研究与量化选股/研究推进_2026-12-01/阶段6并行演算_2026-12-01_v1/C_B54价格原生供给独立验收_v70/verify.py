"""Independent, generated observations for frozen B54. No real data reads."""
from collections import Counter
from copy import deepcopy
from datetime import date,datetime,time,timedelta,timezone
from fractions import Fraction as F
from hashlib import sha256
from importlib import util
import json
import math
import os
from pathlib import Path
import resource
import sys
from time import monotonic
import traceback
from types import FunctionType,SimpleNamespace

import pyarrow as pa

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
PROJECT = NUM.parents[1]
B = NUM/'B_PRICE265原生供给与open读集_v54'
B54_PIN = 'a161bc3c54270aeab1007123e9e8725591d4d61262c038567d4a6b44b563bddb'
MANIFESTS = {NUM/folder/'delivery_manifest.json' for folder in (
    'A_PRICE265跨日期人工供给_v62','B_正式供给采用与参考准备_v52','C_REAL价格265共享接入_v44',
    'C_有限窗口135共享上下文_v39','C_蜡烛61共享上下文_v41','B_递归77共享上下文_v28',
    'B_最终计算组合入口候选_v46','B_正式范围八类最小适配审计_v47','D_REAL统一计算入口_v46',
    'C_横截面时序组合计算_v2')}
ALLOWED = MANIFESTS|{B/k for k in ('delivery_manifest.json','price_native.py','open_projection_plan.json','plan_open.py')}
ALLOWED.add(NUM/'A_PRICE265跨日期人工供给_v62/scoped.py')
CHECKS, READS, DETAILS = {}, [], {}
USED = 0
EARLY,LATE='2017-12-28','2018-05-24'
HIK='TALIB::CDLHIKKAKE'
KMID='QLIB::KMID'
MOM='TALIB::MOM'
RSI,STC='TALIB::RSI','TALIB::STC'


def audit(event,args):
    global USED
    if event not in ('open','ctypes.dlopen') or not isinstance(args[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT) or p.is_relative_to(HERE) or not p.is_file():return
    forbidden=p.suffix in {'.parquet','.npz','.zip','.gz','.pyc'} or any(term in p.name for term in (
        'dependency_windows','artificial_outputs','incident','native_test_result','native_test_attempt'))
    if p not in ALLOWED or forbidden:
        raise ValueError(f'C70_UNLISTED_PUBLIC_READ:{p}')
    n=p.stat().st_size
    if USED+n>64*2**20:
        raise ValueError('C70_PUBLIC_BYTES')
    USED+=n
    READS.append(dict(path=str(p),bytes=n,event=event))


def mark(name,condition,evidence=None):
    CHECKS[name]=dict(ok=bool(condition),evidence=evidence)


def rejects(name,callback,token):
    try:callback()
    except ValueError as e:mark(name,token in str(e),str(e))
    except Exception as e:mark(name,False,f'{type(e).__name__}: {e}')
    else:mark(name,False,'accepted')


def digest(raw):return sha256(raw).hexdigest()


def boot():
    sys.addaudithook(audit)
    b=(B/'delivery_manifest.json').read_bytes()
    assert digest(b)==B54_PIN
    files={x['relative_path']:x for x in json.loads(b)['files']}
    mark('frozen_B54_11_members_stat',len(files)==11 and all(
        (B/name).stat().st_size==x['bytes'] for name,x in files.items()))
    def read(name):
        r=(B/name).read_bytes()
        assert (len(r),digest(r))==(files[name]['bytes'],files[name]['sha256']),name
        return r
    path=B/'price_native.py'
    r=read(path.name)
    read('plan_open.py')
    data=read('open_projection_plan.json')
    spec=util.spec_from_file_location('c70_b54',path)
    m=util.module_from_spec(spec)
    sys.modules[spec.name]=m
    exec(compile(r,str(path),'exec'),vars(m))
    return m,json.loads(data),digest(r),digest(data)


def clock(d):
    return datetime.combine(d,time(19),timezone.utc).isoformat()


def axis(begin,end):
    d,stop=map(date.fromisoformat,(begin,end))
    dates=[]
    while d<=stop:
        if d.weekday()<5:dates.append(d)
        d+=timedelta(days=1)
    while d.weekday()>=5:d+=timedelta(days=1)
    return [dict(date=a.isoformat(),close_at=clock(a),ready_at=clock(b)) for a,b in zip(dates,dates[1:]+[d])]


def observation(m,pid,c,v,i,*,origin=None):
    px=dict(close=v,high=v+2.5,low=v-2.125,closeadj=v*1.25,closeunadj=v*2,volume=float((i%9)*37))
    ordinal=pid*1000+i
    return dict(origin=origin or m.FIXTURE,security_id=f'SHARADAR:{pid}',date=c['date'],present=True,
        actual_published_at=None,actual_available_at=None,assumed_available_at=c['ready_at'],
        values=px,quality=dict.fromkeys(px,True),observed_null=[],field_issue_mask=0,
        locator=f'SYNTHETIC_A61:P:11:{i}:{ordinal}')


def narrow(m,values):
    return pa.Table.from_pylist([dict(permaticker=pid,date=d,source_row_id=o,open=v)
        for (pid,d,o),v in values.items()],schema=pa.schema(list(m.OPEN_SCHEMA.items())))


def scope(pid,cal,*ds):
    lookup={c['date']:c for c in cal}
    return [dict(period_id=d,observation_endpoint=d,signal_at=lookup[d]['ready_at'],output_ids=[f'SHARADAR:{pid}'])
        for d in ds]


def prov(m,initial=None):
    return dict(origin=m.FIXTURE,snapshot='B54_FIXTURE_C70_GENERATED',calendar_id='B54_FIXTURE_C70_WEEKDAYS',
                open_projection_sha=initial or '1'*64,base_supply_sha='2'*64)


def fixture(m,pid,last='2018-06-01',*,mode='normal'):
    cal=axis('2017-08-14',last) if mode!='stc' else axis('1997-12-31','1998-05-13')
    obs,opens={},{}
    t=next((i for i,c in enumerate(cal) if c['date']==LATE),None)
    shapes=[(49,65,45,51),(50,61,47,52),(51,59,46,49),(53,67,48,63)]
    for i,c in enumerate(cal):
        d=date.fromisoformat(c['date'])
        v=61+i/8 if mode=='stc' else 53+i/16+((i*i*7+5*i)%41)/32
        r=observation(m,pid,c,v,i)
        o=v+(i%7-3)/8
        if t is not None and t-3<=i<=t:
            o,h,l,v=shapes[i-(t-3)]
            r['values'].update(high=float(h),low=float(l),close=float(v),closeadj=v*1.25,closeunadj=v*2.)
        if mode=='extreme_future' and c['date'] > LATE:
            r['values']={k:v*512 for k,v in r['values'].items()}
            o*=512
        ordinal=int(r['locator'].split(':')[-1])
        obs[d]=r
        if mode!='truncate_open' or c['date']<=LATE:
            opens[pid,d,ordinal]=float(o)
    return cal,obs,opens


def plan_review(m,plan,api):
    manifest=m.plan_scope(api)
    counts=manifest['keys']
    scope=plan['scope']
    assigned={}
    for r in scope:
        for s in r['output_ids']:
            i=int(s.split(':')[1])
            assigned[i]=max(assigned.get(i,''),r['observation_endpoint'])
    ranges={int(pid):rng for pid,rng in plan['source_input_ranges'].items()}
    parts=plan['files']
    groups=[g for f in parts for g in f['row_groups']]
    chunks=[c for g in groups for c in g['chunks']]
    bounds_ok=all(date.fromisoformat(lo)<=date.fromisoformat(hi)<=date.fromisoformat(assigned[i])
                  for i,(lo,hi) in ranges.items())
    mark('exact_four_anchors_14_native_16_points_5056_keys',len(scope)==4 and len(assigned)==len(ranges)==14 and
         len(set(map(tuple,counts)))==len(counts)==5056 and sum(len(r['output_ids']) for r in scope)==16
         and set(assigned)==set(ranges)==set(plan['native_ids']) and 197642 not in assigned and bounds_ok,
         {str(p):{'last_assigned':v,'open_end':ranges[p][1]} for p,v in assigned.items()})
    mark('plan_14_files_160rg_640_chunks_and_totals',len(parts)==14 and len(groups)==160 and len(chunks)==640 and
         sum(c['compressed_bytes'] for c in chunks)==plan['compressed_read_bytes']==78581244
         and sum(g['rows'] for g in groups)==plan['physical_decode_rows_upper']==9955100
         and all({c['column'] for c in g['chunks']}==set(m.OPEN_SCHEMA) and
                 g['compressed_bytes']==sum(c['compressed_bytes'] for c in g['chunks']) for g in groups)
         and not plan['future_open_value_reads_authorized'] and plan['original_body_reads']==0)
    mark('plan_truncates_many_native_open_prefixes_before_last_global_anchor',
        sum(hi<max(assigned.values())for lo,hi in ranges.values())>=10,
        {'shorter':sum(hi<max(assigned.values())for lo,hi in ranges.values()),'global_last':max(assigned.values())})
    by_native=m.scheduled_natives(api)
    pid=next(p for p,x in by_native.items() if len(x)==2)
    good=by_native[pid]
    m.assert_real_schedule(by_native,'SHARADAR:'+str(pid),good[::-1])
    mark('plan_exact_paired_schedule_order_independent',True)
    rejects('wrong_real_scope_date',lambda:m.assert_real_schedule(by_native,'SHARADAR:'+str(pid),good[:1]),'REAL_PRICE_PILOT_EXACT')
    bad=deepcopy(good)
    bad[0]['signal_at']='2026-01-10T21:00:00Z'
    rejects('wrong_real_scope_time',lambda:m.assert_real_schedule(by_native,'SHARADAR:'+str(pid),bad),'REAL_PRICE_PILOT_EXACT')


def join_fixture(m,plan,plan_hash):
    # This stand-in is deliberately never usable by the production loader.
    # Invoke the exact frozen join body in an isolated globals dictionary,
    # substituting only the expected B52 binding metadata read.
    bounds=plan['source_input_ranges']
    pid=int(next(k for k,v in bounds.items() if v[1]<'2020-01-01'))
    lo,hi=map(date.fromisoformat,bounds[str(pid)])
    outside=hi+timedelta(days=7)
    groups={pid:{lo:dict(locator='C70:fixture:0:0:2981'),
                 hi:dict(locator='C70:fixture:0:1:2982'),
                 outside:dict(locator='C70:fixture:0:2:2983')}}
    groups_wire={str(n):{d.isoformat():r for d,r in part.items()} for n,part in groups.items()}
    expected_sha=digest(json.dumps(groups_wire,sort_keys=True).encode())
    expected_manifest={'scope':'C70_ARTIFICIAL_JOIN_BINDING_ONLY','declared_natives':len(bounds)}
    complete=dict(manifest=expected_manifest,prepared_fingerprint=expected_sha)
    opened={}
    def fake_manifest(folder,mhash):
        assert folder==m.B52 and mhash==m.B52_SHA
        return {'prepared_binding.json':{'fixture_only':True}}
    def fake_binding(path,pin):
        assert path==m.B52/'prepared_binding.json' and pin['fixture_only']
        opened['synthetic_binding_reads']=opened.get('synthetic_binding_reads',0)+1
        return json.dumps(complete).encode()

    join=FunctionType(m.accepted_real_parts.__code__, dict(vars(m),mf=fake_manifest,read_pin=fake_binding),
                      name='run_frozen_body_with_artificial_binding')
    old=[dict(date=d.isoformat(),close_at=clock(d),input_ready_at=clock(d+timedelta(days=1)))
          for d in (lo,hi,outside)]
    supplies=SimpleNamespace(describe=lambda:dict(expected_manifest),fingerprint=lambda:expected_sha,_parts=(old,{},groups))
    branch=SimpleNamespace(origin=m.REAL)
    ours={(pid,lo,2981):51.0,(pid,hi,2982):None}
    table=narrow(m,ours)
    run_id='e2'*16
    def receipt(tab,**kw):
        schema=pa.schema([(c,typ) for c,typ in m.OPEN_SCHEMA.items()])
        sink=pa.BufferOutputStream()
        with pa.ipc.new_stream(sink,schema) as writer:writer.write_table(tab.cast(schema).combine_chunks())
        r=dict(state='EXHAUSTED_SUCCESS',open_plan_sha256=plan_hash,origin=m.REAL,projection_run_id=run_id,
               b51_projection_run_id='6b9fcf3a7a1c49dd83be12172ccff099',projection_rows=tab.num_rows,
               open_content_sha256=digest(memoryview(sink.getvalue())))
        r.update(kw)
        return r

    def run(tab=table,r=None,provided=supplies,current=run_id):
        return join(branch,provided,tab,receipt(tab) if r is None else r,current_projection_run_id=current)

    rejects('open_real_branch_previous_run_pair_is_not_current',
             lambda:run(current='f4'*16),'OPEN_RECEIPT_EXACT_FRESH_SCOPE')
    rejects('open_real_branch_stale_B51_parent_receipt',
             lambda:run(r=receipt(table,b51_projection_run_id='44'*16)),'OPEN_RECEIPT_EXACT_FRESH_SCOPE')
    rejects('open_real_branch_wrong_plan_receipt',
             lambda:run(r=receipt(table,open_plan_sha256='5'*64)),'OPEN_RECEIPT_EXACT_FRESH_SCOPE')
    rejects('open_real_branch_digest_of_different_arrow_buffer',
             lambda:run(r=receipt(table,open_content_sha256='0'*64)),'EXACT_OPEN_TYPED_CONTENT_DIGEST')
    rejects('open_real_branch_wrong_prepared_snapshot_fingerprint',
             lambda:run(provided=SimpleNamespace(describe=supplies.describe,fingerprint=lambda:'0'*64,_parts=supplies._parts)),
             'EXACT_B52_NORMALIZED_OBSERVATIONS')
    missing=narrow(m,{(pid,lo,2981):51.0})
    rejects('open_real_branch_missing_needed_prefix_key',lambda:run(missing),'OPEN_EXACT_B51_OBSERVED_KEY_MATCH')
    ordinal=narrow(m,{(pid,lo,2981):51.0,(pid,hi,2999):None})
    rejects('open_real_branch_same_native_date_wrong_physical_ordinal',lambda:run(ordinal),'OPEN_EXACT_B51_OBSERVED_KEY_MATCH')
    full=narrow(m,dict(ours,**{})|{(pid,outside,2983):42.0})
    rejects('open_real_branch_extra_future_open_outside_prefix',lambda:run(full),'OPEN_EXACT_B51_OBSERVED_KEY_MATCH')
    duplicate=pa.concat_tables([table,table.slice(0,1)])
    rejects('open_real_branch_duplicate_physical_locator',lambda:run(duplicate),'OPEN_DUPLICATE_NATIVE_DATE_OR_ORDINAL')
    missing_schema=table.drop_columns(['open'])
    rejects('open_narrow_requires_float64_and_exact_columns',lambda:m.open_index(missing_schema,{pid}),'EXACT_NARROW_OPEN_SCHEMA')
    chunked=pa.concat_tables([table.slice(0,1),table.slice(1,1)])
    mark('open_canonical_digest_independent_of_arrow_chunk_layout',m.open_content_sha(chunked)==receipt(table)['open_content_sha256'])
    try:
        c,occ,lookup,provenance=run(chunked)
    except Exception as e:
        failures=traceback.format_exc().strip().splitlines()[-6:]
        mark('real_join_code_with_artificial_exact_prefix_reaches_success',False,
              dict(exception=f'{type(e).__name__}: {e}',traceback_tail=failures,
                   allowed_open_keys=2,base_observed_keys=3,expected_prefix_end=hi.isoformat(),
                   extra_B51_lookalike_date=outside.isoformat(),isolated_synthetic_binding=True,metadata_symbol_reads=opened))
    else:
        mark('real_join_code_with_artificial_exact_prefix_reaches_success',set(lookup)==set(ours) and len(c)==3
             and set(occ[pid])=={lo,hi} and outside not in occ[pid] and provenance['base_supply_sha']==expected_sha)


def keyed(rows):
    return {(r['source_id'],r['period_id'],r['security_id'],r['component_id']):r for r in rows}


def stable(rows):
    out={}
    for k,r in keyed(rows).items():
        v={f:z for f,z in r.items() if f not in {'input_hash','seed_identity_sha256'}}
        if isinstance(v.get('seed_identity'),dict):
            v['seed_identity']={f:z for f,z in v['seed_identity'].items() if f!='snapshot'}
        out[k]=v
    return out


def native_calls(m,api):
    pid=901131
    cal,obs,op=fixture(m,pid)
    ip=narrow(m,op)
    show=m.open_index(ip,{pid})
    preparation=api.prepare(pid,cal,obs,show,provenance=prov(m,m.open_content_sha(ip)))
    qs=scope(pid,cal,EARLY,LATE)
    rows=api.calculate(preparation,qs)
    expected={(sid,q['period_id'],q['output_ids'][0],c) for q in qs for sid,rec in api.engine.catalog.items()
              for c in rec['components']}
    idx=keyed(rows)
    mark('fully_calculated_265_sources_316_components_632_exact_keys',
         len(rows)==len(idx)==len(expected)==632 and idx.keys()==expected)
    times={f"B54_FIXTURE:P:{':'.join(r['locator'].split(':')[-3:])}:{f}":(r['assumed_available_at'],r['date'])
           for r in obs.values() for f in api.units}
    issues=[]
    for r in rows:
        case=api.engine.catalog[r['source_id']]
        kind=case['raw_kind_contract']
        if isinstance(kind,dict):kind=kind[r['component_id']]
        if kind=='float':kind='float64'
        refs=r.get('dependency_locators',[])
        dates_ok=all(x in times and times[x][1]<=r['period_id'] for x in refs)
        latest=max((times[x][0] for x in refs),default=None) if dates_ok else False
        if not (r['origin']==m.FIXTURE and r['native_security_id']==pid and r['security_id']==f'SHARADAR:{pid}'
                and r['actual_published_at'] is None and r['actual_available_at'] is None and r['score'] is None
                and r['availability_model_id']==m.MODEL and r['scalar_kind']==kind and dates_ok and
                r['latest_input_available_at']==latest and (latest is None or latest<=r['signal_available_at']) and
                r['project_version']==case['effective_project_version'] and r['source_version']==case['source_version']
                and r['parameters']==case['parameters'] and (r['raw'] is None if r['status']!='FINITE'
                   else type(r['raw']) is (int if kind=='integer' else float))):
            issues.append({'key':[r['source_id'],r['period_id'],r['component_id']],'status':r['status']})
    counts=Counter(r['status'] for r in rows)
    mark('all_632_source_version_type_original_clock_locator_and_origin',not issues,
         {'bad_count':len(issues),'sample':issues[:8],'states':dict(counts)})

    def scalar(s,d=LATE):
        matching=[r for k,r in idx.items() if k[:2]==(s,d)]
        return matching[0] if len(matching)==1 else None
    late_date=date.fromisoformat(LATE)
    chrono=list(obs)
    at=chrono.index(late_date)
    o=op[pid,late_date,int(obs[late_date]['locator'].rsplit(':',1)[1])]
    c=F(obs[late_date]['values']['close'])
    prev=F(obs[chrono[at-10]]['values']['close'])
    mark('independent_MOM10_and_KMID_numerical_with_separate_physical_roles',
         scalar(MOM)['raw']==float(c-prev) and scalar(KMID)['raw']==float((c-F(o))/F(o)),
         [scalar(MOM)['raw'],scalar(KMID)['raw']])
    mark('original_seed_before_declared_2018_and_missing_1997_prefix',
         scalar(RSI,EARLY)['reason_codes']==['BEFORE_REGISTERED_SEED'] and
         scalar(RSI)['seed_identity']['seed_date']=='2018-01-02' and
         scalar(RSI)['status']=='FINITE' and scalar(STC)['reason_codes']==['DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX'])
    setup=chrono[at-1].isoformat()
    cand=api.calculate(preparation,scope(pid,cal,setup,LATE),[HIK])
    mark('Hikkake_setup_100_then_actual_confirmation_200',[(r['raw'],r['scalar_kind']) for r in cand]==[(100,'integer'),(200,'integer')]
         and all(r['latest_input_available_at']==r['signal_available_at'] for r in cand),
         [{'period':r['period_id'],'value':r['raw'],'clock':r['latest_input_available_at']} for r in cand])
    faulty=deepcopy(obs)
    faulty[late_date]['assumed_available_at']='2018-05-28T19:00:00+00:00'
    temp=api.prepare(pid,cal,faulty,show,provenance=prov(m))
    ca=api.calculate(temp,scope(pid,cal,setup,LATE),[HIK])
    mark('late_confirmation_bar_cannot_release_shape',
         ca[0]['raw']==100 and ca[1]['raw'] is None and ca[1]['status']=='HELD',ca[1]['reason_codes'])

    selectors=[MOM,KMID,HIK,STC,RSI,'TALIB::BBANDS','FORMULAIC101:101']
    subset=[r for r in rows if r['source_id'] in selectors]
    other=api.calculate(preparation,qs[::-1],selectors[::-1])
    blocked=[r for q in qs for s in selectors for r in api.calculate(preparation,[q],[s])]
    mark('native_prices_reorder_and_chunk_preserve_math_metadata',len(subset)==len(other)==len(blocked)
         and keyed(subset)==keyed(other)==keyed(blocked),{'keys':len(subset)})
    longer,late_rows,late_open=fixture(m,pid,last='2018-06-26',mode='extreme_future')
    extend=api.prepare(pid,longer,late_rows,late_open,provenance=prov(m,'3'*64))
    mark('native_future_append_does_not_change_earlier_observation_values_clocks_or_locators',
         extend.input_hash!=preparation.input_hash and stable(api.calculate(extend,qs,selectors))==stable(subset))
    cut={k:v for k,v in op.items() if k[1]<=late_date}
    trimmed=api.prepare(pid,cal,obs,cut,provenance=prov(m,'a'*64))
    mark('only_operations_needed_prefix_open_does_not_require_future_open_at_native_kernel',
         len(cut)<len(op) and stable(api.calculate(trimmed,qs,selectors))==stable(subset),
         {'expected_prefix':len(cut),'base_observations':len(op)})
    previous=api.engine.bind(preparation,qs,[MOM])
    rejects('bound_scope_cannot_swap_open_snapshot',lambda:api.engine.calculate(trimmed,previous),'Scope binding')
    extra=op|{(pid,late_date,999):61.0}
    rejects('low_level_open_wrong_ordinal_has_no_silent_fallback',
            lambda:api.prepare(pid,cal,obs,extra,provenance=prov(m)),'OPEN_FROM_DIFFERENT_NATIVE_DATE_OR_ORDINAL')

    last_key=(pid,late_date,int(obs[late_date]['locator'].rsplit(':',1)[1]))
    baseline_no_open=scalar(MOM)
    state_cases=[
        ('missing',None,None,'UNKNOWN','HELD'),
        ('arrow_NULL',None,0,'SOURCE_NULL','SOURCE_NULL'),
        ('NaN',float('nan'),0,'KNOWN_INVALID','SOURCE_NULL'),
        ('bit0',o,1,'KNOWN_INVALID','SOURCE_NULL'),
        ('bit7',o,128,'KNOWN_INVALID','SOURCE_NULL'),
        ('bit8',o,256,'KNOWN_INVALID','SOURCE_NULL'),
        ('bit9',o,512,'KNOWN_INVALID','SOURCE_NULL'),
        ('zero',0.,0,'KNOWN_INVALID','SOURCE_NULL'),
    ]
    for name,value,mask,cell_state,raw_state in state_cases:
        obs2=deepcopy(obs)
        r=obs2[late_date]
        cut={k:v for k,v in op.items() if k!=last_key}
        if mask is not None:
            cut[last_key]=value
            r['field_issue_mask']=mask
            if mask in (256,512):
                r['quality']=dict.fromkeys(r['quality'],False)
            elif mask==128:
                r['quality'].update(high=False,low=False)
        typed=narrow(m,cut)
        p2=api.prepare(pid,cal,obs2,m.open_index(typed,{pid}),provenance=prov(m,m.open_content_sha(typed)))
        leaf=p2.context.rows[f'SHARADAR:{pid}',at]['fields']['open']
        result={x['source_id']:x for x in api.calculate(p2,[qs[1]],[KMID,MOM])}
        other_fields_unchanged=(
            stable([result[MOM]])==stable([baseline_no_open]) if mask not in (256,512)
            else result[MOM]['status']=='SOURCE_NULL' and result[MOM]['raw'] is None)
        mark('open_state_and_role_locality_'+name,leaf['value'] is None and leaf['state']==cell_state and
             result[KMID]['status']==raw_state and result[KMID]['raw'] is None and other_fields_unchanged,
             dict(cell=leaf['state'],KMID=result[KMID]['status'],MOM=result[MOM]['status'],locator=leaf['locator']))
    no_b51=dict(obs)
    no_b51.pop(late_date)
    absent=api.prepare(pid,cal,no_b51,{k:v for k,v in op.items() if k!=last_key},provenance=prov(m))
    missing_row=absent.context.rows[f'SHARADAR:{pid}',at]
    mark('logical_absence_is_not_an_observed_open_NULL_and_cannot_fabricate_ordinal',
         missing_row['observed'] is False and all(x['state']=='SOURCE_NULL' and
             x['locator'].startswith('B54_FIXTURE:ABSENT:') for x in missing_row['fields'].values()))
    zero=next(r for r in preparation.context.rows.values() if r['fields']['volume']['value']==0.0)
    mark('legitimate_zero_volume_remains_valid',zero['fields']['volume']['state']=='VALID')
    invalid=deepcopy(obs)
    invalid[late_date]['assumed_available_at']=cal[at]['close_at']
    rejects('observed_timestamp_cannot_precede_next_model_close',
         lambda:api.prepare(pid,cal,invalid,op,provenance=prov(m)),'NATIVE_ASSUMED_CLOCK_PRECEDES_SESSION_MODEL')
    real_tagged=deepcopy(obs)
    real_tagged[late_date]['origin']=m.REAL
    rejects('fixture_adapter_rejects_untrusted_real_row',
         lambda:api.prepare(pid,cal,real_tagged,op,provenance=prov(m)),'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
    rejects('native_artificial_adapter_rejects_real_provenance',
         lambda:api.prepare(pid,cal,obs,op,provenance=dict(prov(m),origin=m.REAL)),'EXACT_NATIVE_SUPPLY_PROVENANCE')
    other=m.NativeAPI(m.REAL,on_public_pins=lambda p:ALLOWED.update(p))
    rejects('real_native_API_does_not_accept_artificial_provenance',
         lambda:other.prepare(pid,cal,obs,op,provenance=prov(m)),'EXACT_NATIVE_SUPPLY_PROVENANCE')
    real_prov=dict(prov(m),origin=m.REAL,snapshot='B54_REAL_SYNTHETIC_TEST_ONLY',calendar_id='B54_REAL_SYNTHETIC_TEST_ONLY')
    rejects('real_native_API_does_not_accept_artificial_observations_even_with_real_provenance',
         lambda:other.prepare(pid,cal,obs,op,provenance=real_prov),'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
    sc,so,sp=fixture(m,pid,mode='stc')
    qualified=api.prepare(pid,sc,so,sp,provenance=prov(m))
    result=api.calculate(qualified,scope(pid,sc,'1998-05-08'),[STC])[0]
    mark('registered_1997_STC_affine_positive_prefix_has_exact_zero_and_certificate',result['status']=='FINITE' and
         result['raw']==0.0 and result['seed_identity']['seed_date']=='1997-12-31' and bool(result.get('certificate')),
         dict(value=result['raw'],prefix=result.get('prefix_bars')))
    DETAILS.update(artificial_keys=len(rows),source_count=265,components=316,states=dict(counts),
         endpoint_dates=[EARLY,LATE],artificial_id=pid,real_keys_calculated=0,real_input_value_reads=0,old_outcome_reads=0,
         labels=0,effect_tests=0)
    return rows


def save(name,data):
    with (HERE/(os.environ.get('C70_ATTEMPT','')+name)).open('x') as f:
        json.dump(data,f,indent=2,ensure_ascii=False,allow_nan=False,default=str)


if __name__=='__main__':
    start=monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    problem=None
    try:
        pa.set_cpu_count(2)
        pa.set_io_thread_count(2)
        adapter,plan,code_pin,plan_pin=boot()
        DETAILS.update(adapter_sha256=code_pin,plan_sha256=plan_pin)
        join_fixture(adapter,plan,plan_pin)
        api=adapter.NativeAPI(adapter.FIXTURE,on_public_pins=lambda p:ALLOWED.update(p))
        plan_review(adapter,plan,api)
        save('artificial_rows.json',native_calls(adapter,api))
    except Exception:
        problem=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failed=[n for n,s in CHECKS.items() if not s['ok']]
    code=2 if failed or problem or rss>2**30 else 0
    result=dict(status='ISSUES' if code else 'PASS_ARTIFICIAL_ONLY',pid=os.getpid(),exit=code,checks=len(CHECKS),
                failures=failed,exception=problem,control_bytes=USED,peak_rss_bytes=rss,
                wall_s=monotonic()-start,details=DETAILS)
    save('result.json',result)
    save('checks.json',CHECKS)
    save('read_ledger.json',READS)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
