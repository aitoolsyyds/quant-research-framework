"""A97 MONTH61 independent-expectation binding. No formula code lives here."""
import ast
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
import time
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A97=NUM/'A_MONTH61余62桶正式排程_v97'
B92=NUM/'B_月度61首波35与44独立预期_v92'
MAN='f49b2918faaa677cdea6329fc1c2408beda7e8ba50f99c10673e76cbce0aa848'
SCHEDULE='d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3'
B92_CODE='24ff21c2754aea1e6cd3ce9f744135f48a7ea680bb956ec4402017e03dd055db'
YEARS=tuple(range(2010,2026))
BUCKETS=tuple(sorted(set(range(64))-{0,8,35,44}))
OVERLAY={(27,2024),(27,2025),(30,2024),(30,2025)}
MIB=2**20
FIXED_TOLERANCE={'abs':1e-12,'rel':1e-10}

def need(ok,reason):
    if not ok:
        raise ValueError(reason)

def pin(path,raw=None):
    path=Path(path)
    raw=path.read_bytes() if raw is None else raw
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())

def get(path,expected):
    path=Path(path)
    need(path==path.resolve() and path.is_file(),'EXACT_CANONICAL_CONTROL')
    raw=path.read_bytes()
    actual=pin(path,raw)
    if isinstance(expected,str):
        need(actual['sha256']==expected,'CONTROL_HASH:'+path.name)
    else:
        need(actual==expected,'CONTROL_PIN:'+path.name)
    return raw

def decode(path,expected):
    return json.loads(get(path,expected))

def canonical(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()

def save(path,obj):
    path=Path(path)
    data=canonical(obj)+b'\n'
    with path.open('xb') as f:
        f.write(data)
    return pin(path,data)

def bootstrap(root,bucket):
    path=B92/'run_wave.py'
    mod=ModuleType('_b101_b92')
    mod.__file__=str(path)
    exec(compile(get(path,B92_CODE),str(path),'exec'),vars(mod))
    mod.H=root
    own,b,f,oracle,bindings=mod.prepare(bucket)
    return mod,own,b,f,oracle,[pin(path),*bindings]

def inventory():
    man=decode(A97/'delivery_manifest.json',MAN)
    by_name={Path(r['path']).name:r for r in man['files']}
    plan_pin=by_name['month61_remaining_schedule.json']
    need(plan_pin['sha256']==SCHEDULE,'A97_SCHEDULE_MANIFEST_DRIFT')
    data=decode(plan_pin['path'],plan_pin)
    need(data['status']=='METADATA_ONLY_NO_RELEASE' and data['original_source_opens']==0 and
         data['prepared_numeric_body_opens']==0 and len(data['source_ids'])==61 and len(set(data['source_ids']))==61,
         'EXACT_A97_METADATA_AND_SOURCE_SCOPE')
    rows={x['bucket']:x for x in data['buckets']}
    need(set(rows)==set(BUCKETS)|{35,44} and len(rows)==len(data['buckets'])
         and {(x['bucket'],x['year']) for x in data['overlay_affected_jobs']}==OVERLAY,'A97_ALL_BUCKETS_AND_OVERLAY_JOBS')
    for bucket,row in rows.items():
        need(row['readset']==by_name[f'bucket_{bucket:02}.json'] and [q['year'] for q in row['year_jobs']]==list(YEARS),
             'A97_EXACT_METADATA_PRODUCT')
    return plan_pin,rows,data['source_ids']

def year_anchors(year,selected,sources,key_wire):
    """Build anchor and key axes from the registered seats, including explicit extras."""
    y=year['year']
    periods=[f'{y}{m:02}' for m in range(1,13)]
    slots=year['picks']
    clock=year['reference_monthly_axes']
    need(list(slots)==periods and list(clock)==periods,'EXACT_12_MONTH_AXES')
    per=defaultdict(list)
    roles={}
    for p in periods:
        a,slot=clock[p],slots[p]
        choices=[(role,slot[role]) for role in ('control','stress') if slot[role] is not None]
        choices.extend(('additional',x) for x in slot['additional'])
        ids=[c['native'] for _,c in choices]
        need(ids and len(set(ids))==len(ids) and sorted(ids)==selected[p] and
             slot['observation_endpoint']==a['observation_endpoint'] and
             slot['score_at']==a['score_at']==a['qualification_model_at'] and
             a['actual_qualification_published_at'] is None and
             datetime.fromisoformat(a['baseline_B53_at'])+timedelta(seconds=1)==datetime.fromisoformat(a['score_at']),
             'A97_SAME_REGISTERED_SEATS_AND_MODEL_CLOCK')
        roles[p]=choices
        for _,c in choices:
            need(c['period_id']==p,'SEAT_PERIOD')
            per[c['native']].append(dict(period_id=p,observation_endpoint=slot['observation_endpoint'],score_at=slot['score_at']))
    keys=[[p,n,s,'raw'] for p in periods for n in selected[p] for s in sources]
    need(sha256(key_wire(keys)).hexdigest()==year['sample_keys_sha256'] and len(keys)==year['sample_keys'],
         'ORIGINAL_PRESPECIFIED_SAMPLE_DIGEST')
    return per,roles,keys

def project_bucket(plan,bucket,years,row,sources,input_index, key_wire):
    need(plan['bucket']==row['bucket']==bucket and plan['source_ids']==sources
         and [v['year'] for v in plan['years']]==list(YEARS)
         and len(set(years))==len(years) and tuple(sorted(years))==tuple(years)
         and set(years)<=set(YEARS),'EXACT_BUCKET_AND_SORTED_YEAR_DOMAIN')
    blocked=[(bucket,y) for y in years if (bucket,y) in OVERLAY]
    need(not blocked,'OVERLAY_INPUT_PENDING_SEPARATE_ADOPTED_DUAL_NAMESPACE:'+str(blocked))
    qplan=plan['base_readset']
    need(qplan['frame_columns']==['native','part_ordinal','cache_row_group','rows_before_clipping',
          'day_start','day_end','frame_sha256']
         and (plan['overlay'] is not None)==(bucket in (27,30)), 'FULL_FRAME_CONTRACT_AND_OVERLAY_IDENTITY')
    parts=qplan['parts']
    bypath={ref['path']:i for i,ref in enumerate(parts)}
    ordinals=qplan['oracle_frame_ordinals']
    all_frames=qplan['production_union_frames']
    need(ordinals==sorted(set(ordinals)) and all(0<=n<len(all_frames) for n in ordinals),'ORDERED_A97_FRAME_SET')
    registered={(all_frames[i][1],all_frames[i][2]):all_frames[i] for i in ordinals}
    need(len(registered)==len(ordinals)==row['oracle_frames'] and
         sum(v[3] for v in registered.values())==qplan['oracle_rows_preclip']==row['oracle_rows_preclip'],
         'A97_AGGREGATE_FRAME_COUNT')
    annual={}
    now_frames={}
    caps={}
    for y in plan['years']:
        year=y['year']
        if year not in years:
            continue
        need(not y['overlay_cases'],'ORDINARY_YEAR_OVERLAY_KEYS_NOT_ADMITTED')
        per,roles,keys=year_anchors(y,y['sampled_native_ids_by_month'],sources,key_wire)
        need(all(n%64==bucket for n in per),'NATIVE_BUCKET_IDENTITY')
        current={}
        early=[]
        local=defaultdict(list)
        for p,choices in roles.items():
            endpoint=y['picks'][p]['observation_endpoint']
            for _,s in choices:
                k=str(s['native'])
                current[k]=max(current.get(k,''),endpoint)
                caps[k]=max(caps.get(k,''),endpoint)
                windows=input_index['observations'].get(k,{}).get('windows',())
                starts=[w['day_start'] for w in windows if w['day_start']<=endpoint]
                first=min(starts,default=None)
                need(first==s['earliest_observation_in_prefix'],'FIRST_PROVEN_HISTORY_MATCH')
                if first is None:
                    early.append(s)
        need(current==y['selected_native_caps'] and sorted(early,key=lambda a:(a['period_id'],a['native']))==
             sorted(y['early_no_history_cases'],key=lambda a:(a['period_id'],a['native'])),'ALL_NATIVE_CAPS_AND_EARLY_NO_HISTORY')
        for n,lim in current.items():
            for w in input_index['observations'].get(n,{}).get('windows',()):
                if w['day_start']>lim:
                    continue
                p=bypath[w['path']]
                g=w['cache_row_group']
                x=[int(n),p,g,w['rows'],w['day_start'],w['day_end'],w['hash']]
                need(parts[p]['sha256']==w['part_sha256'] and registered[(p,g)]==x
                     and now_frames.setdefault((p,g),x)==x,'DECODER_FRAME_LINEAGE')
                local[p].append(dict(native=int(n),cap=lim,row_group=g,rows_before_clipping=w['rows'],frame_hash=w['hash']))
        exact=[dict(pin=parts[p],exact_row_groups=sorted(v,key=lambda z:z['row_group'])) for p,v in sorted(local.items())]
        job=row['year_jobs'][year-YEARS[0]]
        need(job['expected_key_sha256']==y['full_key_sha256'] and job['expected_keys']==y['full_keys'],
             'EXACT_A97_FULL_KEY_AXIS')
        annual[str(year)]=dict(full_keys=y['full_keys'],full_key_sha256=y['full_key_sha256'],sample=keys,
            sample_keys=len(keys),sample_key_sha256=y['sample_keys_sha256'],picks=y['picks'],selected_native_caps=current,
            monthly_axis=y['reference_monthly_axes'],exact_parts=exact,early_no_history_cases=early,
            missing_second_slots=y['missing_second_slots'])
    need(set(annual)==set(map(str,years)) and now_frames,'SELECTED_NONEMPTY_FRAME_AXIS')
    if tuple(years)==YEARS:
        need(now_frames==registered and caps==qplan['oracle_native_caps']
             and sum(v['sample_keys'] for v in annual.values())==row['sample_keys']
             and sum(v['full_keys'] for v in annual.values())==row['keys'],'A97_FULL_BUCKET_SCOPE')
    selected_parts=[parts[p] for p in sorted({i for i,_ in now_frames})]
    return dict(status='A97_PREQUOTE_SCOPE_LOCKED',bucket=bucket,years=annual,sources=sources,
        distinct_sample_natives=len(caps),full_structure_keys=sum(v['full_keys'] for v in annual.values()),
        independent_samples=sum(v['sample_keys'] for v in annual.values()),source_readset=row['readset'],
        exact_prepared_parts=selected_parts,expected_read_bytes=sum(v['bytes'] for v in selected_parts),
        expected_frame_rows=sum(v[3] for v in now_frames.values()),expected_frame_count=len(now_frames),
        expected_file_count=len(selected_parts),public_reference_pins=qplan['public_reference_pins'],
        pending_overlay_years=[y for b,y in sorted(OVERLAY) if b==bucket],
        original_market_opens=0,prepared_numeric_body_opens=0,production_result_opens=0,labels_or_effects=0)



def selected_scope(mod,f,plan,row,bucket,years,sources):
    reader=f.Reader()
    _,_,_,native,_=mod.original_metadata(reader,bucket,plan)
    qa=plan['input_acceptance']
    accept=reader.json(qa['path'],qa)
    rule=plan['input_acceptance_scope']
    if rule=='SOURCE_AND_CACHE_METADATA_ONLY':
        need(accept['status']=='PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY' and
             any(x['bucket']==bucket and x['cache_manifest']==plan['base_input_manifest'] for x in accept['per_bucket']),
             'EXACT_D78_METADATA_RECEIPT')
    else:
        need(rule=='INDEPENDENT_FRAME_HASH_SCHEMA_AND_MODEL_CLOCK' and bucket in (35,44),
             'EXACT_EXISTING_35_44_PUBLIC_REGRESSION')
    scope=project_bucket(plan,bucket,years,row,sources,native,f.wire)
    scope['input_acceptance_scope']=rule
    scope['input_acceptance']=qa
    scope['base_input_manifest']=plan['base_input_manifest']
    return scope,dict(reader.bytes)

def anchors(scope,f):
    def closure(_):
        per=defaultdict(list)
        wanted=set()
        for y in scope['years'].values():
            part,r,k=year_anchors(dict(year=int(next(iter(y['picks']))[:4]),picks=y['picks'],
                 reference_monthly_axes=y['monthly_axis'], sample_keys_sha256=y['sample_key_sha256'],
                 sample_keys=y['sample_keys']),
                 {mo:sorted(c['native'] for c in (p['control'],p['stress'],*p['additional']) if c is not None)
                  for mo,p in y['picks'].items()},scope['sources'],f.wire)
            need(k==y['sample'],'UNCHANGED_FROZEN_SCOPE')
            for n,vals in part.items():
                per[n].extend(vals)
            wanted.update(map(tuple,k))
        need(len(per)==scope['distinct_sample_natives'] and len(wanted)==scope['independent_samples'],'COMPLETE_SAMPLE')
        return scope,per,wanted
    return closure

def adapt_input(b,bindings):
    """Keep the B80 body, varying only scalar scope and explicit seat iteration."""
    spec,=[p for p in bindings if p['path'].endswith('/run_bucket00.py')]
    raw=get(spec['path'],spec)
    node,=[x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef) and x.name=='input_pass']
    text=ast.get_source_segment(raw.decode(),node)
    changes={
        'len(caps)<=48':'len(caps)==SELECTED_NATIVES',
        'n%64==0':'n%64==ACTIVE_BUCKET',
        "room(f,32*MIB-sum(t.stat().st_size for t in H.rglob('*') if t.is_file()))":"room(f)",
        'len(groups)==12':'len(groups)==SELECTED_FILES',
        "r.bytes['payload']==54817381":"r.bytes['payload']==SELECTED_BYTES",
        "archive='D75_BUCKET00'":"archive=f'D74_BASE_BUCKET_{ACTIVE_BUCKET:02}'",
        "cache=spec['facts'];path=Path(cache['path'])":"cache=spec['facts'];path=Path(cache['path'])\n            if str(path) not in by_path:continue",
        "for role in ('control','stress'):\n                obj=picks[role];":"for role,obj in [(r,picks[r]) for r in ('control','stress') if picks[r] is not None]+[('additional',a) for a in picks['additional']]:\n                ",
    }
    for a,z in changes.items():
        need(text.count(a)==1,'EXACT_B80_BINDING_ONLY:'+a)
        text=text.replace(a,z)
    exec(compile(text,spec['path']+':B101_CONFIG_BINDING','exec'),vars(b))

def phase_run(mode,bucket,release_path,release_sha):
    need(bucket in BUCKETS and release_path.parent==CTL,
         'EXACT_EXISTING_PROJECT_SCOPE')
    release=decode(release_path,release_sha)
    need(release['status']=='RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE' and release['effects'] is False
         and release['bucket']==bucket and release['phases']==['input','expected','readback'],
         'EXACT_REAL_PHASE_RELEASE')
    scope_ref=release['scope']
    scope_path=Path(scope_ref['path'])
    own=scope_path.parent
    need(scope_path.name=='prespecified_scope.json' and own.name==f'bucket_{bucket:02}'
         and own.parent.is_relative_to(HERE) and own.parent.parent==HERE
         and release['adapter']==pin(HERE/'adapter.py'),'EXACT_NEW_FROZEN_ADAPTER_AND_OUTPUT_CONTEXT')
    scope=decode(scope_path,scope_ref)
    plan_pin,inv,sources=inventory()
    need(scope['source_readset']==inv[bucket]['readset'] and scope['sources']==sources
         and release['prepared_parts']==scope['exact_prepared_parts']
         and release['public_reference_pins']==scope['public_reference_pins']
         and all((bucket,int(y)) not in OVERLAY for y in scope['years'])
         and release['threads']==2 and release['original_source_opens'] is False
         and release['production_result_opens'] is False,'EXACT_BASE_ONLY_FROZEN_RELEASE')
    caps=release['budgets']
    need(0<scope['expected_read_bytes']<=caps['encoded_prepared']<=80*MIB and
         caps['decoded_arrow']>0 and 0<caps['output']<=256*MIB and caps['reserve']>=8*2**30
         and 0<caps['rss']<=2*2**30,'BOUNDED_RELEASE_CAPS')
    mod,owned,b,f,oracle,bindings=bootstrap(own.parent,bucket)
    need(owned==own,'BOOTSTRAP_OUTPUT_SCOPE')
    adapt_input(b,bindings)
    b.pa.set_cpu_count(2); b.pa.set_io_thread_count(2)
    def room(_,extra=0,arrow=0):
        size=sum(p.stat().st_size for p in own.rglob('*') if p.is_file())
        need(size+extra<=caps['output'] and f.rss()<=caps['rss'] and arrow<=caps['decoded_arrow']
             and shutil.disk_usage(own).free>=caps['reserve']+extra,'RELEASE_RESOURCE_BOUND')
    b.room=room
    oracle.resource_ok=lambda arrow=0:room(f,arrow=arrow)
    oracle.B92_OUTPUT_LIMIT=caps['output']
    oracle.scope=anchors(scope,f)
    b.ACTIVE_BUCKET=bucket
    b.SELECTED_NATIVES=scope['distinct_sample_natives']
    b.SELECTED_FILES=scope['expected_file_count']
    b.SELECTED_BYTES=scope['expected_read_bytes']
    b.D75_MAN=scope['base_input_manifest']['sha256']
    exact={p['path']:p for p in scope['exact_prepared_parts']}
    class ExactReader(f.Reader):
        def get(self,path,expected,lane='control'):
            if lane=='payload':
                need(exact.get(str(path))==expected and
                     self.bytes[lane]+expected['bytes']<=caps['encoded_prepared'],'EXACT_ONCE_PREPARED_PART')
            return super().get(path,expected,lane)
    reader=ExactReader()
    entry={'input':own/'verified_input_v1/input_receipt.json',
           'expected':own/'expected_v1/oracle_receipt.json',
           'readback':own/'expected_v1/readback_receipt.json'}[mode]
    need(not entry.exists(),'ALREADY_HAS_PHASE_RECEIPT_NO_REPLAY')
    plan=decode(scope['source_readset']['path'],scope['source_readset'])
    state=Counter()
    start=time.monotonic()
    print(f'B101 {mode} bucket={bucket:02} pid={os.getpid()}',flush=True)
    if mode=='input':
        need(not entry.parent.exists(),'OLD_INPUT_ATTEMPT_PRESERVED')
        def metadata(r):
            r0,m,complete,index,contract=mod.original_metadata(r,bucket,plan)
            return dict(cache_facts=list(exact.values())),m,complete,index,contract
        b.d75_controls=metadata
        result=b.input_pass(f,oracle,reader,state)
        need(state['full_hash_frames']==scope['expected_frame_count'] and state['decoded_rows']==scope['expected_frame_rows']
             and reader.bytes['payload']==scope['expected_read_bytes']
             and {str(p) for p,x in reader.reads.items() if x['lane']=='payload'}==set(exact),'ALL_DECLARED_AND_ONLY_DECLARED_FRAMES')
    else:
        previous=own/'verified_input_v1/input_receipt.json'
        raw=previous.read_bytes()
        ip=json.loads(raw)
        need(ip['status']=='PASS_INPUT_ONLY' and ip['scope']==scope_ref and ip['release_sha256']==release_sha
             and ip['bytes']['payload']==scope['expected_read_bytes'] and ip['stats']['full_hash_frames']==scope['expected_frame_count'],
             'RESUME_OWN_PREPARED_INPUT')
        if mode=='expected':
            need(not entry.parent.exists(),'OLD_EXPECTATION_ATTEMPT_PRESERVED')
            result=oracle.compute(reader,ip,state)
        else:
            er=own/'expected_v1/oracle_receipt.json'
            ex=er.read_bytes()
            envelope=json.loads(ex)
            need(envelope['scope']==scope_ref and envelope['release_sha256']==release_sha,'RESUME_OWN_EXPECTATIONS')
            result=oracle.readback(reader,ip,pin(er,ex),state)
            result['status']='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'
        need(result['keys']==scope['independent_samples'] and reader.bytes['payload']==0,'EXACT_SAMPLE_KEYS_OR_RESUME_NO_REOPEN')
    receipt=result|dict(scope=scope_ref,release_sha256=release_sha,pid=os.getpid(),
        elapsed_seconds=time.monotonic()-start,stats=state,bytes=reader.bytes,read_events=list(reader.reads.values()),
        code_bindings=bindings,peak_rss_bytes=f.rss(),original_source_opens=0,production_result_opens=0,effects=False)
    room(f,len(canonical(receipt))+1,state['arrow_bytes'])
    out=save(entry,receipt)
    if mode=='readback':
        artifacts=[pin(x) for x in sorted(own.rglob('*')) if x.is_file()]
        ready=dict(status='EXPECTED_READY',bucket=bucket,years={y:dict(full_keys=item['full_keys'],
              full_key_sha256=item['full_key_sha256'],sample_keys=item['sample_keys'],
              sample_keys_sha256=item['sample_key_sha256'],states=result['states_by_year'][y]) for y,item in scope['years'].items()},
              independent_samples=result['keys'],pending_overlay_years=scope['pending_overlay_years'],
              files=artifacts,scope=scope_ref,readback=out,release_sha256=release_sha,
              effects=False,production_result_opens=0,original_source_opens=0)
        room(f,len(canonical(ready))+1)
        save(own/'EXPECTED_READY.json',ready)
    print(json.dumps(dict(status=result['status'],bucket=bucket,pid=os.getpid(),receipt=out),ensure_ascii=False),flush=True)



def public(config_path):
    need(config_path.parent==HERE and config_path==config_path.resolve(),'OWN_WAVE_CONFIG_PATH')
    config=json.loads(config_path.read_bytes())
    need(config['status']=='PUBLIC_PLANNING_ONLY' and config['prepared_payload_allowed'] is False and
         config['effects'] is False and config['max_parallel_processes']==1 and config['threads']==2 and
         config['schedule_sha256']==SCHEDULE,'EXACT_PUBLIC_WAVE_CONFIG')
    jobs=config['jobs']
    buckets=[x['bucket'] for x in jobs]
    need(len(buckets)==len(set(buckets)) and set(buckets)<=set(BUCKETS),'ONLY_DISTINCT_REMAINING_BUCKETS')
    forbidden=[]
    def prevent_body(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0]))
        if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'}:
            forbidden.append(str(p))
            raise RuntimeError('PUBLIC_PHASE_BODY_TRIPWIRE:'+p.name)
    sys.addaudithook(prevent_body)
    schedule,rows,sources=inventory()
    wave=HERE/config['output_subdirectory']
    need(wave.parent==HERE and wave.name==config['output_subdirectory'] and not wave.exists(),
         'FRESH_OWN_WAVE_OUTPUT_ONLY')
    wave.mkdir()
    m,_,b,f,oracle,bindings=bootstrap(wave,buckets[0])
    adapt_input(b,bindings)
    checks=[]
    def check(name,ok):
        need(ok,'PUBLIC_REGRESSION:'+name)
        checks.append(name)
    def rejected(name,fn,reason):
        try:
            fn()
        except ValueError as exc:
            check(name,reason in str(exc))
        else:
            check(name,False)

    report={}
    planned={}
    def one(bucket,years):
        source=rows[bucket]['readset']
        q=decode(source['path'],source)
        return q,selected_scope(m,f,q,rows[bucket],bucket,years,sources)
    for job in jobs:
        bucket=job['bucket']
        _,(scope,meter)=one(bucket,job['years'])
        _,_,keys=anchors(scope,f)(None)
        check(f'config_{bucket:02}_full_original_keys',len(keys)==scope['independent_samples'])
        check(f'config_{bucket:02}_no_body',meter.get('payload',0)==0)
        if tuple(job['years'])==YEARS:
            original=scope['expected_read_bytes']+sum(r['bytes'] for r in scope['public_reference_pins'].values())
            check(f'config_{bucket:02}_exact_read_budget',original==rows[bucket]['oracle_encoded_upper_bytes'])
        home=wave/f'bucket_{bucket:02}'
        home.mkdir()
        ref=save(home/'prespecified_scope.json',scope)
        planned[str(bucket)]=dict(scope=ref,years=job['years'],source_readset=scope['source_readset'],
             input_acceptance_scope=scope['input_acceptance_scope'],keys=scope['full_structure_keys'],
             sample_keys=scope['independent_samples'],selected_natives=scope['distinct_sample_natives'],
             prepared_bytes=scope['expected_read_bytes'],prepared_files=scope['expected_file_count'],
             frame_count=scope['expected_frame_count'],frame_rows=scope['expected_frame_rows'],metadata_bytes=meter)
    for bucket in (35,44):
        _,(scope,meter)=one(bucket,YEARS)
        old=(B92/f'bucket_{bucket:02}'/'prespecified_scope.json')
        old_scope=json.loads(old.read_bytes())
        same=('sample','sample_keys','sample_key_sha256','full_keys','full_key_sha256','exact_parts')
        check(f'B92_{bucket:02}_same_samples_and_frames',all(
             all(y[k]==old_scope['years'][yr][k] for k in same) for yr,y in scope['years'].items()) and
             scope['expected_read_bytes']==old_scope['expected_read_bytes'])
        root=old.parent
        expected=json.loads((root/'EXPECTED_READY.json').read_bytes())
        nr=json.loads((root/'expected_v1/oracle_receipt.json').read_bytes())
        ir=json.loads((root/'verified_input_v1/input_receipt.json').read_bytes())
        files={str(p.relative_to(root)):p.stat().st_size for p in root.rglob('*') if p.is_file()}
        report[str(bucket)]=dict(all_owned_bytes=sum(files.values()),prepared_encoded_observed=ir['bytes']['payload'],
             checkpoint_encoded_bytes=files['verified_input_v1/sample_prefix.parquet'],
             expected_rows_encoded_bytes=files['expected_v1/expected_rows.jsonl.gz'],
             dependency_graph_encoded_bytes=files['expected_v1/dependency_nodes.jsonl.gz'],
             input_peak_rss_bytes=ir['peak_rss_bytes'],expected_peak_rss_bytes=nr['peak_rss_bytes'],
             samples=expected['independent_samples'],source_scope='metadata and stat only')
    _,(s21,_)=one(21,YEARS)
    check('registered_third_seat_21_is_kept',s21['independent_samples']==23485 and
          s21['years']['2013']['sample_keys']==1525 and
          any(x['native']==191637 for x in s21['years']['2013']['early_no_history_cases']))
    for bucket in (27,30):
        _,(sc,_)=one(bucket,list(range(2010,2024)))
        check(f'{bucket}_base_years_retained_and_overlay_unknown',len(sc['years'])==14 and
              sc['pending_overlay_years']==[2024,2025] and sc['independent_samples']==14*1464)
        rejected(f'{bucket}_no_overlay_value_without_supplied_input',lambda bk=bucket:one(bk,[2024]),
                 'OVERLAY_INPUT_PENDING_SEPARATE_ADOPTED_DUAL_NAMESPACE')
    fake_year=2014
    slots={}
    clocks={}
    members={}
    original='2014-01-03T21:00:00+00:00'
    scoring='2014-01-03T21:00:01+00:00'
    for i in range(1,13):
        mo=f'{fake_year}{i:02}'
        pick=dict(native=129,period_id=mo)
        slots[mo]=dict(control=pick,stress=None,additional=[dict(native=193,period_id=mo)] if i==6 else [],
                       observation_endpoint='2014-01-02',score_at=scoring)
        clocks[mo]=dict(observation_endpoint='2014-01-02',score_at=scoring,qualification_model_at=scoring,
                        actual_qualification_published_at=None,baseline_B53_at=original)
        members[mo]=[129,193] if i==6 else [129]
    expected=[[mo,n,s,'raw'] for mo,ids in members.items() for n in ids for s in sources]
    fixture=dict(year=fake_year,picks=slots,reference_monthly_axes=clocks,sample_keys=len(expected),
                 sample_keys_sha256=sha256(f.wire(expected)).hexdigest())
    per,_,k=year_anchors(fixture,members,sources,f.wire)
    check('artificial_absent_second_seat_and_extra_case',len(per[129])==12 and len(per[193])==1 and
          k==expected and len(k)==13*61)
    rejected('artificial_wrong_time_does_not_change_axis',
             lambda:year_anchors(fixture|{'reference_monthly_axes':clocks|{'201406':clocks['201406']|
                 {'actual_qualification_published_at':scoring}}},members,sources,f.wire),
             'A97_SAME_REGISTERED_SEATS_AND_MODEL_CLOCK')
    rejected('artificial_wrong_prespecified_digest',lambda:year_anchors(fixture|{'sample_keys_sha256':'0'*64},
             members,sources,f.wire),'ORIGINAL_PRESPECIFIED_SAMPLE_DIGEST')
    check('zero_prepared_or_oracle_payload_open_attempts',not forbidden)
    all_base=[r for k,r in rows.items() if k in BUCKETS]
    planning=dict(buckets=len(BUCKETS),bucket_years=len(BUCKETS)*len(YEARS),
                  base_supported_years=len(BUCKETS)*len(YEARS)-len(OVERLAY),
                  full_structural_keys=sum(x['keys'] for x in all_base),registered_samples=sum(x['sample_keys'] for x in all_base),
                  A97_prepared_plus_public_upper_bytes=sum(x['oracle_encoded_upper_bytes'] for x in all_base),
                  B92_observed_bytes=report,pending_overlays=[{'bucket':b,'year':y,
                    'status':'UNKNOWN_PENDING_DUAL_NAMESPACE_SUPPLY',
                    'full_key_count':rows[b]['year_jobs'][y-YEARS[0]]['expected_keys'],
                    'overlay_key_count':rows[b]['year_jobs'][y-YEARS[0]]['overlay_keys']} for b,y in sorted(OVERLAY)],
                  output_estimate_method='Magnitude only: B92 actual output bytes per bucket observed; 60x min/max, not a resource release',
                  output_estimate_bytes=[60*min(r['all_owned_bytes'] for r in report.values()),
                                         60*max(r['all_owned_bytes'] for r in report.values())])
    result=save(HERE/'public_result.json',dict(status='PASS_A97_GENERIC_ADAPTER_PUBLIC_ONLY',pid=os.getpid(),checks=checks,
         planning=planning,wave=planned,scope_count=len(planned),original_market_opens=0,prepared_numeric_body_opens=0,
         old_oracle_body_opens=0,production_result_opens=0,formula_cases_run=0,effects=False,peak_rss_bytes=f.rss()))
    save(HERE/'CODE_READY.json',dict(status='CODE_READY_PUBLIC_ONLY_A97_GENERIC',adapter=pin(HERE/'adapter.py'),
         public_result=result,configuration=pin(config_path),schedule=schedule,bindings=bindings,
         supported_buckets=BUCKETS,wave=planned,overlay_unresolved=sorted(OVERLAY),real_execution_released=False))
    print(json.dumps(dict(status='PUBLIC_PASS',pid=os.getpid(),checks=len(checks),buckets=buckets,
         samples=sum(x['sample_keys'] for x in planned.values()),prepared_payload_opens=0,
         notes='4 overlay bucket-years preserved as unknown',peak_rss_bytes=f.rss())),flush=True)

if __name__=='__main__':
    sys.dont_write_bytecode=True
    for key in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[key]='2'
    if len(sys.argv)==3 and sys.argv[1]=='--public':
        public(Path(sys.argv[2]))
    elif len(sys.argv)==5 and sys.argv[1] in ('--input','--expected','--readback'):
        phase_run(sys.argv[1][2:],int(sys.argv[2]),Path(sys.argv[3]),sys.argv[4])
    else:
        raise SystemExit('adapter.py --public CONFIG | --input/--expected/--readback BUCKET CONTROLLER_RELEASE SHA')

