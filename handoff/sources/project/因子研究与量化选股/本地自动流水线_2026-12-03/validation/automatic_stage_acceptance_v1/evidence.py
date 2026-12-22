"""Read-only evidence for the frozen nine-task financial queue."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from types import FunctionType

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]
PROJECT=PIPE.parent
CTL=PROJECT/'中控/新中控接手_2026-12-01'
BUNDLE=PIPE/'runtime/bundle_v2/binding.json'
BUNDLE_SHA='ee85ab60695f4a5a6ff24fccc1956a048f2733ebf21138f42e3f5840135f171e'
PILOT=CTL/'本地自动财报201104与201105首批中控验收_v1.json'
PILOT_SHA='94ca32816972104faffb76a775650c79645404c58284fb12b8be5e0a765edf3b'
CORE=CTL/'verify_D115_month_v1.py'
CORE_SHA='f22125e5573ee89acce6f94c3803d24ca1bad3164f712151e35bd711aa6d0f27'
FIRST='fiscal162.201104.201105'
FILES={'facts','envelopes','leaves','refs','versions','leaf_paths','version_paths'}
TASK=re.compile(r'fiscal162\.(20\d\d(?:0[1-9]|1[0-2]))\.(20\d\d(?:0[1-9]|1[0-2]))')
STAGE='calculation_correctness_only'
MIB=1<<20


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def file_id(info):
    return [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]


def safe(path):
    need(path.is_absolute() and path.resolve()==path and
         not any('dependency_windows' in p for p in path.parts),'NONCANONICAL_OR_PROHIBITED_PATH')
    return path


def doc(path,expected=None):
    path=safe(Path(path))
    before=path.stat()
    need(path.suffix=='.json' and 0<before.st_size<=8*MIB,'BOUNDED_JSON_CONTROL')
    with path.open('rb') as stream:
        raw=stream.read(before.st_size+1)
        after=os.fstat(stream.fileno())
    need(len(raw)==before.st_size and file_id(before)==file_id(after)==file_id(path.stat()),'CONTROL_DRIFT')
    pin=dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
    if expected is not None:
        need(all(pin.get(k)==v for k,v in expected.items()),'PIN_DRIFT:'+path.name)
    return json.loads(raw),pin


def payload_inventory(root, cap, refs, encode, *, metadata_only=False):
    """Stream each file once, binding both the commit SHA and scheduler inventory."""
    hasher, metadata=sha256(),sha256()
    total=0
    seen=set()
    for directory,dirs,files in os.walk(safe(root),followlinks=False):
        dirs.sort()
        for name in sorted([*dirs,*files]):
            p=safe(Path(directory)/name)
            if p.is_dir():
                continue
            need(p.is_file(),'NONREGULAR_OUTPUT')
            initial=p.stat()
            entry=encode([str(p),*file_id(initial)])
            metadata.update(entry)
            hasher.update(entry)
            total+=initial.st_size
            need(total<=cap and len(seen)<5000,'PAIR_PAYLOAD_CAP')
            ref=refs.get(str(p))
            if p.suffix=='.parquet' and not metadata_only:
                need(ref is not None and ref['bytes']==initial.st_size,'UNDECLARED_PARQUET_OR_SIZE')
            if not metadata_only:
                part=sha256()
                with p.open('rb') as stream:
                    remaining=initial.st_size
                    while remaining:
                        buf=stream.read(min(remaining,MIB))
                        need(buf,'INCOMPLETE_OUTPUT_READ')
                        remaining-=len(buf)
                        hasher.update(buf)
                        if ref:
                            part.update(buf)
                    need(not stream.read(1) and file_id(os.fstat(stream.fileno()))==file_id(initial),
                         'OUTPUT_CHANGED_DURING_READ')
                need(file_id(p.stat())==file_id(initial),'OUTPUT_CHANGED_AFTER_READ')
                if ref:
                    need(part.hexdigest()==ref['sha256'],'PHYSICAL_PARQUET_SHA_MISMATCH')
            seen.add(str(p))
    need(set(refs)<=seen and root.is_dir(),'MISSING_COMMITTED_OUTPUT')
    return dict(files=len(seen),payload_bytes=total,sha256=hasher.hexdigest()),metadata.hexdigest()


def periods_for(task_id):
    m=TASK.fullmatch(task_id)
    need(m is not None,'NOT_A_FINANCIAL_PAIR')
    a,b=m.groups()
    need(int(b[:4])*12+int(b[4:])==int(a[:4])*12+int(a[4:])+1,'NONADJACENT_FISCAL_MONTHS')
    return a,b


def load():
    binding,pin=doc(BUNDLE,{'sha256':BUNDLE_SHA})
    ready,_=doc(binding['upstream']['scheduler_ready']['path'],binding['upstream']['scheduler_ready'])
    source,_=doc(ready['manifest']['path'],ready['manifest'])
    scheduler=PIPE/'scheduler_v2'
    for item in source['files']:
        path=Path(item['path'])
        if path.suffix=='.py':
            need(path.parent==scheduler and sha256(safe(path).read_bytes()).hexdigest()==item['sha256'],
                 'FROZEN_SCHEDULER_SOURCE_DRIFT')
    need(ready['entry']['path']==str(scheduler/'pipeline.py'),'FROZEN_SCHEDULER_ENTRY')
    sys.path.insert(0,str(scheduler))
    try:
        import pipeline as core
    finally:
        sys.path.pop(0)
    queue=binding['profiles']['queue']
    for key in ('config','registry','adoption'):
        doc(queue[key]['path'],queue[key])
    root,limits,nodes,versions=core.load_plan(Path(queue['config']['path']),Path(queue['registry']['path']),
                                            verify_inputs=True)
    need(root==PIPE/'runtime/state' and str(root)==binding['state_dir']
         and len(nodes)==queue['tasks']==9 and all(n['task']['family']=='FISCAL162' for n in nodes.values()),
         'EXACT_BOUND_NINE_FISCAL_TASKS')
    sch=[next(r for r in n['task']['inputs'] if r['path'].endswith('/monthly_schedule.json')) for n in nodes.values()]
    need(all(x==sch[0] for x in sch),'SHARED_MONTHLY_SCHEDULE')
    schedule,schedule_pin=doc(sch[0]['path'],sch[0])
    months={r['period']:r for r in schedule['months']}
    need(len(months)==192 and sum(r['total_keys'] for r in months.values())==79327674
         and all(r['total_keys']==162*r['eligible_natives'] for r in months.values()),'FORMAL_FISCAL_AXIS')
    first,first_pin=doc(PILOT,{'sha256':PILOT_SHA})
    need(first['status']=='PASS_REAL_AUTOMATIC_FISCAL_PAIR_SCOPED'
         and first['scope']['task']==FIRST and tuple(first['scope']['periods'])==periods_for(FIRST)
         and first['scope']['prespecified_numeric_cases']==5832
         and first['scope']['structure_keys']==sum(months[x]['total_keys'] for x in periods_for(FIRST))
         and first['scope']['all_keys_independent_arithmetic'] is False,'ALREADY_ADOPTED_FIRST_PAIR')
    for key,node in nodes.items():
        periods_for(key)
        task=node['task']
        need(task['resume_policy']=='fresh_only' and task['outputs']==[str(PIPE/'adapters/runs'/key)]
             and task['command'][5]==task['check_command'][4]==key
             and any(x['path']==str(CORE) and x['sha256']==CORE_SHA for x in node['check']['pins']),
             'FISCAL_COMMAND_OR_INDEPENDENT_CORE_DRIFT')
    return dict(root=root,limits=limits,nodes=nodes,versions=versions,core=core,bundle=pin,
                schedule_pin=schedule_pin,months=months,pilot=first,pilot_pin=first_pin)


def snapshot(context):
    path=safe(context['root']/'pipeline.sqlite3')
    with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2) as db:
        db.execute('PRAGMA query_only=ON')
        db.row_factory=sqlite3.Row
        db.execute('BEGIN')
        values=db.execute('SELECT * FROM tasks WHERE id IN ('+','.join('?' for _ in context['nodes'])+')',
                          tuple(context['nodes'])).fetchall()
        pause=db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()
    return {v['id']:dict(v) for v in values}, bool(pause and pause[0]=='1')


def native(root,task,row,phase,command,core):
    n=row[f'{phase}_attempts']
    need(type(n) is int and n>0,'NATIVE_ATTEMPT_NUMBER')
    base=root/'attempts'/task/f'{phase}-{n:03d}'
    completed,exit_pin=doc(base/'exit.json')
    need(completed['schema_version']==2 and completed['phase']==phase and completed['mode']=='fresh'
         and type(completed['native_exit']) is int and completed['native_exit']==0 and completed['reason'] is None
         and completed['supervisor_exit']==0 and completed['pid']==completed['adapter_pid']
         and type(completed['pid']) is int and completed['pid']>0,'UNSUCCESSFUL_NATIVE_EXIT:'+phase)
    pins={}
    stamps={}
    required={'worker_launched','adapter_launched','worker_completed'}
    need(set(completed['proofs'])==required,'INCOMPLETE_NATIVE_PROOFS:'+phase)
    argv=core.digest(command)
    for name in sorted(required):
        proof,pin=doc(base/(name+'.json'),completed['proofs'][name])
        need(proof['argv_sha256']==argv and proof['claim_token']==completed['claim_token']
             and proof['pid']==completed['supervisor_pid']==completed['supervisor_pgid']==proof['pgid']
             and proof['start_identity']==completed['supervisor_start_identity']
             and re.fullmatch(r'[0-9a-f]{64}',proof['start_identity']), 'NATIVE_SUPERVISOR_OR_ARGV:'+phase)
        pins[name]=pin
        stamps[name]=proof
    adapter=stamps['adapter_launched']
    need(adapter['adapter_pid']==completed['pid']==stamps['worker_completed']['adapter_pid']
         and adapter['adapter_start_identity']==completed['adapter_start_identity']
         and re.fullmatch(r'[0-9a-f]{64}',adapter['adapter_start_identity'])
         and stamps['worker_completed']['native_exit']==0,'NATIVE_ADAPTER_PROOF:'+phase)
    if phase=='check':
        need(row['receipt']==str(base/'receipt.json') and row['claim_token']==completed['claim_token']
             and row['claim_argv_sha256']==argv,'PERSISTED_CHECK_CLAIM_DRIFT')
    return completed,dict(exit=exit_pin,proofs=pins,pid=completed['pid'],argv_sha256=argv)


def verify_outputs(out,ready,result,periods,calendar):
    files={}
    months={}
    need(set(ready['commits'])==set(result['months'])==set(periods),'EXACT_PAIR_OUTPUT_MONTHS')
    for period in periods:
        folder=out/f'period={period}'
        manifest=ready['commits'][period]
        produced=result['months'][period]
        refs=manifest['commits']
        need(not manifest['pending'] and not manifest['uncommitted'] and set(refs)==set(map(str,range(64)))
             and len(produced['buckets'])==64 and produced['retained_buckets']==0 and produced['new_buckets']==64
             and produced['keys']==calendar[period]['total_keys'],'COMPLETE_64_BUCKETS:'+period)
        same,_=doc(out/f'commit_{period}.json')
        need(same==produced,'MONTH_COMMIT_DRIFT')
        keys,samples=0,0
        digest_order=[]
        states=Counter()
        for n,entry in enumerate(produced['buckets']):
            path=folder/f'bucket={n:02d}'/'commit.json'
            ref=refs[str(n)]
            c,_=doc(path,ref)
            need(entry['commit']==ref and entry['bucket']==n==c['bucket'] and
                 entry['keys']==c['keys'] and entry['sample_keys']==c['samples']
                 and entry['typed_rows_sha256']==c['typed_rows_sha256']
                 and c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and c['period']==period and c['origin']=='REAL'
                 and c['decision_at']==calendar[period]['decision_at'] and len(c['key_sha256'])==64
                 and len(c['typed_rows_sha256'])==64 and set(c['files'])==FILES
                 and type(c['keys']) is int and c['keys']>0 and type(c['samples']) is int
                 and 0<=c['samples']<=c['keys'] and set(c['states'])<={'FINITE','SOURCE_NULL','HELD'}
                 and all(type(v) is int and v>=0 for v in c['states'].values())
                 and sum(c['states'].values())==c['keys'],'BUCKET_SCOPE_OR_CENSUS:'+str(path))
            for table,file in c['files'].items():
                real=str(path.parent/(table+'.parquet'))
                need(file['path']==real and real not in files and re.fullmatch(r'[0-9a-f]{64}',file['sha256']),
                     'PHYSICAL_FILE_PIN_SCOPE')
                files[real]=file
            keys+=c['keys']
            samples+=c['samples']
            states.update(c['states'])
            digest_order.append(c['typed_rows_sha256'])
        ordered=sha256(json.dumps(digest_order,separators=(',',':')).encode()).hexdigest()
        need(keys==produced['keys'] and samples==2916 and states==produced['states']
             and ordered==produced['ordered_bucket_digests_sha256'],'MONTH_SCOPE_SUMMARY_MISMATCH')
        months[period]=dict(keys=keys,prespecified_numeric_cases=samples,decision_at=calendar[period]['decision_at'],
                            state_counts=dict(states),canonical_buckets_sha256=ordered)
    return files,months


def verify(context,node,row):
    task=node['task']
    task_id=task['id']
    periods=periods_for(task_id)
    core=context['core']
    need(row['state']=='passed' and row['identity']==node['identity'] and row['phase']=='check'
         and row['calculated']==1 and re.fullmatch(r'[0-9a-f]{64}',row['result_identity']),'PERSISTED_PASS_IDENTITY')
    compute,compute_proof=native(context['root'],task_id,row,'compute',task['command'],core)
    _,check_proof=native(context['root'],task_id,row,'check',task['check_command'],core)
    out=Path(task['outputs'][0])
    receipt,receipt_pin=doc(row['receipt'])
    need(receipt['scope']['periods']==list(periods) and receipt['scope']['family']=='FISCAL162'
         and receipt['scope']['stage']==STAGE and receipt['scope']['efficacy_authorized'] is False,
         'INDEPENDENT_RECEIPT_PERIOD_SCOPE')
    ready,ready_pin=doc(out/'RESULT_READY.json')
    result,result_pin=doc(out/'result.json',ready['result'])
    attempt,attempt_pin=doc(out/'attempt.json')
    _,policy_pin=doc(task['command'][6],{'sha256':task['command'][7]})
    need(attempt['pid']==compute['pid'] and attempt['origin']=='REAL'
         and attempt['release']==attempt['plan']==ready['policy']==policy_pin
         and ready['native_scope']==task_id and ready['effects'] is False
         and ready['status']=='PRODUCED_AWAITING_INDEPENDENT_CHECK' and result['effects'] is False
         and result['status']=='COMPUTED_PENDING_INDEPENDENT_VALUE_QA' and result['original_inputs']==0
         and result['independent_answer_reads']==0 and result['prepared_objects']==709
         and result['prepared_bytes']==350760923,'PRODUCER_RUN_SCOPE_OR_INPUT_LEDGER')
    pins=receipt['observed']['pins']
    for path,pin in [(out/'RESULT_READY.json',ready_pin),(out/'attempt.json',attempt_pin),
                    (CORE,{'path':str(CORE),'sha256':CORE_SHA}),
                    (Path(compute_proof['exit']['path']),compute_proof['exit']),
                    (Path(policy_pin['path']),policy_pin)]:
        matching=[p for p in pins if p['path']==str(path)]
        need(len(matching)==1 and all(matching[0][k]==v for k,v in pin.items()),'RECEIPT_REQUIRED_PIN:'+path.name)
    for pin in pins:
        core.check_pin(pin)
    need(receipt['observed']['versions']['independent_core']==CORE_SHA,'FROZEN_INDEPENDENT_CODE')
    expected_refs=set()
    for pin in pins:
        if Path(pin['path']).name=='READY.json':
            ref,_=doc(pin['path'],pin)
            need(ref['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY' and ref['effects'] is False,
                 'FROZEN_EXPECTED_SAMPLE_SCOPE')
            expected_refs.update(p for p in periods if p in ref['months'] and ref['months'][p]['keys']==2916
                                 and ref['months'][p]['decision_at']==context['months'][p]['decision_at'])
    need(expected_refs==set(periods),'TWO_PRESPECIFIED_MONTHS_REQUIRED')
    refs,months=verify_outputs(out,ready,result,periods,context['months'])
    keys=sum(r['keys'] for r in months.values())
    counts=receipt['observed']['counts']
    need(result['keys']==keys==counts['structure']['checked']==counts['structure']['expected']
         and counts['numeric']['expected']==counts['numeric']['checked']==5832
         and counts['structure']['differences']==counts['numeric']['differences']==0
         and len(refs)==896,'FULL_KEYS_VS_PRESPECIFIED_NUMERIC_CENSUS')
    value,signature=payload_inventory(out,node['work_resource']['output_bytes'],refs,core.encoded)
    controlled=FunctionType(core.checked_receipt.__code__,core.checked_receipt.__globals__|
                            {'output_identity':lambda roots,cap:value})
    need(controlled(Path(row['receipt']),node)==row['result_identity'],'SCHEDULER_RESULT_IDENTITY_DRIFT')
    if task_id==FIRST:
        pilot=context['pilot']
        need(all(pilot[k]==v for k,v in [('ready',ready_pin),('independent_receipt',receipt_pin)])
             and pilot['native']['compute']==compute_proof['exit'] and pilot['native']['check']==check_proof['exit'],
             'OFFICIAL_FIRST_PAIR_CROSSCHECK')
    return dict(task_id=task_id,identity=node['identity'],sqlite_result_identity=row['result_identity'],
                ready=ready_pin,producer_result=result_pin,independent_receipt=receipt_pin,
                independent_core=pins[[p['path'] for p in pins].index(str(CORE))],
                compute=compute_proof,check=check_proof,months=months,structure_keys=keys,
                prespecified_numeric_cases=5832,all_keys_independent_arithmetic=False,commits=128,
                parquet_files=896,payload_inventory=value,output_stat_fingerprint=signature,
                effect_stage_started=False,original_prepare_body_reads=0)
