"""Scheduler v2 bridge for one PRICE265 program-validation comparison."""
import argparse
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
PARENT=HERE.parent
PROBE_V2=PARENT.parent/'incremental_recursive_candidate_v2'
PIPELINE=HERE.parents[2]
STATE=PIPELINE/'runtime/state'
TASK='price265_incremental_948_validation_v2'
FAMILY='PRICE265_PROGRAM_VALIDATION'
PROJECT=PIPELINE.parent
AUTHORITY=PROJECT/'中控/新中控接手_2026-12-01/PRICE265同输入948键递归对照调度放行_v2.json'
ENTRY_SHA='747ed93792b40629e73994d63c4c8d2e8b01012ca7703b89ae17dd1e07354b83'
PYTHON=PROJECT.parent/'.venv-qlib/bin/python'
STAGE='calculation_correctness_only'


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def pin(path,data):
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def pinned(path,limit=8<<20,expected=None):
    require(path.is_absolute() and path.resolve()==path and path.is_relative_to(PROJECT),'EXACT_OWNED_PATH')
    with path.open('rb') as f:
        body=f.read(limit+1)
    require(len(body)<=limit and (expected is None or pin(path,body)==expected),'SOURCE_PIN_DRIFT')
    return body,pin(path,body)


def document(path,limit=8<<20,expected=None):
    body,ref=pinned(path,limit,expected)
    return json.loads(body),ref


def encoded(value):
    return (json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()


def compute_argv(checksum,out):
    return [str(PYTHON),'-B','-u',str(HERE/'entry.py'),'compute',str(AUTHORITY),checksum,str(out)]


def load_compare():
    path=PROBE_V2/'compare.py'
    raw,ref=pinned(path,128<<10)
    require(ref['sha256']==ENTRY_SHA,'FROZEN_COMPARISON_ADAPTER')
    module=ModuleType('_scheduled_matched_compare')
    module.__file__=str(path)
    sys.modules[module.__name__]=module
    exec(compile(raw,str(path),'exec'),vars(module))
    return module


def compute_identity(attempt,command,artifact_pid):
    exit_doc,exit_pin=document(attempt/'exit.json',4096)
    expected_paths={'worker_launched':'worker_launched.json','adapter_launched':'adapter_launched.json',
                    'worker_completed':'worker_completed.json'}
    require(exit_doc['schema_version']==2 and exit_doc['phase']=='compute'
            and exit_doc['native_exit']==exit_doc['supervisor_exit']==0 and exit_doc['reason'] is None
            and exit_doc['adapter_pid']==exit_doc['pid']==artifact_pid and type(artifact_pid) is int
            and artifact_pid>0 and set(exit_doc['proofs'])==expected_paths.keys(),
            'COMPUTE_TERMINAL_PID_EXIT_OR_PROOFS')
    docs={}
    for k,name in expected_paths.items():
        docs[k]=document(attempt/name,4096,exit_doc['proofs'][k])[0]
    launch,adapter,complete=(docs[k] for k in expected_paths)
    require(all(all(x.get(k)==v for k,v in launch.items()) for x in (adapter,complete))
            and launch['argv_sha256']==sha256(encoded(command)).hexdigest()
            and launch['claim_token']==exit_doc['claim_token']
            and launch['pid']==launch['pgid']==exit_doc['supervisor_pid']==exit_doc['supervisor_pgid']
            and launch['start_identity']==exit_doc['supervisor_start_identity']
            and type(launch['claim_token']) is str and bool(launch['claim_token'])
            and type(launch['start_identity']) is str and bool(launch['start_identity'])
            and adapter['adapter_pid']==complete['adapter_pid']==artifact_pid and complete['native_exit']==0
            and adapter['adapter_start_identity']==exit_doc['adapter_start_identity']
            and type(adapter['adapter_start_identity']) is str and bool(adapter['adapter_start_identity']),
            'COMPUTE_NATIVE_CLAIM_ARGV_OR_PID_DRIFT')
    return [exit_pin,*exit_doc['proofs'].values()]


def verify_exact_artifact(match,expected,out,*,request=None):
    counts=dict(structure=dict(mode='full',checked=948,expected=948,differences=0),
                numeric=dict(mode='prespecified_sample',checked=12,expected=12,differences=0))
    actual,actual_pin=document(out/'MATCHED_RESULT.json')
    require(actual['scope']==948 and actual['canonical_equal'] is True and actual['effects'] is False
            and actual['counts']==counts and actual['baseline']==expected['baseline']
            and actual['prepared_read_once']==expected['prepared_once']
            and all(actual['reuse'].get(k+'_hits',0)>0 for k in ('stc','rsi','ht')),
            'COMPLETE_MATCHED_RESULT_IDENTITY_AND_COVERAGE')
    computed=out/'computed'
    ready,ready_pin=document(computed/'READY.json')
    require(ready['expected']==948 and ready['effects'] is False and ready['observed']==expected['baseline']['observed']
            and ready['prepared_once']==expected['prepared_once'] and ready['stc_profile']==match.probe.BOUNDARY.STC_PROFILE
            and match.parts(ready,computed)==expected['baseline']['parts'],'EXACT_THREE_COMMITTED_OUTPUTS')
    metrics,metrics_pin=pinned(out/'metrics.jsonl',1<<20,actual['metrics'])
    stages=[json.loads(line) for line in metrics.splitlines()]
    require(stages[-1]['stage']=='independent_readback' and stages[-1]['returned'] is True
            and sum(r['stage']=='independent_readback' for r in stages)==1
            and [r['endpoints'][0] for r in stages if r['stage']=='recursive_calculation']==list(reversed(expected['dates']))
            and all(r['returned'] for r in stages),'MEASURED_FULL_COMPUTATION_AND_B_CHECK')
    ledger,ledger_pin=pinned(computed/'prepared_io.jsonl',1<<20)
    events=[json.loads(line) for line in ledger.splitlines()]
    required=[]
    for ref in expected['prepared_once']:
        required.extend(dict(event=e,member=ref) for e in ('BEFORE_OPEN','VERIFIED_BUFFER_AND_FOOTER'))
    require(events==required and sum(f['bytes'] for f in ready['prepared_once'])==45300050,'EXACT_SOURCE_OPEN_LEDGER')
    require(request is not None and ready['target_sha256']==request['target_sha256']
            and ready['input_manifest_sha256']==request['input_manifest_sha256']
            and ready['production_profile']==request['production_profile'],
            'EXACT_V2_RESULT_SCOPE_AND_INPUT_MANIFEST')
    capacity=match.probe.BOUNDARY.frozen_base()
    codec=capacity.module(request['code']['codec'],'_scheduled_matched_wire')
    windows=[r for r in ready['files'] if Path(r['path']).name=='window.parquet']
    commits=[r for r in ready['files'] if Path(r['path']).name=='COMMIT.json']
    require(len(windows)==1 and len(commits)==3 and len(ready['files'])==4,'EXCLUSIVE_THREE_BLOCKS_AND_WINDOW')
    by_day={}
    locators=None
    for ref in commits:
        p=Path(ref['path'])
        require(p.is_relative_to(computed) and p.parent.parent.name==str(expected['native']),'OUTPUT_SCOPE')
        cm,_=document(p,expected=ref)
        require(cm['window']==windows[0] and cm['input']==ready['input_manifest_sha256']
                and all(Path(v['path'])==p.parent/(k+'.parquet') for k,v in cm['tables'].items()),
                'OUTPUT_MEMBER_SCOPE_AND_INPUT_IDENTITY')
        tables,locators=codec.verify_payload(cm,64<<20,locators=locators)
        days=set(tables['facts']['period_id'].to_pylist())
        require(len(days)==1 and cm['keys']==316,'EXACT_DAILY_PARTITION')
        f=next(iter(days))
        require(date.fromisoformat(f).isoformat()==f and f not in by_day,'EXACT_DAILY_KEY_OR_DUPLICATE')
        by_day[f]=cm['canonical']
    require(by_day=={d:expected['baseline']['parts'][f'block_{i:03}']['canonical_sha256']
                    for i,d in enumerate(expected['dates'])},'REDECODED_CANONICAL_BY_ENDPOINT')
    return actual,actual_pin,counts,[ready_pin,metrics_pin,ledger_pin]


def scheduler_context(phase):
    identity=os.environ.get('PIPELINE_TASK_IDENTITY','')
    attempt=os.environ.get('PIPELINE_ATTEMPT')
    expected=STATE/'attempts'/TASK/(phase+'-001')/'receipt.json'
    require(os.environ.get('PIPELINE_TASK_ID')==TASK and attempt=='1' and re.fullmatch('[0-9a-f]{64}',identity)
            and os.environ.get('PIPELINE_RECEIPT')==str(expected),'EXISTING_SINGLE_RUNTIME_SCHEDULER_CONTEXT')
    start,_=document(expected.parent/'worker_launched.json',4096)
    require(start['pid']==start['pgid']==os.getppid(),'NATIVE_SCHEDULER_PARENT')
    return identity,expected


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('phase',choices=('compute','check'))
    ap.add_argument('authority',type=Path)
    ap.add_argument('authority_sha')
    ap.add_argument('output',type=Path)
    a=ap.parse_args()
    identity,receipt=scheduler_context(a.phase)
    match=load_compare()
    require(a.authority==AUTHORITY and a.output==match.AFTER,'EXACT_AUTHORITY_AND_OUTPUT')
    start,_=document(receipt.parent/'worker_launched.json',4096)
    require(start['argv_sha256']==sha256(encoded([str(PYTHON),'-B','-u',str(HERE/'entry.py'),
                           a.phase,str(a.authority),a.authority_sha,str(a.output)])).hexdigest(),'NATIVE_CURRENT_ARGV')
    if a.phase=='compute':
        match.compare_release(a.authority,a.authority_sha)
        return
    expected,plan_pin=document(match.PLAN)
    req,spec,_,_,stc,_,reconstructed=match.binding()
    release,release_pin=match.pinned_control(a.authority,a.authority_sha)
    source_manifest=document(PROBE_V2/'delivery_manifest.json')[1]
    require(expected==reconstructed and
            release==dict(status='APPROVED_PRICE265_SINGLE_MATCHED_INCREMENTAL_PROBE',
                          plan=plan_pin,code=source_manifest,output=str(a.output),effects=False),
            'REGISTERED_ADOPTED_V2_PLAN')
    actual,rpin,counts,proofs=verify_exact_artifact(match,expected,a.output,request=req)
    require(len(stc)==3 and all(r['state']=='FINITE' for r in stc)
            and len(spec['targets'][str(expected['native'])])==3,'EXACT_THREE_FINITE_STC_BOUNDARIES')
    terminal=compute_identity(STATE/'attempts'/TASK/'compute-001',compute_argv(a.authority_sha,a.output),actual['pid'])
    result=dict(schema_version=1,task_id=TASK,task_identity=identity,status='passed',complete=True,
        scope=dict(stage=STAGE,efficacy_authorized=False,family=FAMILY,kind='program_validation',
                   full_history_completion_credit=False),
        observed=dict(counts=counts,versions=dict(codec=match.probe.BOUNDARY.STC_PROFILE,plan_sha256=plan_pin['sha256']),
                      pins=[rpin,plan_pin,source_manifest,release_pin,expected['independent_expected'],expected['stc']['ready'],*proofs,*terminal],
                      finite_stc_samples=3,candidate_version='v2',compute_pid=actual['pid'],compute_native_exit=0),
        comparison=dict(mode='exact',passed=True),
        limitations=['948-key program-validation sample. The producer executed all 12 B checks, including three finite STC cases.',
                     'Recomputed canonical hashes by endpoint. No formal 2010-2025 completion credit.'],
        artifacts=[rpin])
    pending=receipt.with_suffix('.pending')
    with pending.open('xb') as f:
        f.write(encoded(result))
        f.flush()
        os.fsync(f.fileno())
    os.link(pending,receipt)
    pending.unlink()
    print(json.dumps(dict(status='passed',native_compute_pid=actual['pid'],check_pid=os.getpid(),
                          keys=948,b_checks=12,finite_stc=3)),flush=True)


if __name__=='__main__':
    main()
