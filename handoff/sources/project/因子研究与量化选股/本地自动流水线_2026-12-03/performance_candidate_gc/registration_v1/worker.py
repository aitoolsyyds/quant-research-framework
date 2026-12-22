"""Scheduler v2 adapter for the isolated performance benchmark."""
from argparse import ArgumentParser
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time

HERE=Path(__file__).resolve().parent
CANDIDATE=HERE.parent
PROJECT=CANDIDATE.parent
OWNER=PROJECT/'runtime/state'
FAKE=HERE/'fixture'
REAL_ID='program_validation.fiscal_gc.201104.201105.b00'
FAKE_ID='program_validation.fiscal_gc.artificial'
FAMILY='PROGRAM_VALIDATION'
STAGE='calculation_correctness_only'
SCOPE=CANDIDATE/'REAL_SCOPE_PRESPECIFIED.json'
SCOPE_SHA='37c32b7a76ec93930b3b47573ac67cfb24faa221f1a272ff6d627fc72bb9dcd5'
OUT=HERE/'results/real-gc-v1'
FAKE_OUT=FAKE/'results/artificial-result'
MIB=1<<20
GIB=1<<30
OUTPUT_CAP=64*MIB
CHECK_CAP=2*GIB
DISK_RESERVE=8*GIB

sys.path.insert(0,str(CANDIDATE))
from benchmark import ORDERS, digest, need, outcome, run, write

sys.path.insert(0,str(PROJECT/'scheduler_v2'))
from contracts import digest as argv_digest
from processes import process_identity, write_marker
sys.path.pop(0)


def control(path, *, cap=8*MIB):
    need(path.is_absolute() and path.resolve()==path and path.suffix=='.json'
         and not any('dependency_windows' in word for word in path.parts),'REGISTERED_CONTROL_PATH')
    with path.open('rb') as stream:
        raw=stream.read(cap+1)
    need(0<len(raw)<=cap,'CONTROL_BYTE_CAP')
    return json.loads(raw),dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def active_claim(mode, phase):
    task,state=(REAL_ID,OWNER) if mode=='real' else (FAKE_ID,FAKE/'state')
    receipt=Path(os.environ['PIPELINE_RECEIPT'])
    attempt=int(os.environ['PIPELINE_ATTEMPT'])
    directory=state/'attempts'/task/f'{phase}-{attempt:03d}'
    identity=os.environ['PIPELINE_TASK_IDENTITY']
    need(os.environ['PIPELINE_TASK_ID']==task and os.environ['PIPELINE_RUN_MODE']=='fresh'
         and attempt>0 and receipt==directory/'receipt.json' and directory.is_dir(),
         'ACTIVE_SCHEDULER_ATTEMPT_PATH_REQUIRED')
    adapter_path=directory/'adapter_launched.json'
    deadline=time.monotonic()+3.0
    while not adapter_path.is_file() and time.monotonic()<deadline:
        time.sleep(0.02)
    adapter,adapter_pin=control(adapter_path,cap=4096)
    claim,claim_pin=control(directory/'worker_launched.json',cap=4096)
    with sqlite3.connect((state/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        row=db.execute('SELECT * FROM tasks WHERE id=?',(task,)).fetchone()
    expected_state='running' if phase=='compute' else 'checking'
    need(row is not None and (row['identity'],row['state'],row['phase'],row['mode'],row[f'{phase}_attempts'])==
         (identity,expected_state,phase,'fresh',attempt),'ACTIVE_LEDGER_CLAIM_MISMATCH')
    command=[sys.executable,'-B','-u',*sys.argv]
    expected_sha=argv_digest(command)
    need(row['claim_argv_sha256']==claim['argv_sha256']==adapter['argv_sha256']==expected_sha
         and row['claim_token']==claim['claim_token']==adapter['claim_token']
         and adapter['adapter_pid']==os.getpid() and claim['pid']==os.getppid()==claim['pgid']
         and all(claim[k]==adapter[k] for k in claim)
         and process_identity(os.getpid())==(claim['pgid'],adapter['adapter_start_identity'])
         and process_identity(claim['pid'])==(claim['pgid'],claim['start_identity']),
         'LIVE_NATIVE_ADAPTER_BINDING')
    return dict(task=task,identity=identity,state=state,receipt=receipt,row=dict(row),
                attempt=attempt,command_sha256=expected_sha,adapter=adapter_pin,claim=claim_pin)


def native_compute(check, invocation):
    n=check['row']['compute_attempts']
    base=check['state']/'attempts'/check['task']/f'compute-{n:03d}'
    exit_,exit_pin=control(base/'exit.json')
    need(invocation['task_id']==check['task'] and invocation['task_identity']==check['identity']
         and invocation['attempt']==n and exit_['schema_version']==2
         and exit_['phase']=='compute' and exit_['mode']=='fresh' and exit_['reason'] is None
         and type(exit_['native_exit']) is int and exit_['native_exit']==0 and exit_['pid']==exit_['adapter_pid']==invocation['pid']
         and exit_['adapter_start_identity'] is not None,'REAL_NATIVE_COMPUTE_TERMINAL_REQUIRED')
    stamps={}
    for name in ('adapter_launched','worker_launched','worker_completed'):
        body,pin=control(base/(name+'.json'),cap=4096)
        need(pin==exit_['proofs'][name] and body['claim_token']==exit_['claim_token']
             and body['argv_sha256']==invocation['command_sha256']
             and body['pid']==exit_['supervisor_pid']
             and body['pgid']==exit_['supervisor_pgid']
             and body['start_identity']==exit_['supervisor_start_identity'],'COMPUTE_STAMP_DRIFT')
        stamps[name]=body,pin
    adapter,adapter_pin=stamps['adapter_launched']
    completed,_=stamps['worker_completed']
    need(adapter_pin==invocation['native_adapter'] and stamps['worker_launched'][1]==invocation['native_claim']
         and adapter['adapter_pid']==completed['adapter_pid']==invocation['pid']
         and adapter['adapter_start_identity']==exit_['adapter_start_identity']
         and completed['native_exit']==0,'COMPUTE_ADAPTER_EXIT_LINKAGE')
    return [exit_pin,*(pin for _,pin in stamps.values())]


def bundle_files(out):
    result={}
    total=0
    for p in sorted(out.rglob('*')):
        need(not p.is_symlink() and 'dependency_windows' not in p.name,'ARTIFACT_TREE_BOUNDARY')
        if p.is_file() and p!=out/'RESULT_READY.json':
            size=p.stat().st_size
            total+=size
            need(total<=OUTPUT_CAP,'BENCHMARK_TOTAL_OUTPUT_CAP')
            # Parquet bytes are actually independently consumed by outcome + D107.
            result[p.relative_to(out).as_posix()]=dict(bytes=size,sha256=None if p.suffix=='.parquet' else digest(p))
    return result,total


def workload(mode, scope, out):
    if mode=='real':
        from real_workload import build
        return build(scope,out)
    from fixture import workload as artificial
    return artificial()


def prepared_proof(mode,out):
    if mode=='artificial':
        need(not (out/'source_reads.jsonl').exists(),'NO_SYNTHETIC_PREPARED_READS')
        return dict(pilot_prepared_opens=0,pilot_prepared_bytes=0)
    path=out/'source_reads.jsonl'
    need(path.stat().st_size<=2*MIB,'SOURCE_LEDGER_CAP')
    with path.open('rb') as f:
        events=[json.loads(line) for line in f]
    starts=[r for r in events if r['event']=='PREPARED_STARTED']
    returned=[r for r in events if r['event']=='PREPARED_RETURNED']
    finished=[r for r in events if r['event']=='BENCHMARK_PREPARED_ONCE']
    need(len(starts)==len(returned)==len({r['path'] for r in returned})==709
         and [r['path'] for r in starts]==[r['path'] for r in returned]
         and sum(r['bytes'] for r in returned)==350760923
         and finished==[dict(event='BENCHMARK_PREPARED_ONCE',objects=709,bytes=350760923)],
         'ONE_REAL_PREPARED_PASS_FOR_ALL_ARMS')
    return dict(pilot_prepared_opens=709,pilot_prepared_bytes=350760923)


def compute(mode,scope,scope_pin,out,claim):
    work=workload(mode,scope,out)
    run(work,out,rss_cap=4*GIB,output_cap=OUTPUT_CAP,reserve=DISK_RESERVE)
    invocation=dict(schema_version=1,pid=os.getpid(),task_id=claim['task'],task_identity=claim['identity'],
        attempt=claim['attempt'],command_sha256=claim['command_sha256'],native_adapter=claim['adapter'],
        native_claim=claim['claim'],scope=scope_pin,origin=work.origin,effects=False)
    write(out/'invocation.json',invocation)
    members,total=bundle_files(out)
    ready=dict(status='PROGRAM_VALIDATION_AWAITING_INDEPENDENT_SCHEDULER_CHECK',
        scope=scope_pin,origin=work.origin,full_keys=14256 if mode=='real' else 480,
        sample_keys=324 if mode=='real' else 8,pair_order=list(ORDERS),member_count=len(members),members=members,
        prepared=prepared_proof(mode,out),formal_factor_completion_weight=0,effects=False)
    ready_bytes=len((json.dumps(ready,ensure_ascii=False,allow_nan=False,sort_keys=True,indent=2)+'\n').encode())
    need(total+ready_bytes<=OUTPUT_CAP and shutil.disk_usage(out).free>=DISK_RESERVE+ready_bytes,
         'FINAL_TOTAL_OUTPUT_AND_DISK_RESERVE')
    write(out/'RESULT_READY.json',ready)
    print(json.dumps(dict(status=ready['status'],pid=os.getpid(),origin=work.origin,trial_count=10)))


def check_trials(mode,scope,out,ready):
    summary,_=control(out/'SUMMARY.json')
    work=workload(mode,scope,out)
    expected_keys,expected_samples=(14256,324) if mode=='real' else (480,8)
    trials=summary['trials']
    arms=[(i,a) for i,order in enumerate(ORDERS,1) for a in order]
    need(summary['status']=='BENCHMARK_COMPLETE' and summary['pair_order']==list(ORDERS)
         and summary['scope_canonical_and_parquet_verified'] is True
         and [tuple(x) for x in summary['scope']]==list(work.scope)
         and summary['origin']==work.origin==ready['origin'] and summary['effects'] is False
         and [(x['pair'],x['arm']) for x in trials]==arms,'EXACT_FULL_BENCHMARK_DESIGN')
    base_a,base_b=trials[:2]
    at,bt=base_a['active_gc_thresholds'],base_b['active_gc_thresholds']
    need(at[:2]==bt[:2] and bt[2]==30 and at[2]<bt[2],'EXACT_OLD_GENERATION_TREATMENT')
    fingerprints=None
    metrics=[]
    for trial in trials:
        pair,arm=trial['pair'],trial['arm']
        folder=out/f'{pair:02d}-{arm}'
        recorded,_=control(folder/'metrics.json')
        need(recorded==trial and trial['active_gc_thresholds']==(at if arm=='A' else bt)
             and trial['permanent_objects_at_entry']==base_a['permanent_objects_at_entry'],
             'TRIAL_IDENTITY_OR_GC_STATE_DRIFT')
        expected_paths=[folder/f'period={period}'/f'bucket={bucket:02d}'/'commit.json'
                        for period,bucket in work.scope]
        need([str(p) for p in expected_paths]==[r['commit'] for r in trial['buckets']],
             'TRIAL_COMMIT_PATH_DRIFT')
        product=outcome(folder,trial['buckets'])
        need(list(product)==list(work.scope) and sum(x['keys'] for x in product.values())==expected_keys
             and (fingerprints is None or product==fingerprints),'INDEPENDENT_CANONICAL_OR_PARQUET_MISMATCH')
        fingerprints=product
        observed=work.verify(folder,product)
        if mode=='real':
            full=sum(r['keys'] for r in observed.values())
            sample=sum(r['samples'] for r in observed.values())
        else:
            full,sample=observed['full_rows'],observed['independent_samples']
        need((full,sample)==(expected_keys,expected_samples),'INDEPENDENT_FULL_AND_SAMPLE_COVERAGE')
        metrics.append(dict(pair=pair,arm=arm,full=full,sample=sample))
    need(len(metrics)==10 and ready['full_keys']==expected_keys and ready['sample_keys']==expected_samples,
         'FULL_BENCHMARK_RESULT_SCOPE')
    return expected_keys,expected_samples,metrics


def check(mode,scope,scope_pin,out,claim):
    ready,ready_pin=control(out/'RESULT_READY.json')
    invocation,inv_pin=control(out/'invocation.json')
    native=native_compute(claim,invocation)
    current,total=bundle_files(out)
    need(ready['status']=='PROGRAM_VALIDATION_AWAITING_INDEPENDENT_SCHEDULER_CHECK'
         and ready['scope']==invocation['scope']==scope_pin and ready['members']==current
         and ready['formal_factor_completion_weight']==0 and ready['effects'] is False
         and total+ready_pin['bytes']<=OUTPUT_CAP and ready['prepared']==prepared_proof(mode,out),
         'STABLE_BENCHMARK_RESULT_INVENTORY')
    full,sample,results=check_trials(mode,scope,out,ready)
    evidence=[scope_pin,ready_pin,inv_pin,*native,claim['adapter'],claim['claim']]
    number=lambda kind,n:dict(mode=kind,checked=n,expected=n,differences=0)
    receipt=dict(schema_version=1,task_id=claim['task'],task_identity=claim['identity'],
        status='passed',complete=True,scope=dict(stage=STAGE,kind='program_validation',family=FAMILY,
        plan='two_month_gc_ab',formal_factor_completion_weight=0,efficacy_authorized=False),
        observed=dict(counts=dict(structure=number('full',full),numeric=number('prespecified_sample',sample)),
            versions=dict(checker='GC_SCHEDULER_V2_INDEPENDENT_TRIAL_READBACK_V1',origin=ready['origin']),
            pins=evidence,trial_results=results,producer_prepared_reads=ready['prepared'],
            checker_prepared_reads=0,real_factor_completion_keys=0),
        comparison=dict(mode='tolerance' if mode=='real' else 'exact',passed=True,
            physical_parquet='exact bytes and SHA256',canonical_rows='exact',
            permitted_numeric_tolerance='existing D115 source-specific tolerance only' if mode=='real' else None),
        limitations=['Program correctness and isolated performance diagnostics only',
                     'The approved independent sample is reused without recomputation',
                     'All five pairs use one already-built shared provider'],
        artifacts=[{'path':ready_pin['path'],'sha256':ready_pin['sha256']}],
        native=dict(check_adapter_pid=os.getpid(),compute_adapter_pid=invocation['pid'],compute_native_exit=0))
    write_marker(claim['receipt'],receipt)
    print(json.dumps(dict(status='INDEPENDENT_PROGRAM_VALIDATION_PASSED',pid=os.getpid(),unique_keys=full,
                          unique_samples=sample,verification_trials=len(results))))


def main():
    p=ArgumentParser(description=__doc__)
    p.add_argument('phase',choices=('compute','check'))
    p.add_argument('mode',choices=('real','artificial'))
    p.add_argument('scope',type=Path)
    p.add_argument('scope_sha256')
    p.add_argument('output',type=Path)
    a=p.parse_args()
    need(a.scope==SCOPE and a.scope_sha256==SCOPE_SHA and a.output==(OUT if a.mode=='real' else FAKE_OUT),
         'EXACT_REGISTERED_SCOPE_AND_OUTPUT')
    scope,pin=control(a.scope)
    need(pin['sha256']==a.scope_sha256,'EXACT_SCOPE_SHA')
    claim=active_claim(a.mode,a.phase)
    action=compute if a.phase=='compute' else check
    action(a.mode,scope,pin,a.output,claim)


if __name__=='__main__':
    main()
