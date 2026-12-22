"""Prove the public proposal preserves observed native scheduling semantics."""
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import difflib
import fcntl
import json
import os
import subprocess
import sys

import candidate_schedule as candidate

HERE=Path(__file__).resolve().parent
FIXTURE=HERE/'fixture_worker.py'
RECORDS=HERE/'public_fixture_v3'
OWNER_SOURCE=HERE.parent/'A_MONTH61后续60桶通用生产准备_v101/wave_adapter.py'
LABELS=[f'{b:02}_{y}' for y in range(2010,2014) for b in (12,13)]
BAD='13_2010'


def file_ref(p):
    raw=p.read_bytes()
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())


def save(p,obj):
    raw=(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()
    with p.open('xb') as stream: stream.write(raw)
    return file_ref(p)


def reject(action,name):
    try:
        action()
    except ValueError as error:
        assert name in str(error),str(error)
        return name
    raise AssertionError(f'Supposedly rejected {name}')


def make_jobs(work,parallel):
    gate=work/'gate'
    parent=work/'runs'
    parent.mkdir()
    gate.mkdir()
    jobs=[]
    for label in LABELS:
        argv=[sys.executable,'-B','-u',str(FIXTURE),'--run-dir',str(parent/f'run_{label}'),
              '--gate',str(gate),'--gate-count',str(parallel),'--job',label]
        if label==BAD:argv.append('--fail')
        jobs.append(dict(year=label,argv=argv,cwd=str(work),release=None,release_sha256='0'*64,
                         env={'OPENBLAS_NUM_THREADS':'2','OMP_NUM_THREADS':'2','POLARS_MAX_THREADS':'2'},
                         origin='ARTIFICIAL'))
    return jobs,gate,parent


def exercise(root,name,parallel,baseline=False):
    work=root/name
    work.mkdir()
    jobs,gate,target=make_jobs(work,parallel)
    logs=work/'native'
    result=candidate.dispatch_artificial(jobs,logs,target,FIXTURE,parallel,baseline=baseline)
    assert result['max_concurrent_children']==parallel and result['automatic_retries']==0
    assert len(result['results'])==len({r['pid'] for r in result['results']})==8
    saved={}
    for r in result['results']:
        tag=r['year']
        assert r['exit']==(7 if tag==BAD else 0) and len(r['pty'])>0
        assert int((gate/tag).read_text())==r['pid']
        assert json.loads((logs/f'exit_{tag}.json').read_bytes())==r
        p=target/f'run_{tag}'/'part.json'
        saved[tag]=sha256(p.read_bytes()).hexdigest()
        emitted=json.loads(Path(r['log']).read_text())
        assert emitted['state']=='PUBLIC_PART_COMMITTED' and emitted['result_sha']==saved[tag]
        assert sorted(x.name for x in p.parent.iterdir())==['part.json']
    assert set(saved)==set(LABELS) and saved[BAD]
    reject(lambda:candidate.dispatch_artificial(jobs,logs,target,FIXTURE,parallel),
           'EXISTING_WAVE_USE_EXPLICIT_RECOVERY')
    # Both the failed child's already committed part and the exit/log remain.
    assert sha256((target/f'run_{BAD}'/'part.json').read_bytes()).hexdigest()==saved[BAD]
    return dict(parallel=parallel,baseline=baseline,native_result=file_ref(logs/'scheduler_result.json'),
                measured_high_water=result['max_concurrent_children'],results=saved,
                failed_child_exit=7,failed_child_prefix_retained=True,after_failure_other_children_complete=True)


def lock_probe(path):
    with path.open('a+b') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return 3
    return 0


def main():
    def public_only(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0])).absolute()
            assert p.suffix not in {'.parquet','.arrow','.gz','.zip','.npz','.csv'},p
            assert p.name!='dependency_windows.json',p
            if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
                assert p==Path(os.devnull) or p.is_relative_to(HERE),p
        elif event=='subprocess.Popen':
            argv=args[1]
            assert str(FIXTURE) in argv or (str(Path(__file__).resolve()) in argv and 'lock-probe' in argv),argv
    sys.addaudithook(public_only)
    RECORDS.mkdir()
    result2=exercise(RECORDS,'frozen_two',2,baseline=True)
    candidate2=exercise(RECORDS,'candidate_two',2)
    candidate4=exercise(RECORDS,'candidate_four',4)
    assert result2['results']==candidate2['results']==candidate4['results']
    negatives=[]
    work=RECORDS/'rejects';work.mkdir()
    jobs,gate,targets=make_jobs(work,4)
    duplicate_slot=jobs.copy();duplicate_slot[1]=jobs[1]|{'year':jobs[0]['year']}
    duplicate_target=jobs.copy()
    first=jobs[0]['argv'][jobs[0]['argv'].index('--run-dir')+1]
    replacement=jobs[1]['argv'].copy();replacement[replacement.index('--run-dir')+1]=first
    duplicate_target[1]=jobs[1]|{'argv':replacement}
    foreign=list(jobs); foreign[0]=jobs[0]|{'origin':'REAL'}
    for tag,ts,why in [
            ('duplicate_slot',duplicate_slot,'DUPLICATE_OR_INVALID_YEAR'),
            ('duplicate_output',duplicate_target,'DUPLICATE_NONCANONICAL_OR_EXISTING_RUN_DIR'),
            ('real_input',foreign,'PUBLIC_FIXTURE_ONLY')]:
        negatives.append(reject(lambda:candidate.dispatch_artificial(ts,work/tag,targets,FIXTURE,4),why))
        assert not (work/tag).exists()
    negatives.append(reject(lambda:candidate.dispatch_artificial(jobs,work/'too_many',targets,FIXTURE,5),
                            'NO_UNBOUNDED_PRODUCER_COUNT'))
    with patch.object(candidate.shutil,'disk_usage',return_value=SimpleNamespace(free=candidate.minimum_free_bytes(4)-1)):
        negatives.append(reject(lambda:candidate.dispatch_artificial(jobs,work/'disk',targets,FIXTURE,4),
                                'WAVE_DISK_RESERVE'))
    assert not list(gate.iterdir()) and not list(targets.iterdir())

    lock_root=RECORDS/'owner_lock'
    lock_root.mkdir()
    source=OWNER_SOURCE.read_bytes()
    ns={'__file__':str(OWNER_SOURCE),'__name__':'_a123_original_a101_owner'}
    exec(compile(source,str(OWNER_SOURCE),'exec'),ns)
    ns['HERE']=lock_root
    path=lock_root/'production_wave.lock'
    with ns['owner']():
        r=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'lock-probe',str(path)],check=False)
        assert r.returncode==3
    assert subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'lock-probe',str(path)],check=False).returncode==0

    resources={'process_limit':2,'rss_cap':2**31,'threads_per_process':2,'year_output_cap':64*2**20,'reserve_disk':8*2**30}
    wave_plan={'sha256':'1'*64,'path':'ARTIFICIAL','bytes':123}
    index=dict(max_parallel_processes=4,wave_plan=wave_plan,effect_authorized=False,
               comparison=dict(max_parallel=1,automatic_numeric_comparison_authorized=True,
                               mode='SERIAL_AFTER_COMPLETE_YEAR',efficacy=False))
    policy=dict(production_parallel=4,production_plan=wave_plan,max_parallel_comparators=1,effects=False,
                threads=2,disk_reserve=8*2**30,caps=dict(encoded=32*2**20,arrow=256*2**20,control=64*2**20,rss=2**30,output=64*2**20))
    sidecar=dict(version=candidate.RESOURCE_VERSION,wave_plan=wave_plan,maximum_production_processes=4,comparison_parallel=1,effects=False)
    assert candidate.select_limit(resources,index,policy,sidecar)==4
    assert candidate.select_limit(resources,index|{'max_parallel_processes':2},policy|{'production_parallel':2})==2
    negatives.append(reject(lambda:candidate.select_limit(resources,index,policy), 'EXACT_WAVE_SCOPED_RESOURCE_EXTENSION'))
    negatives.append(reject(lambda:candidate.select_limit(resources,index,policy|{'production_parallel':2},sidecar),
                            'ONE_SERIAL_COMPARATOR'))
    negatives.append(reject(lambda:candidate.select_limit(resources,index,policy|{'max_parallel_comparators':2},sidecar),
                            'ONE_SERIAL_COMPARATOR'))
    effects=index|{'comparison':index['comparison']|{'efficacy':True}}
    negatives.append(reject(lambda:candidate.select_limit(resources,effects,policy,sidecar),
                            'ONE_SERIAL_COMPARATOR'))
    negatives.append(reject(lambda:candidate.select_limit(resources|{'process_limit':4},index,policy,sidecar),
                            'FROZEN_PLANNING_DEFAULT'))
    negatives.append(reject(lambda:candidate.select_limit(resources|{'rss_cap':4*2**30},index,policy,sidecar),
                            'BASE_WORKER_RESOURCES'))

    original=candidate.baseline_source()
    diff=list(difflib.unified_diff(original.splitlines(keepends=True),
         candidate.proposed_source(original).splitlines(keepends=True),
         fromfile='A86/dispatch_bucket08.py (frozen)',tofile='proposed dispatcher parameterization'))
    assert len([l for l in diff if l.startswith('+') and not l.startswith('+++')])==2
    path=HERE/'a86_dispatcher_minimal.patch'
    if path.exists():
        assert path.read_text()==''.join(diff)
    else:
        with path.open('x') as f:f.writelines(diff)
    fixture_runs=[result2,candidate2,candidate4]
    data=dict(status='PUBLIC_SCHEDULER_CANDIDATE_PASS',pid=os.getpid(),runs=fixture_runs,
        native_pty_runs=3,annual_attempts=24,successful_expected_fixture_exits=21,expected_failure_exits=3,
        same_public_key_value_state_clock_bytes=True,owner_lock_contention_rejected=True,
        negative_checks=negatives,output_directories_exclusive=True,comparison_concurrency_stays_one=True,
        dispatcher_pin=file_ref(candidate.SOURCE),producer_lock_source=file_ref(OWNER_SOURCE),
        synthetic_keys_per_run=16,initial_production_count=0,real_formula_calls=0,real_expected_body_reads=0,
        quote_body_reads=0,root_files_written=0,throughput_measured=False,effects=False)
    print(json.dumps(dict(result=save(HERE/'public_test_result_v3.json',data),pid=data['pid'],
          cases=len(negatives),max_parallel=[r['measured_high_water'] for r in fixture_runs],
          keys_per_run=16,expected_failure_exits=3),ensure_ascii=False),flush=True)


if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='lock-probe':
        raise SystemExit(lock_probe(Path(sys.argv[2])))
    if len(sys.argv)!=1:
        raise SystemExit(2)
    main()
