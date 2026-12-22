"""Validate an exact controller release and delegate PTY scheduling to A86."""
import argparse
from contextlib import contextmanager
import fcntl
import json
from pathlib import Path

from build_wave import A92, HERE, NUM, document, read, save

CTL=HERE.parents[2]/'中控/新中控接手_2026-12-01'
INDEX_NAME='A98首波35与44实际演算放行索引_v1.json'
WAVE_SHA='b684a9eb9b08a26c91e88123936bc21dcf16af7c8afaf5cac9f8d936ed9e07cf'


def load_scheduler():
    path=NUM/'A_MONTH61输入状态守卫与批次调度_v86/dispatch_bucket08.py'
    data,_=read(path,'c901cf007cc0c9daa9972d3fa210754d16b09a4c8424aede7869fd426dfeef38')
    ns={'__file__':str(path),'__name__':'_a98_frozen_pty_dispatch'}
    exec(compile(data,str(path),'exec'),ns)
    return ns


def dispatch_job(plan,release_path,release_sha):
    argv=list(plan['argv_after_release'])
    assert Path(argv[3])==A92/'thinrunner.py' and argv[-2:]==['--release','<exact_controller_release_path>']
    argv[-1]=str(release_path)
    # A86's historical "year" argument is an opaque log/receipt ID.
    return dict(year=plan['job_id'],bucket=plan['bucket'],calendar_year=plan['year'],
        argv=argv,cwd=str(A92),release=str(release_path),release_sha256=release_sha,
        env=dict(OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2',
                 A73_FIRST_YEAR_RELEASE_SHA256=release_sha))


def read_jobs(index,digest):
    assert index.resolve()==index and index.parent==CTL and index.name==INDEX_NAME,index
    control=document(index,digest)
    assert control['status']=='A98_WAVE35_44_EXACT_JOBS_RELEASED'
    assert control['max_parallel_processes']==2 and control['effect_authorized'] is False
    assert control['baseline_A92_unchanged'] is True
    wave=document(HERE/'wave_plan.json',WAVE_SHA)
    entries=control['releases']
    by={(j['bucket'],j['year']):j for j in entries}
    assert entries and len(entries)==len(by)
    assert set(by)<={(j['bucket'],j['year']) for j in wave['ordered_jobs']}
    reviewed={}
    def pin_once(path,expected):
        path=Path(path)
        if path not in reviewed:
            reviewed[path]=read(path,expected)[1]
        actual=reviewed[path]
        assert (actual['sha256']==expected if isinstance(expected,str) else actual==expected),path
    jobs=[]
    for plan in wave['ordered_jobs']:
        k=(plan['bucket'],plan['year'])
        if k not in by:
            continue
        item=by[k]
        path=Path(item['path'])
        assert path.resolve()==path and path.parent==CTL
        raw,binding=read(path,item['sha256'])
        if 'bytes' in item:
            assert binding['bytes']==item['bytes']
        rel=json.loads(raw)
        expected=dict(plan['release_template'],real_factor_execution_released=True,
                      independent_expectations_sha256=rel['independent_expectations_sha256'])
        assert all(rel.get(k)==v for k,v in expected.items()),(plan['job_id'],'release_scope_drift')
        assert item['keys']==plan['expected_keys']
        assert rel['independent_numeric_samples']==plan['expected_independent_samples']
        assert rel['stop_before_efficacy'] is True and rel['efficacy_started'] is False
        assert not rel.get('unavailable_ordinary_overlay_ids',[])
        ready=Path(rel['independent_expectations_path'])
        assert ready.resolve()==ready and ready.is_relative_to(NUM) and ready.name=='EXPECTED_READY.json'
        pin_once(ready,rel['independent_expectations_sha256'])
        for part in (rel['batch_plan'],rel['prepared_manifest'],*rel['empty_history_unit_members'].values()):
            pin_once(part['path'],part)
        for name,key in (('thinrunner.py','launcher_sha256'),('commit_guard.py','verifier_sha256'),
                         ('batch_axis.py','batch_axis_code_sha256'),('runtime_config.json','runtime_config_sha256')):
            pin_once(A92/name,rel[key])
        assert not Path(rel['run_path']).exists(),(plan['job_id'],'already_started_use_scoped_recovery')
        jobs.append(dispatch_job(plan,path,item['sha256']))
    assert len(jobs)==len(entries)
    return jobs


@contextmanager
def one_wave():
    with (HERE/'wave_scheduler.lock').open('a+b') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError('An A98 production dispatcher already owns the worker slots') from error
        yield


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--index',type=Path,required=True)
    parser.add_argument('--index-sha256',required=True)
    parser.add_argument('--logs',type=Path,required=True)
    parser.add_argument('--check',action='store_true')
    args=parser.parse_args()
    logs=args.logs.resolve()
    assert logs.parent==HERE and logs.name.startswith('native_')
    if args.check:
        print(json.dumps(dict(jobs=read_jobs(args.index,args.index_sha256),checks_only=True,max_controls=2),
                         ensure_ascii=False))
        return
    with one_wave():
        jobs=read_jobs(args.index,args.index_sha256)
        ledger=dict(index=dict(path=str(args.index),sha256=args.index_sha256),jobs=jobs,max_controls=2,
                    effect_authorized=False,checks_only=False)
        path=HERE/(logs.name+'_execution_binding.json')
        save(path,ledger)
        outcome=load_scheduler()['dispatch'](jobs,logs)
    raise SystemExit(1 if any(b['exit'] for b in outcome['results']) else 0)


if __name__=='__main__':
    main()
