"""One local History2 job, with independently committed resumable phase outputs."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import signal
import time
from uuid import uuid4
import sys

HERE=Path(__file__).resolve().parent
PHASES=('input','expected','compute','check')
REAL_TIMEOUTS=dict(input=900,expected=1800,compute=3600,check=900)
SYNTHETIC_TIMEOUTS=dict.fromkeys(PHASES,30)
MAX_RETRIES=1
ENV={k:'2' for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS',
                     'NUMEXPR_NUM_THREADS','VECLIB_MAXIMUM_THREADS')}
ENV['PYTHONDONTWRITEBYTECODE']='1'


def require(flag, reason):
    if not flag:
        raise ValueError(reason)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encoded(obj):
    return (json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def fsync_dir(path):
    fd=os.open(path,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic(path,data):
    tmp=path.with_name(f'{path.name}.tmp.{os.getpid()}')
    with tmp.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)
    fsync_dir(path.parent)


def write(path,obj):
    atomic(path,encoded(obj))


def metadata(p):
    return json.loads(p.read_bytes())


def pin(path):
    with path.open('rb') as f:
        sha=hashlib.file_digest(f,'sha256').hexdigest()
    return dict(bytes=path.stat().st_size,sha256=sha)


def bind_files(root,files):
    return {name:pin(root/name) for name in sorted(files)}


def phase_location(root,phase,data):
    external=data.get('reused_from')
    if external is None:
        return root/phase
    adopted=metadata(root/'ADOPTION.json')
    witness=adopted['phases'][phase]
    expected=Path(external)
    require(adopted['binding']==data['binding'] and str(expected)==witness['source']
            and pin(expected/'COMMIT.json')==witness['source_commit'],'REUSED_PRIOR_COMMIT_DRIFT')
    for name,sig in witness['member_stats'].items():
        member=expected/name
        st=member.stat()
        require(not member.is_symlink() and [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]==sig,
                'REUSED_PRIOR_PHASE_MEMBER_DRIFT')
    return expected


def verify_commit(root,phase,binding):
    p=root/phase/'COMMIT.json'
    if not p.exists():
        return None
    data=metadata(p)
    require(data['phase']==phase and data['binding']==binding and data['outcome']=='COMPLETE',
            f'COMMIT_DRIFT:{phase}')
    # Stage consumers verify the checkpoint's individual payloads when opened.
    # Reconciliation rehashes its frozen index, never scans the whole input.
    exact=data['members']
    base=phase_location(root,phase,data)
    for key,v in exact.items():
        member=base/key
        require(member.is_file() and member.stat().st_size==v['bytes'] and not member.is_symlink(),
                f'COMMIT_MEMBER_SHAPE:{phase}:{key}')
        if (phase!='input' or key=='INDEX.json') and 'reused_from' not in data:
            require(pin(member)==v,f'COMMIT_MEMBER_HASH:{phase}:{key}')
    if phase=='input' and 'INDEX.json' in exact:
        index=metadata(base/'INDEX.json')
        for item in index['objects'].values():
            path=base/item['copy']
            st=path.stat()
            require(not path.is_symlink() and [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]==item['copy_stat'],
                    'OWNED_COPY_IDENTITY_DRIFT')
    return data


def commit(root,phase,binding,files,**extra):
    folder=root/phase
    require(not (folder/'COMMIT.json').exists(),'COMMIT_ALREADY_EXISTS')
    fsync_dir(folder)
    write(folder/'COMMIT.json',dict(phase=phase,binding=binding,outcome='COMPLETE',members=bind_files(folder,files),**extra))


def manifest_id():
    files=['runtime.py','phases.py','typed.py','recovery.py','locators.py','adopt.py']
    return digest(encoded(bind_files(HERE,files)))


def setup(root,mode,timeouts):
    if not root.exists():
        root.mkdir()
    require(root.resolve()==root and root.is_dir(),'EXCLUSIVE_RUN_DIR')
    lock=(root/'LOCK').open('a+b')
    try:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise SystemExit(75)
    from phases import scope
    config=scope(mode)
    binding=digest(encoded(dict(mode=mode,code=manifest_id(),config=config,phase_timeouts=timeouts)))
    expected=dict(mode=mode,binding=binding,config=config,phase_timeouts=timeouts)
    bf=root/'BINDING.json'
    if bf.exists():
        require(metadata(bf)==expected,'RUN_BINDING_CHANGED')
    else:
        write(bf,expected)
    return lock,binding


def wait_worker(worker, timeout):
    try:
        return worker.wait(timeout=timeout),False
    except subprocess.TimeoutExpired:
        # Each worker leads its own session. Do not signal unrelated processes.
        try:
            os.killpg(worker.pid,signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            return worker.wait(timeout=2),True
        except subprocess.TimeoutExpired:
            try:
                os.killpg(worker.pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
            return worker.wait(timeout=30),True


def stage_run(root,stage,binding,mode,fixture,lock,timeout):
    if (root/'PAUSE').exists():
        print(f'PAUSED_BEFORE {stage}',flush=True)
        return 75
    folder=root/stage
    folder.mkdir(exist_ok=True)
    attempts=folder/'attempts'
    attempts.mkdir(exist_ok=True)
    tries=sorted(attempts.glob('*.json'))
    for receipt in tries:
        old=metadata(receipt)
        if old['state'] in ('CLAIMED','STARTED'):
            # New exclusive lock means a previous child no longer holds it.
            write(receipt,dict(old,state='INTERRUPTED_UNOBSERVED_EXIT',exit=None))
    if tries:
        previous=metadata(tries[-1])
        if previous.get('classification')=='PERMANENT':
            return previous.get('shell_exit',2)
    while len(tries)<=MAX_RETRIES:
        if (root/'PAUSE').exists():
            print(f'PAUSED_BEFORE {stage}',flush=True)
            return 75
        attempt=len(tries)+1
        receipt=attempts/f'{attempt}.json'
        cmd=[sys.executable,'-B',str(HERE/'runtime.py'),'worker','--root',str(root),
             '--stage',stage,'--binding',binding,'--mode',mode,
             '--inherited-lock-fd',str(lock.fileno()),'--attempt',str(attempt)]
        if fixture:
            cmd+=['--fixture',fixture]
        write(receipt,dict(state='CLAIMED',attempt=attempt,stage=stage,timeout_s=timeout))
        with receipt.with_suffix('.log').open('xb') as log:
            child=subprocess.Popen(cmd,env=dict(os.environ,**ENV),stdout=log,stderr=subprocess.STDOUT,
                                   pass_fds=(lock.fileno(),),start_new_session=True)
            write(receipt,dict(state='STARTED',pid=child.pid,argv=cmd,stage=stage,timeout_s=timeout))
            print(f'START {stage} {child.pid}',flush=True)
            code,timed_out=wait_worker(child,timeout)
        # Exit 75 alone is insufficient evidence of an explicitly classified transient.
        marker=folder/f'WORKER_TRANSIENT_{attempt}.json'
        try:
            checked=verify_commit(root,stage,binding)
        except (ValueError,OSError,KeyError) as e:
            write(receipt,dict(state='EXITED',pid=child.pid,exit=code,
                               signal=-code if code<0 else None,argv=cmd,stage=stage,
                               timeout_s=timeout,timed_out=timed_out,classification='PERMANENT',
                               shell_exit=2,verification_error=repr(e)))
            raise
        nature=('COMMITTED' if checked else 'TIMEOUT' if timed_out else
                'TRANSIENT' if code==75 and marker.is_file() and metadata(marker)['pid']==child.pid else
                'INTERRUPTED' if code<0 else 'PERMANENT')
        shell_exit=124 if timed_out else 128-code if code<0 else code or (0 if checked else 2)
        write(receipt,dict(state='EXITED',pid=child.pid,exit=code,signal=-code if code<0 else None,
                           argv=cmd,stage=stage,timeout_s=timeout,timed_out=timed_out,
                           classification=nature,shell_exit=shell_exit))
        if checked:
            return 0
        tries.append(receipt)
        if nature not in ('TRANSIENT','TIMEOUT') or len(tries)>MAX_RETRIES:
            return shell_exit
        print(f'RETRY {stage} {nature}',flush=True)
    print(f'RETRY_LIMIT {stage}',flush=True)
    return 2


def run(root,mode,fixture,timeouts):
    lock,binding=setup(root,mode,timeouts)
    with lock:
        for stage in PHASES:
            if verify_commit(root,stage,binding):
                print(f'SKIP_COMMITTED {stage}',flush=True)
                continue
            result=stage_run(root,stage,binding,mode,fixture,lock,timeouts[stage])
            if result:
                return result
        final=metadata(root/'check'/'COMMIT.json')
        summary=dict(status='CHECKED' if mode=='real' else 'SYNTHETIC_CHECKED',binding=binding,
                     check=pin(root/'check'/'COMMIT.json'),pass_result=final['check_pass'])
        if (root/'READY.json').exists():
            require(metadata(root/'READY.json')==summary,'READY_DRIFT')
        else:
            write(root/'READY.json',summary)
        return 0 if summary['pass_result'] else 3


def worker(args):
    from phases import execute
    require(args.inherited_lock_fd is not None,'WORKER_REQUIRES_SUPERVISOR_LOCK')
    fd=os.fstat(args.inherited_lock_fd)
    live=(args.root/'LOCK').stat()
    require((fd.st_dev,fd.st_ino)==(live.st_dev,live.st_ino),'WORKER_LOCK_IDENTITY')
    fcntl.flock(args.inherited_lock_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    run=metadata(args.root/'BINDING.json')
    require(run['binding']==args.binding and run['mode']==args.mode,'WORKER_BINDING_DRIFT')
    for prev in PHASES[:PHASES.index(args.stage)]:
        require(verify_commit(args.root,prev,args.binding) is not None,'PREVIOUS_PHASE_NOT_COMMITTED')
    from recovery import failure_is_transient
    try:
        execute(args.root,args.stage,args.mode,run,args.fixture)
    except Exception as error:
        if not failure_is_transient(error):
            raise
        write(args.root/args.stage/f'WORKER_TRANSIENT_{args.attempt}.json',
              dict(pid=os.getpid(),stage=args.stage,error=repr(error)))
        return 75
    return 0


def launch_path(root,identifier):
    require(identifier and len(identifier)==32 and all(c in '0123456789abcdef' for c in identifier),
            'EXACT_DETACHED_LAUNCH_ID')
    return root/'supervisors'/identifier


def detach(args):
    root=args.root
    require(root.resolve()==root,'EXCLUSIVE_RUN_DIR')
    (root/'supervisors').mkdir(parents=True,exist_ok=True)
    launch=uuid4().hex
    folder=launch_path(root,launch)
    folder.mkdir()
    cmd=[sys.executable,'-B',str(HERE/'runtime.py'),'run','--mode',args.mode,'--root',str(root),'--launch-id',launch]
    if args.fixture:
        cmd+=['--fixture',args.fixture]
    if args.synthetic_timeout is not None:
        cmd+=['--synthetic-timeout',str(args.synthetic_timeout)]
    with (folder/'supervisor.log').open('xb') as log:
        child=subprocess.Popen(cmd,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,
                               start_new_session=True,env=dict(os.environ,**ENV))
    receipt=dict(launch_id=launch,pid=child.pid,argv=cmd,status='LAUNCHED',log=str(folder/'supervisor.log'))
    write(folder/'LAUNCH.json',receipt)
    print(encoded(receipt).decode().strip())
    return 0


def supervise(args,timeouts):
    folder=launch_path(args.root,args.launch_id)
    require(os.getsid(0)==os.getpid() and folder.is_dir(),'DETACHED_SESSION_OR_LAUNCH_DIR')
    status=folder/'WAIT.json'
    require(not status.exists(),'SUPERVISOR_LAUNCH_ALREADY_OBSERVED')
    write(status,dict(status='RUNNING',pid=os.getpid(),sid=os.getsid(0)))
    result=1
    try:
        result=run(args.root,args.mode,args.fixture,timeouts)
    except SystemExit as e:
        result=e.code if isinstance(e.code,int) else 1
    finally:
        write(status,dict(status='EXITED',pid=os.getpid(),sid=os.getsid(0),exit=result,
                          child_attempts=sorted(str(p.relative_to(args.root)) for phase in PHASES
                              for p in (args.root/phase/'attempts').glob('*.json'))))
    return result


def wait_detached(args):
    require(0<=args.wait_seconds<=3600,'WAIT_BOUND')
    status=launch_path(args.root,args.launch_id)/'WAIT.json'
    until=time.monotonic()+args.wait_seconds
    while True:
        observed=metadata(status) if status.exists() else None
        if observed and observed['status']=='EXITED':
            print(encoded(observed).decode().strip())
            return observed['exit']
        if time.monotonic()>=until:
            print(encoded(dict(status='WAIT_TIMEOUT',last_observed=observed,exit=None)).decode().strip())
            return 124
        time.sleep(.1)


def main():
    p=argparse.ArgumentParser()
    p.add_argument('command',choices=('run','worker','preflight','detach','wait','adopt-v1'))
    p.add_argument('--root',type=Path)
    p.add_argument('--mode',choices=('synthetic','real'),required=True)
    p.add_argument('--stage',choices=PHASES)
    p.add_argument('--binding')
    p.add_argument('--inherited-lock-fd',type=int)
    p.add_argument('--attempt',type=int)
    p.add_argument('--launch-id')
    p.add_argument('--from',dest='adopt_from',type=Path)
    p.add_argument('--wait-seconds',type=int,default=60)
    p.add_argument('--synthetic-timeout',type=float)
    p.add_argument('--fixture',choices=('pause-expected','fail-compute','pause-input','exit-after-decode','transient-compute','timeout-compute'))
    a=p.parse_args()
    require(not (a.fixture or a.synthetic_timeout) or a.mode=='synthetic','FIXTURE_ARTIFICIAL_ONLY')
    require(a.synthetic_timeout is None or 0.25<=a.synthetic_timeout<=30,'SYNTHETIC_TEST_TIMEOUT')
    timeouts=REAL_TIMEOUTS if a.mode=='real' else dict.fromkeys(PHASES,a.synthetic_timeout or 30)
    if a.command=='preflight':
        from phases import scope
        conf=scope(a.mode)
        refs=conf.get('snapshots',[])
        print(encoded(dict(status='PREFLIGHT_CONTROLS_ONLY',pid=os.getpid(),scope=a.mode,
                           code_identity=manifest_id(),bound_objects=len(refs),bound_bytes=sum(p['bytes'] for p in refs),
                           frozen_samples=len(conf.get('sample',[])),original_source_open_count=0,
                           planned_keys=conf.get('first_task',{}).get('planned_keys'),
                           rss_cap=conf['rss_bytes'],output_cap=conf['max_total_bytes'],
                           disk_reserve_bytes=conf['disk_reserve_bytes'])).decode().strip())
        return 0
    require(a.root is not None,'STAGE_RUN_ROOT_REQUIRED')
    a.root=a.root.absolute()
    if a.command=='adopt-v1':
        from adopt import adopt
        require(a.adopt_from is not None,'PREVIOUS_OWNED_RUN_REQUIRED')
        print(encoded(adopt(a.root,a.adopt_from,a.mode,timeouts)).decode().strip())
        return 0
    if a.command=='detach':
        return detach(a)
    if a.command=='wait':
        return wait_detached(a)
    if a.command=='worker':
        return worker(a)
    if a.launch_id:
        return supervise(a,timeouts)
    return run(a.root,a.mode,a.fixture,timeouts)


if __name__=='__main__':
    sys.exit(main())
