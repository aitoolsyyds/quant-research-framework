"""One local History2 job, with independently committed resumable phase outputs."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

HERE=Path(__file__).resolve().parent
PHASES=('input','expected','compute','check')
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
    for key,v in exact.items():
        member=root/phase/key
        require(member.is_file() and member.stat().st_size==v['bytes'] and not member.is_symlink(),
                f'COMMIT_MEMBER_SHAPE:{phase}:{key}')
        if phase!='input' or key=='INDEX.json':
            require(pin(member)==v,f'COMMIT_MEMBER_HASH:{phase}:{key}')
    if phase=='input' and 'INDEX.json' in exact:
        index=metadata(root/phase/'INDEX.json')
        for item in index['objects'].values():
            path=root/phase/item['copy']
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
    files=['runtime.py','phases.py','typed.py']
    return digest(encoded(bind_files(HERE,files)))


def setup(root,mode):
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
    binding=digest(encoded(dict(mode=mode,code=manifest_id(),config=config)))
    expected=dict(mode=mode,binding=binding,config=config)
    bf=root/'BINDING.json'
    if bf.exists():
        require(metadata(bf)==expected,'RUN_BINDING_CHANGED')
    else:
        write(bf,expected)
    return lock,binding


def run(root,mode,fixture):
    lock,binding=setup(root,mode)
    with lock:
        for stage in PHASES:
            if verify_commit(root,stage,binding):
                print(f'SKIP_COMMITTED {stage}',flush=True)
                continue
            if (root/'PAUSE').exists():
                print(f'PAUSED_BEFORE {stage}',flush=True)
                return 75
            folder=root/stage
            folder.mkdir(exist_ok=True)
            attempts=folder/'attempts'
            attempts.mkdir(exist_ok=True)
            tries=sorted(attempts.glob('*.json'))
            if len(tries)>MAX_RETRIES:
                print(f'RETRY_LIMIT {stage}',flush=True)
                return 2
            for receipt in tries:
                old=metadata(receipt)
                if old['state'] in ('CLAIMED','STARTED'):
                    # Lock inheritance proves the previous child is no longer
                    # executing under our run lock. Exit code was not observed.
                    write(receipt,dict(old,state='INTERRUPTED_UNOBSERVED_EXIT',exit=None))
            receipt=attempts/f'{len(tries)+1}.json'
            cmd=[sys.executable,'-B',str(HERE/'runtime.py'),'worker','--root',str(root),'--stage',stage,'--binding',binding,'--mode',mode,'--inherited-lock-fd',str(lock.fileno())]
            if fixture:
                cmd+=['--fixture',fixture]
            write(receipt,dict(state='CLAIMED',attempt=len(tries)+1,stage=stage))
            with receipt.with_suffix('.log').open('xb') as log:
                worker=subprocess.Popen(cmd,env=dict(os.environ,**ENV),stdout=log,stderr=subprocess.STDOUT,
                                        pass_fds=(lock.fileno(),))
                write(receipt,dict(state='STARTED',pid=worker.pid,argv=cmd,stage=stage))
                print(f'START {stage} {worker.pid}',flush=True)
                code=worker.wait()
            write(receipt,dict(state='EXITED',pid=worker.pid,exit=code,signal=-code if code<0 else None,argv=cmd,stage=stage))
            # A verified checkpoint wins if a child committed immediately before
            # interruption. Otherwise return the actual exit without rerunning it.
            done=verify_commit(root,stage,binding)
            if code!=0 or not done:
                return 128-code if code<0 else code or 2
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
    execute(args.root,args.stage,args.mode,run,args.fixture)
    return 0


def main():
    p=argparse.ArgumentParser()
    p.add_argument('command',choices=('run','worker','preflight'))
    p.add_argument('--root',type=Path)
    p.add_argument('--mode',choices=('synthetic','real'),required=True)
    p.add_argument('--stage',choices=PHASES)
    p.add_argument('--binding')
    p.add_argument('--inherited-lock-fd',type=int)
    p.add_argument('--fixture',choices=('pause-expected','fail-compute','pause-input','exit-after-decode'))
    a=p.parse_args()
    require(not a.fixture or a.mode=='synthetic','FIXTURE_ARTIFICIAL_ONLY')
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
    return run(a.root,a.mode,a.fixture) if a.command=='run' else worker(a)


if __name__=='__main__':
    sys.exit(main())
