"""Exercise the inherited scheduler with two artificial bucket lanes and actual local locks."""
from pathlib import Path
from types import SimpleNamespace
import argparse,fcntl,json,os,subprocess,sys

from entry import HOME,load_worker,with_failure_receipt
ROOT=HOME/'artificial_scheduler'
AUTH='ARTIFICIAL_C99_AUTHORITY'

def mock_lane(mode):
    worker=load_worker()
    worker.H=ROOT
    worker.ROOT=ROOT/'buckets'
    ids=[1,2,3,5]
    plan=dict(lanes=[[1,3,5],[2]],caps=dict(output_each=1<<20,output_total=16<<20,reserve=1<<20))
    meta={i:dict(bucket=i,keys=107,key_sha256=f'artificial-key-{i}',lane=int(i==2)) for i in ids}
    actual={i:dict(bucket=i,expected_keys=107,targets=[dict(native=i)],parts=[]) for i in ids}
    worker.set_up=lambda:(plan,'artificial',SimpleNamespace(),actual,meta)
    worker.authority=lambda *_:AUTH
    def real(c,root,authority,resume):
        assert authority==AUTH
        k=c.bucket['bucket']
        q=root/('checkpoint_recovery' if resume else 'run1')
        q.mkdir()
        (q/'fixture_mode.txt').write_text('CHECKPOINT_ONLY' if resume else 'ARTIFICIAL_NEW')
        if k==3 and not resume:
            (q/'window_manifest.json').write_text('{}')
            (q/'window.parquet').write_bytes(b'SYNTHETIC PLACEHOLDER ONLY')
            raise ValueError('ARTIFICIAL_LOCAL_INJECTED_FAILURE')
        (q/'result.json').write_text(json.dumps(dict(keys=107,key_sha256=meta[k]['key_sha256'])))
        return int(k==5)
    worker.real=with_failure_receipt(real)
    sys.argv=['artificial_worker.py',*mode]
    return worker.main()

def verify():
    ROOT.mkdir(exist_ok=False)
    def launch(*args):
        return subprocess.Popen([sys.executable,'-B','-u',__file__,'--mock',*args],
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    def finish(proc,name,expected):
        stdout,_=proc.communicate(timeout=20)
        (ROOT/f'{name}.log').write_text(stdout)
        if proc.returncode!=expected:
            raise AssertionError((name,proc.returncode,stdout))
        return proc.pid,stdout
    lane0=launch('--lane','0'); lane1=launch('--lane','1')
    l0,text0=finish(lane0,'lane0',2); l1,_=finish(lane1,'lane1',0)
    assert 'ARTIFICIAL_LOCAL_INJECTED_FAILURE' in text0
    for i in (1,2,5): assert (ROOT/f'buckets/bucket_{i:02d}/bucket_commit.json').is_file()
    assert not (ROOT/'buckets/bucket_03/bucket_commit.json').exists()
    failure=json.loads((ROOT/'buckets/bucket_03/run1_failure.json').read_bytes())
    assert failure['bucket']==3 and failure['resume'] is False and 'ARTIFICIAL_LOCAL_INJECTED_FAILURE' in failure['traceback']
    initial_result=ROOT/f'lane_0_{l0}_result.json'
    rows=json.loads(initial_result.read_bytes())['records']
    assert [(r['bucket'],r['status']) for r in rows]==[(1,'COMPLETE_MATCH'),
        (3,'FAILED_RETAINED_NO_CACHE_REOPEN'),(5,'COMPLETE_LITERAL_DIFF')]
    base=ROOT/'buckets/bucket_01/bucket_commit.json'
    before=base.stat().st_mtime_ns
    r1,_=finish(launch('--lane','0'),'restart_lane0',2)
    rereport=json.loads((ROOT/f'lane_0_{r1}_result.json').read_bytes())['records']
    assert [r['status'] for r in rereport]==['ALREADY_COMMITTED',
        'EXISTING_UNCOMMITTED_RETAINED_NO_CACHE_REOPEN','COMPLETE_LITERAL_DIFF']
    assert base.stat().st_mtime_ns==before
    rc,_=finish(launch('--resume-bucket','3'),'checkpoint_resume',0)
    assert (ROOT/'buckets/bucket_03/checkpoint_recovery/fixture_mode.txt').read_text()=='CHECKPOINT_ONLY'
    assert (ROOT/'buckets/bucket_03/run1/window.parquet').read_bytes()==b'SYNTHETIC PLACEHOLDER ONLY'
    with (ROOT/'buckets/lane_0.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        blocked,text=finish(launch('--lane','0'),'lock_conflict',1)
    assert 'C98_LANE_ALREADY_RUNNING' in text
    report=dict(pid=os.getpid(),workers=dict(started_lane0=l0,started_lane1=l1,restart=r1,
        checkpoint=rc,lock_conflict=blocked),
        checks=['two actual scheduler lanes','local failure receipt survives and later bucket runs',
        'numeric issue persists','completed commit unchanged on restart',
        'missing commit does not reopen input','checkpoint-only recovery',
        'lane lock refuses a competing worker'],underlying_cache_reads=0,real_calc_calls=0)
    (HOME/'scheduler_check.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(report,flush=True)
if __name__=='__main__':
    if '--mock' in sys.argv:
        i=sys.argv.index('--mock')
        raise SystemExit(mock_lane(sys.argv[i+1:]))
    verify()
