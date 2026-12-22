"""Finite test driver; all scheduling, completion and recovery use the public CLI."""
from pathlib import Path
import hashlib, json, os, pstats, signal, statistics, subprocess, time

H=Path(__file__).resolve().parent
SM=H/'.venv/bin/snakemake'
ENV=os.environ|{k:'2'for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS']}
RESULT=json.loads((H/'NATIVE_RESULT.json').read_text()) if (H/'NATIVE_RESULT.json').exists() else {'engine':'snakemake 9.27.2','benchmark':[],'tests':{},'model_calls_in_driver':0}
if RESULT.get('error'):
    RESULT.setdefault('retained_harness_failures',[]).append(RESULT.pop('error'))
RESULT['status']='RUNNING'

def save():
    (H/'NATIVE_RESULT.json').write_text(json.dumps(RESULT,ensure_ascii=False,indent=2)+'\n')

def argv(folder,mode,targets=()):
    return [str(SM),*targets,'--snakefile',str(H/'Snakefile'),'--directory',str(folder),'--cores','1',
            '--scheduler','greedy','--rerun-incomplete','--config',f'mode={mode}']

def run(folder,mode,expected=0,name='run',targets=()):
    folder.mkdir(parents=True,exist_ok=True);command=argv(folder,mode,targets);start=time.perf_counter()
    with(folder/f'{name}.log').open('w')as log:
        child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,env=ENV,start_new_session=True)
        (folder/f'{name}.launch.json').write_text(json.dumps({'pid':child.pid,'argv':command,'time':time.time()}))
        try:code=child.wait(timeout=300)
        except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGTERM);code=child.wait(timeout=20);raise
    receipt={'native_exit':code,'seconds':time.perf_counter()-start,'source':'OWN_SUBPROCESS_WAIT','argv':command}
    (folder/f'{name}.exit.json').write_text(json.dumps(receipt,indent=2)+'\n')
    assert code==expected,(folder,code,(folder/f'{name}.log').read_text()[-2500:])
    if expected==0 and not targets:
        checks=[json.loads((folder/f'checks/{i}.json').read_text())for i in range(1,5)]
        assert all(x['status']=='passed'for x in checks)and sum(x['keys']for x in checks)==759
        receipt['keys']=sum(x['keys']for x in checks)
        receipt['finite_numeric_cases']=sum(x['finite_numeric_cases']for x in checks)
    return receipt

def files(folder):
    return {str(p.relative_to(folder)):{'sha':hashlib.sha256(p.read_bytes()).hexdigest(),'mtime':p.stat().st_mtime_ns}
            for kind in ['values','checks']for p in (folder/kind).glob('*.json')}

def interruption(kind):
    folder=H/'runs'/kind
    if not folder.exists():
        folder.mkdir();run(folder,'batch',name='first_part',targets=['checks/1.json'])
        (folder/'confirmed_before_interrupt.json').write_text(json.dumps(files(folder),indent=2))
        (folder/'FAULT_ONCE').touch();command=argv(folder,'batch');start=time.perf_counter()
        with(folder/'interrupted.log').open('w')as log:
            p=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,env=ENV,start_new_session=True)
            until=time.monotonic()+100;marker=folder/'INTERRUPTION_READY.json'
            while not marker.exists():
                assert p.poll()is None and time.monotonic()<until,'fault job did not start'
                time.sleep(.05)
            native=json.loads(marker.read_text())['pid']
            observed=subprocess.check_output(['ps','-p',str(native),'-o','pid=,lstart=,command='],text=True).strip()
            assert str(H/'operation.py')in observed
            (folder/'interrupted_partial_evidence.txt').write_bytes((folder/'values/2.json').read_bytes())
            if kind in ['pause_resume','pause_default']:p.send_signal(signal.SIGINT)
            else:os.kill(native,signal.SIGKILL)
            code=p.wait(timeout=60)
        assert code!=0
        (folder/'interrupted.exit.json').write_text(json.dumps({'native_exit':code,'source':'OWN_SUBPROCESS_WAIT',
            'fault_worker_pid':native,'identity_before_signal':observed,'seconds':time.perf_counter()-start},indent=2))
    else:
        old=json.loads((folder/'interrupted.exit.json').read_text());code=old['native_exit'];native=old['fault_worker_pid']
        assert code!=0 and not (folder/'resumed.exit.json').exists()
    retained={k:v for k,v in files(folder).items() if k in ['values/1.json','checks/1.json']}
    assert len(retained)==2
    assert hashlib.sha256((folder/'values/1.json').read_bytes()).hexdigest()==json.loads((folder/'checks/1.json').read_text())['payload_sha256']
    before_resume=files(folder)
    partial=folder/'values/2.json'
    if kind in ['pause_resume','pause_default']:assert partial.exists()
    else:assert not partial.exists(),'native default must remove the known-failed output'
    (folder/'before_resume_snapshot.json').write_text(json.dumps(before_resume,indent=2))
    result=run(folder,'batch',name='resumed')
    after=files(folder)
    assert all(after[k]==v for k,v in retained.items()),'previously checked partition changed'
    # Every already finished payload/check from the interrupted attempt must also be retained.
    assert all(after[k]==v for k,v in before_resume.items()if k!='values/2.json')
    events=[json.loads(x)for x in (folder/'events.jsonl').read_text().splitlines()]
    completed={part:sum(e['phase']=='compute'and e['part']==part for e in events)for part in ['1','2','3','4']}
    assert all(completed[p]==1 for p in ['1','3','4']) and completed['2'] in [1,2]
    return dict(interrupted_exit=code,real_fault_worker=native,retained_partitions_unchanged=True,
                compute_completions=completed,resumed=result,native_engine_recovery=True)

def main():
    save()
    # A profile run is excluded from timed comparisons.
    profile=H/'runs/profile_v2'
    if not (profile/'profile_original_1.prof').exists():
        profile.mkdir();(profile/'PROFILE').touch();run(profile,'original',name='profile',targets=['checks/1.json'])
    stat=pstats.Stats(str(profile/'profile_original_1.prof'))
    entries=sorted([(v[3],k[0],k[2],v[1])for k,v in stat.stats.items()],reverse=True)[:15]
    RESULT['profile_top_cumulative']=entries;save()
    for repeat in range(5):
        for mode in (['original','batch']if repeat%2==0 else ['batch','original']):
            if any(x['repeat']==repeat and x['mode']==mode for x in RESULT['benchmark']):continue
            folder=H/'runs'/f'bench_{repeat}_{mode}'
            r=run(folder,mode)
            RESULT['benchmark'].append(dict(repeat=repeat,mode=mode,**r));save()
    for repeat in range(5):
        a=H/'runs'/f'bench_{repeat}_original';b=H/'runs'/f'bench_{repeat}_batch'
        for part in range(1,5):
            aa=json.loads((a/f'values/{part}.json').read_text());bb=json.loads((b/f'values/{part}.json').read_text())
            for x,y in zip(aa['rows'],bb['rows']):
                xr=x.pop('raw');yr=y.pop('raw');assert x==y
                assert xr==yr or xr is not None and yr is not None and abs(xr-yr)<=1e-12+1e-10*abs(xr)
    RESULT['tests']['same_output_and_metadata']=True;save()
    for kind in ['pause_resume','worker_crash_default']:
        if kind in RESULT['tests']:continue
        RESULT['tests'][kind]=interruption(kind);save()
    folder=H/'runs/bench_0_batch';before=files(folder)
    count=len((folder/'events.jsonl').read_text().splitlines())
    RESULT['tests']['idempotent']=run(folder,'batch',name='idempotent')
    assert files(folder)==before and len((folder/'events.jsonl').read_text().splitlines())==count
    RESULT['tests']['idempotent']['new_compute_or_check_jobs']=0;save()
    folder=H/'runs/invalid_numeric';folder.mkdir();(folder/'CORRUPT').touch()
    RESULT['tests']['invalid_numeric']=run(folder,'batch',expected=1,targets=['checks/1.json'])
    assert not(folder/'checks/1.json').exists()
    assert 'INDEPENDENT_CHECK_FAILED'in(folder/'run.log').read_text()
    RESULT['tests']['invalid_numeric']['rejected']=True
    times={m:[r['seconds']for r in RESULT['benchmark']if r['mode']==m]for m in ['original','batch']}
    RESULT['summary']={m:{'runs':len(v),'median_seconds':statistics.median(v),'range_seconds':[min(v),max(v)]}for m,v in times.items()}
    RESULT['speedup']=statistics.median(times['original'])/statistics.median(times['batch'])
    RESULT['reduction_percent']=(1-1/RESULT['speedup'])*100
    RESULT['status']='PASSED_SCOPED_NATIVE_ENGINE_VALIDATION'
    RESULT['full_production_resumed']=False;RESULT['scope']='WMA30, 3 securities, 2020, 759 keys; not 527 indicators'
    save();print(json.dumps({'status':RESULT['status'],'summary':RESULT['summary'],'speedup':RESULT['speedup']}))

if __name__=='__main__':
    try:main()
    except BaseException as e:
        RESULT['status']='FAILED_RETAINED';RESULT['error']=repr(e);save();raise
