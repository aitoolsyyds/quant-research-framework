"""Run two adopted B101 scopes serially and preserve phase stdout/exit."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
AUTH=CTL/'B106月度61桶01与02事前独立预期放行索引_v1.json'
SHA='3a60e713967c429cbc2ca657ee014e6ceab0ae46d04aa76e1f6a9dc2792fd86b'

def checksum(raw):
    return hashlib.sha256(raw).hexdigest()

def data(p, digest, size=None):
    b=p.read_bytes()
    assert (size is None or len(b)==size) and checksum(b)==digest
    return json.loads(b)

def main():
    index=data(AUTH,SHA,834)
    assert index['status']=='SCOPED_CORRECTNESS_PREPARATION_RELEASE' and index['parallel_processes']==1
    assert index['effects'] is False and (index['total_samples'],index['full_structure_keys'],
                                          index['prepared_once_bytes'])==(46848,1000339,105354961)
    print(json.dumps(dict(wrapper_pid=os.getpid(),phases_per_bucket=3,buckets=[1,2])),flush=True)
    initial=time.monotonic()
    all_runs=[]
    failed=False
    with (H/'native_run_journal.ndjson').open('x') as journal:
        for bucket,entry in zip((1,2),index['releases'],strict=True):
            p=Path(entry['path'])
            assert p.parent==CTL
            release=data(p,entry['sha256'],entry['bytes'])
            assert release['bucket']==bucket and release['phases']==['input','expected','readback']
            out=Path(release['scope']['path']).parent
            adapter=Path(release['adapter']['path'])
            assert adapter.parent==N/'B_MONTH61后续60桶通用独立预期准备_v101'
            assert checksum(adapter.read_bytes())==release['adapter']['sha256']
            assert not (out/'verified_input_v1').exists() and not (out/'expected_v1').exists()
            for mode in release['phases']:
                cmd=[sys.executable,'-B',str(adapter),'--'+mode,str(bucket),str(p),entry['sha256']]
                logfile=H/f'bucket_{bucket:02}_{mode}.log'
                t=time.monotonic()
                with logfile.open('xb') as dest:
                    child=subprocess.Popen(cmd,stdout=dest,stderr=subprocess.STDOUT)
                    event=dict(bucket=bucket,mode=mode,pid=child.pid,log=str(logfile),command=cmd)
                    began=event|{'status':'STARTED'}
                    print(json.dumps(began,ensure_ascii=False),flush=True)
                    journal.write(json.dumps(began,ensure_ascii=False)+'\n');journal.flush()
                    code=child.wait()
                ended=event|dict(status='EXITED',exit_code=code,seconds=time.monotonic()-t)
                print(json.dumps(ended,ensure_ascii=False),flush=True)
                journal.write(json.dumps(ended,ensure_ascii=False)+'\n');journal.flush()
                all_runs.append(ended)
                if code:
                    failed=True
                    print(logfile.read_text()[-4500:],flush=True)
                    break
    with (H/'native_terminal.json').open('x') as f:
        json.dump(dict(wrapper_pid=os.getpid(),wall_seconds=time.monotonic()-initial,
              exit_code=int(failed),status='FAILED_PHASE_PRESERVED' if failed else 'ALL_PHASES_COMPLETED',
              release_index_sha256=SHA,serial=True,runs=all_runs),f,ensure_ascii=False,indent=2)
        f.write('\n')
    return int(failed)

if __name__=='__main__':
    raise SystemExit(main())

