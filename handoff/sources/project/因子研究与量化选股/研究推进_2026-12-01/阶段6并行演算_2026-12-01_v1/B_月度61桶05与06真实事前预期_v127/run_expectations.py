"""Run the unchanged B101 three-stage CLI under a pinned two-bucket release."""
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
B101=NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
PHASES={'input':'verified_input_v1/input_receipt.json',
        'expected':'expected_v1/oracle_receipt.json',
        'readback':'expected_v1/readback_receipt.json'}
MIB=2**20

def need(t,reason):
    if not t:
        raise ValueError(reason)

def pinned(ref):
    p=Path(ref['path'])
    need(p==p.resolve() and p.is_file(),'CANONICAL_PIN:'+p.name)
    b=p.read_bytes()
    need((len(b),sha256(b).hexdigest())==(ref['bytes'],ref['sha256']),'EXACT_PIN:'+p.name)
    return b

def emit(value):
    line=json.dumps(value,ensure_ascii=False,sort_keys=True)
    with (HERE/'native_stages.ndjson').open('a',encoding='utf-8') as f:
        f.write(line+'\n')
        f.flush()
        os.fsync(f.fileno())
    print(line,flush=True)

def main(p,h):
    need(p.parent==CTL and p==p.resolve() and p.suffix=='.json','ORIGINAL_CONTROLLER_INDEX_ONLY')
    b=p.read_bytes()
    need(sha256(b).hexdigest()==h,'EXACT_CONTROLLER_INDEX_HASH')
    index=json.loads(b)
    need(index['parallel_processes']==1 and index['effects'] is index['production_released'] is False,
         'ONLY_SERIAL_EXPECTATION_PREPARATION')
    stages=[]
    seen=set()
    control_read_sum=len(b)
    for ref in index['releases']:
        release_raw=pinned(ref)
        release=json.loads(release_raw)
        n=release['bucket']
        scope_ref=release['scope']
        scope_path=Path(scope_ref['path'])
        own=scope_path.parent
        origin=release['public_scope_origin']
        need(Path(ref['path']).parent==CTL and n not in seen and own.name==f'bucket_{n:02}'
            and own.parent.parent==B101 and scope_path.name=='prespecified_scope.json'
            and release['status']=='RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'
            and Path(release['adapter']['path'])==B101/'adapter.py'
            and release['phases']==list(PHASES) and release['max_parallel_processes']==1 and release['threads']==2
            and release['effects'] is release['original_source_opens'] is release['production_result_opens'] is False,
            'EXACT_BUCKET_RELEASE_AND_SCOPE')
        scope_raw=pinned(scope_ref)
        public_raw=pinned(origin)
        code=pinned(release['adapter'])
        control_read_sum+=sum(map(len,(release_raw,scope_raw,public_raw,code)))
        scope=json.loads(scope_raw)
        need(release['control_scope_copied_identically'] is True and scope_raw==public_raw
            and scope['bucket']==n and set(scope['years'])=={str(y) for y in range(2010,2026)}
            and not scope['pending_overlay_years'] and release['prepared_parts']==scope['exact_prepared_parts']
            and release['public_reference_pins']==scope['public_reference_pins']
            and release['budgets']==dict(encoded_prepared=scope['expected_read_bytes'],decoded_arrow=256*MIB,
                                       output=64*MIB,rss=1024*MIB,reserve=8*1024*MIB)
            and sorted(x.name for x in own.iterdir())==['prespecified_scope.json'],
            'ORIGINAL_SCOPE_BYTES_AND_FRESH_OUTPUT')
        need(shutil.disk_usage(own).free>=release['budgets']['reserve'],'MINIMUM_DISK_RESERVE')
        seen.add(n)
        stages.append((n,ref,own,scope,release['adapter']))
    need(len(stages)==2 and [x[0] for x in stages]==sorted(seen) and 
         sum(x[3]['expected_read_bytes'] for x in stages)==index['prepared_once_bytes']
         and sum(x[3]['independent_samples'] for x in stages)==index['independent_samples']
         and sum(x[3]['full_structure_keys'] for x in stages)==index['full_keys'],'EXACT_SCOPE_TOTAL')
    with (HERE/'native_stages.ndjson').open('x',encoding='utf-8'):
        pass
    emit(dict(event='WRAPPER_START',pid=os.getpid(),index_sha256=h,buckets=sorted(seen),
              preflight_control_read_bytes=control_read_sum,parallel=1))
    failures=[]
    for n,ref,own,scope,adapter in stages:
        for phase,leaf in PHASES.items():
            path=HERE/f'bucket_{n:02}_{phase}.log'
            argv=[sys.executable,'-B','-u',adapter['path'],'--'+phase,str(n),ref['path'],ref['sha256']]
            with path.open('xb') as log:
                p=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT)
                emit(dict(event='START',bucket=n,phase=phase,pid=p.pid,argv=argv,log=str(path)))
                code=p.wait()
            present=(own/leaf).is_file()
            qty=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
            record=dict(event='EXIT',bucket=n,phase=phase,pid=p.pid,exit=code,
                        receipt=str(own/leaf),receipt_present=present,children_max_rss_bytes=qty,log=str(path))
            emit(record)
            if code or not present:
                failures.append(record)
                break
    exit=int(bool(failures))
    emit(dict(event='WRAPPER_EXIT',pid=os.getpid(),exit=exit,failures=failures))
    return exit

if __name__=='__main__':
    if len(sys.argv)!=3:
        raise SystemExit('run_expectations.py EXACT_CONTROLLER_INDEX SHA')
    raise SystemExit(main(Path(sys.argv[1]),sys.argv[2]))
