"""Watch only the adopted A110 wave, reusing frozen B121 and B120 receipt validation."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A110=CTL/'A110月度61桶05与06全16年实际演算放行索引_v1.json'
INDEX_SHA='55a28888aa4ead5fca35eb5f72aea2450053bf9ff0c79dbc2d7cdad52afe9c8b'
POLICY_SHA='b654d4bbe0a151256e41fccb43af013d787a77856ae7e4dc8ede2f5496eab73e'
B120=NUM/'B_月度61桶03与04实际波内独验_v120'
B120_MAN='2bd1acef258c0ce200df5865997344d0c247afe703c02827a5cfa8ede6e3ffab'
SLOTS=tuple(f'{b:02}_{y}' for y in range(2010,2026) for b in (5,6))

def need(c,reason):
    if not c:
        raise ValueError(reason)

def pin(p,b):
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())

def exact(ref):
    p=Path(ref['path'])
    need(p==p.resolve() and p.stat().st_size==ref['bytes'],'ONLY_CANONICAL_PIN')
    b=p.read_bytes()
    need(pin(p,b)==ref,'EXACT_SHA_BYTE_AND_PATH')
    return b

def receipt_monitor():
    m=B120/'delivery_manifest.json'
    b=m.read_bytes()
    need(sha256(b).hexdigest()==B120_MAN,'B120_FROZEN_MONITOR_MANIFEST')
    p=B120/'monitor_wave.py'
    prior,=[r for r in json.loads(b)['own'] if r['path']==str(p)]
    module=ModuleType('_b128_b120_receipt')
    module.__file__=str(p)
    exec(compile(exact(prior),str(p),'exec'),vars(module))
    module.HASH=INDEX_SHA
    module.HERE=HERE
    return module

def main():
    idx_ref=dict(path=str(A110),bytes=15846,sha256=INDEX_SHA)
    idx=json.loads(exact(idx_ref))
    choice=idx['comparison']
    need(idx['status']=='A101_EXACT_WAVE_JOBS_RELEASED' and idx['archive']=='a110_b05_b06_2010_2025'
         and idx['keys']==834785 and idx['samples']==46848 and idx['effect_authorized'] is False
         and choice['max_parallel']==1 and choice['automatic_numeric_comparison_authorized'] is True
         and choice['efficacy'] is False,'EXACT_A110_RELEASE')
    pref=choice['wave_policy']
    policy=json.loads(exact(pref))
    need(pref['bytes']==3145 and pref['sha256']==POLICY_SHA and policy['buckets']==[5,6]
         and policy['years']==list(range(2010,2026)) and policy['max_parallel_comparators']==1
         and policy['threads']==2 and policy['caps']==dict(encoded=2**25,arrow=2**28,control=2**26,rss=2**30,output=2**26)
         and policy['disk_reserve']==8*2**30 and policy['effects'] is False,'ORIGINAL_A110_RESOURCE_BOUNDARY')
    jobs={f"{x['bucket']:02}_{x['year']}":x for x in idx['releases']}
    need(len(jobs)==len(idx['releases'])==32 and set(jobs)==set(SLOTS),'ONLY_32_EXACT_BUCKET_YEARS')
    root=Path(idx['A104_manifest']['path']).parent/'runs'/idx['archive']
    entry=Path(choice['comparator']['path'])
    exact(choice['comparator'])
    dest=entry.parent/f"wave_{idx['archive']}"
    need(root==root.resolve() and dest==dest.resolve(),'ONLY_RELEASED_ARCHIVES')
    helper=receipt_monitor()
    with (HERE/'wave_events.ndjson').open('x',encoding='utf-8'):
        pass
    helper.emit(event='MONITOR_START',pid=os.getpid(),root_index=idx_ref,policy=pref,scope=32,effects=False)
    after_drains=set()
    harvested={}
    seq=0
    while True:
        tickets={k for k in SLOTS if (root/f'job_{k}'/'comparison_ticket.json').is_file()}
        added=sorted(tickets-after_drains)
        if added:
            seq+=1
            f=HERE/f'drain_{seq:02}.log'
            argv=[sys.executable,'-B','-u',str(entry),'--drain',str(A110),INDEX_SHA]
            with f.open('xb') as log:
                p=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT)
                helper.emit(event='DRAIN_START',sequence=seq,pid=p.pid,initial_tickets=added,log=str(f),argv=argv)
                rc=p.wait()
            helper.emit(event='DRAIN_EXIT',sequence=seq,pid=p.pid,exit=rc,log=str(f))
            # A ticket may arrive while the frozen drain is already handling the wave.
            after_drains.update(added)
            after_drains.update(k for k in SLOTS if (dest/f'{k}_end.json').is_file() and k in tickets)
        for k in SLOTS:
            p=dest/f'{k}_end.json'
            if k not in harvested and p.is_file():
                try:
                    row=helper.comparison_summary(dest,k,p)
                    if row['status']=='VERIFIED':
                        need(row['full_keys']==jobs[k]['keys'] and row['sample_keys']==1464,
                             'EXACT_A110_ANNUAL_KEYS')
                except (KeyError,ValueError,OSError) as exc:
                    row=dict(slot=k,status='LOCAL_RECEIPT_CHECK_FAILED',error=repr(exc))
                harvested[k]=row
                record=helper.save(f'{k}_checked.json',row)
                helper.emit(event='ANNUAL_RECEIPT',slot=k,status=row['status'],
                     keys=row.get('full_keys'),samples=row.get('sample_keys'),result=record)
        final=root/'production_summary.json'
        if final.is_file() and (root/'RESULT_READY.json').is_file():
            actual={k for k in SLOTS if (root/f'job_{k}'/'comparison_ticket.json').is_file()}
            if not actual<=after_drains:
                continue
            producer,producer_ref=helper.read(final)
            break
        time.sleep(5)
    passed=[harvested[k] for k in SLOTS if k in harvested and harvested[k]['status']=='VERIFIED']
    failed=[harvested[k] for k in SLOTS if k in harvested and harvested[k]['status']!='VERIFIED']
    missing=[k for k in SLOTS if k not in harvested]
    keys=sum(x['full_keys'] for x in passed)
    samples=sum(x['sample_keys'] for x in passed)
    ok=(len(passed),keys,samples)==(32,834785,46848)
    outcome=helper.save('wave_comparison_summary.json',dict(status='B128_COMPLETE_PASS' if ok else 'B128_PARTIAL_OR_FAILED_RETAINED',
         root_index=idx_ref,policy=pref,production_terminal=producer_ref,production_status=producer['status'],
         production_failure_slots=producer.get('failures',[]),results=passed,failed=failed,missing=missing,verified=len(passed),
         available_tickets=len(actual),total_verified_keys=keys,total_verified_samples=samples,
         monitor_payload_reads=0,expectation_recomputed=False,effects=False))
    helper.emit(event='MONITOR_EXIT',pid=os.getpid(),exit=int(not ok),summary=outcome,verified=len(passed),
           missing=missing)
    return int(not ok)

if __name__=='__main__':
    raise SystemExit(main())
