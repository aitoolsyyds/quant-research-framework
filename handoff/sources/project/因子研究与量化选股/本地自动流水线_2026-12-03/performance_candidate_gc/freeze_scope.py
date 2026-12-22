"""Freeze the two already accepted bucket identities using control metadata only."""
from hashlib import sha256
import json
from pathlib import Path

from benchmark import HERE, need, write

P=HERE.parent
TASK='fiscal162.201104.201105'
ADAPTER=P/'adapters'
RUN=ADAPTER/'runs'/TASK
STATE=P/'runtime/state'
PERIODS=('201104','201105')
BUCKET=0
POLICY=ADAPTER/'production_runtime_v1/pilot_adoption_v1.json'


def pinned(path):
    need(path.resolve()==path and path.suffix=='.json' and path.stat().st_size<=8<<20,'CONTROL_ONLY')
    body=path.read_bytes()
    return dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest()),json.loads(body)


def main():
    policy,settings=pinned(POLICY)
    need(policy['sha256']=='a52cd9b4aee0396ec82c9388c3d2ff646fe4eff677be858bd30bc84f15376567'
         and settings['fiscal_pairs']==[list(PERIODS)],'EXACT_PILOT_POLICY')
    ready_pin,ready=pinned(RUN/'RESULT_READY.json')
    ex,exit_status=pinned(STATE/f'attempts/{TASK}/compute-001/exit.json')
    check,receipt=pinned(STATE/f'attempts/{TASK}/check-001/receipt.json')
    need(exit_status['native_exit']==0 and receipt['status']=='passed'
         and any(x=={'path':ready_pin['path'],'sha256':ready_pin['sha256']} for x in receipt['artifacts']),
         'ACTIVE_PILOT_OFFICIALLY_CHECKED')
    items=[]
    for period in PERIODS:
        pin,c=pinned(RUN/f'period={period}/bucket={BUCKET:02d}/commit.json')
        need(ready['commits'][period]['commits'][str(BUCKET)]==pin
             and c['bucket']==BUCKET and c['period']==period and c['keys']==7128
             and c['samples']==162 and c['states']['SOURCE_NULL']>0 and c['states']['HELD']>0
             and c['states']['FINITE']>0,'TWO_MONTH_BUCKET_AND_MISSING_STATE_WITNESS')
        items.append(dict(period=period,bucket=BUCKET,commit=pin,keys=c['keys'],samples=c['samples'],
                          typed_rows_sha256=c['typed_rows_sha256'],key_sha256=c['key_sha256'],
                          states=c['states'],parquet={k:{f:ref[f] for f in ('bytes','sha256')} for k,ref in c['files'].items()}))
    write(HERE/'REAL_SCOPE_PRESPECIFIED.json',dict(status='FROZEN_REAL_GC_BENCHMARK_SCOPE_NOT_RELEASED',
          policy=policy,ready=ready_pin,compute_exit=ex,check_receipt=check,
          scope=items,full_keys=sum(x['keys'] for x in items),independent_samples=sum(x['samples'] for x in items),
          frozen_controls=settings['adapter_controls'],historical_artifact_body_reads=0,
          real_benchmark_started=False,effects=False))
    print(json.dumps({'scope':[[x['period'],x['bucket']] for x in items],
                      'keys':sum(x['keys'] for x in items),'samples':sum(x['samples'] for x in items)}))

if __name__=='__main__':
    main()
