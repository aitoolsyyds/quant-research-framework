"""Prove the instrumented adapter preserves committed canonical wire on public prices."""
import json
import os
from pathlib import Path

from probe import BOUNDARY,HERE,instrumented_calculate,require,wire


def main():
    base=BOUNDARY.frozen_base()
    previous=BOUNDARY.PRIOR/'public_final'
    ready=base.obj(base.pin(previous/'produced/READY.json'))
    mock=BOUNDARY.PRIOR.parent/'price_production_real/mock_request_v3.json'
    req=base.obj(base.pin(mock))
    req.update(year=ready['year'],bucket=ready['bucket'],component_keys=ready['expected'],
               target_sha256=ready['target_sha256'],input_manifest_sha256=ready['input_manifest_sha256'],
               input_complete=base.pin(previous/'INPUT_COMPLETE.json'),native_index=base.pin(previous/'native_index.json'),
               calendar=base.pin(previous/'calendar.json'),parts=ready['prepared_once'],
               endpoint_block=2,stc_profile=ready['stc_profile'],disk_reserve=8<<30,
               rss_cap=1<<30,output_cap=32<<20)
    expected=base.obj(base.pin(previous/'expected_before_calculate.json'))
    native=700035
    days=sorted({x['key'][0] for x in expected['expected_rows']})
    apps=[next(dict(observation_session=day,score_at=r['signal_available_at'],
                   qualification_asof_at=r['qualification_asof_at'],quote_ready_at=r['qualification_asof_at'])
               for r in expected['expected_rows'] if r['key'][0]==day) for day in days]
    metrics=[]
    result=instrumented_calculate(req,HERE/'synthetic_probe',appointments=apps,targets={native:days},
                                  sink=metrics.append)
    def canonical(ready):
        return [(base.obj(ref)['keys'],base.obj(ref)['canonical'])
                for ref in ready['files'] if Path(ref['path']).name=='COMMIT.json']
    require(result['expected']==ready['expected']==632 and canonical(result)==canonical(ready),
            'INSTRUMENTATION_PRESERVES_ALL_CANONICAL_ROWS')
    stages=[m['stage'] for m in metrics]
    require(stages.count('recursive_calculation')==2 and stages.count('certificate_json_serialize')==2
            and stages.count('finite_calculation')==1 and stages.count('parquet_write')==7
            and stages.count('verified_native_frames')==stages.count('published_wire_roundtrip')==1
            and all(m['returned'] for m in metrics) and stages[-1]=='total_producer','ALL_MEASUREMENT_PHASES')
    report=dict(pid=os.getpid(),structure=632,canonical_unchanged=True,stages=metrics,
                actual_quote_reads=0,effects=False)
    with (HERE/'synthetic_result.json').open('xb') as f:
        f.write(wire(report)+b'\n')
    print(f"synthetic probe PID={report['pid']}, rows=632, exact canonical, stages={len(stages)}",flush=True)


if __name__=='__main__':
    main()
