"""Check B108 metadata binding with actual A104 and B117 control receipts."""
import json
import os
from pathlib import Path
import sys

import handoff as h

def main():
    sandbox=h.HERE/'frozen_axes_fixture'
    sandbox.mkdir()
    meter=[]
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.npz','.gz','.arrow','.zip'} or p.name in {
                   'comparison_ticket.json','production_result.json','commit.json'}:
                meter.append(str(p))
                raise AssertionError('ONLY_EXACT_PUBLIC_AND_OWN_CONTROL_METADATA')
    sys.addaudithook(guard)
    c=h.Controls()
    base=h.A104
    raw=c.small(base/'root_index_template.json')
    index=json.loads(raw)
    jobs={(j['bucket'],j['year']):j for j in json.loads(c.small(h.PLAN/'wave_plan.json'))['ordered_jobs']}
    ready={}; inputs={}
    for b in (3,4):
        home=h.NUM/'B_MONTH61后续60桶通用独立预期准备_v101'/'wave_03_04_public_v116'/f'bucket_{b:02}'
        rp=home/'EXPECTED_READY.json'
        p,r=c.exact(rp,{3:'b868a183571f6b227feec9a9f72d571e8f5ca67a2c8fa5b55fbb2154e302793d',
            4:'e3b064d016f1624d3ea49b73ac7808a0f69126c3ca8b2d5399cbfeda92bc4677'}[b])
        ready[str(b)]=r
        only=[f for f in json.loads(p)['files'] if f['path']==str(home/'verified_input_v1/input_receipt.json')]
        assert len(only)==1
        inputs[str(b)]=only[0]
    candidate=[(3,2010),(4,2010),(3,2025),(4,2025)]
    refs=[]
    for b,y in candidate:
        job=jobs[b,y]
        e,inp=ready[str(b)],inputs[str(b)]
        r=job['release_template']|dict(real_factor_execution_released=True,
            independent_expectations_sha256=e['sha256'],independent_input_acceptance_sha256=inp['sha256'],
            independent_expectations_path=e['path'],independent_numeric_samples=1464,
            stop_before_efficacy=True,efficacy_started=False)
        target=sandbox/f'artificial_annual_release_{b:02}_{y}.json'
        refs.append(h.atomic(target,r)|dict(bucket=b,year=y,keys=job['expected_keys']))
    idx=h.atomic(sandbox/'artificial_wave_release.json',index|dict(status='A101_EXACT_WAVE_JOBS_RELEASED',
          releases=refs,bucket_independent_expected_ready=ready,bucket_independent_input_acceptance=inputs))
    w=h.engine(c,{},dict(path='UNUSED',sha256='UNUSED'),candidate[0],{},index['archive'],sandbox)
    w.CTL=sandbox
    b93=w.load_engine()
    _,v0=b93.prior_binding().setup()
    _,ax,boot=v0.load_b72()
    controls=ax.Control()
    checks=[]
    for b,y in candidate:
        x=w.freeze_inputs(controls,idx,b,y,ready[str(b)]['sha256'])
        job=jobs[b,y]
        assert (x['summary']['full_keys'],x['summary']['sample_keys'],x['summary']['parts'])==(
                job['expected_keys'],job['oracle_anchor_count'],job['microbatches'])
        assert x['summary']['full_sha']==job['expected_key_sha256'] and x['summary']['sample_sha']==job['oracle_anchor_sha256']
        checks.append(dict(bucket=b,year=y,full_keys=x['summary']['full_keys'],
                           samples=x['summary']['sample_keys'],parts=x['summary']['parts']))
    assert not meter
    result=h.atomic(h.HERE/'frozen_axes_test_result.json',dict(status='A104_B117_CONTROL_BINDING_PASS',pid=os.getpid(),
        checks=checks,real_payload_opens=0,production_result_opens=0,independent_expectation_body_opens=0,
        numeric_calls=0,control_bytes=c.bytes+controls.bytes+boot,effects=False))
    print(json.dumps(dict(pid=os.getpid(),checks=checks,receipt=result),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
