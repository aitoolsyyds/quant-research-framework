"""Compare the matched producer adapter end to end before granting any market access."""
import json
import os

from compare import HERE,base,parts,probe,require,run_candidate,wire


def main():
    old=probe.BOUNDARY.PRIOR/'public_final'
    ready=base.obj(base.pin(old/'produced/READY.json'))
    req=base.obj(base.pin(probe.BOUNDARY.PRIOR.parent/'price_production_real/mock_request_v3.json'))
    req.update(year=ready['year'],bucket=ready['bucket'],component_keys=ready['expected'],
               target_sha256=ready['target_sha256'],input_manifest_sha256=ready['input_manifest_sha256'],
               input_complete=base.pin(old/'INPUT_COMPLETE.json'),native_index=base.pin(old/'native_index.json'),
               calendar=base.pin(old/'calendar.json'),parts=ready['prepared_once'],endpoint_block=1,
               stc_profile=ready['stc_profile'],disk_reserve=8<<30,rss_cap=1<<30,output_cap=32<<20)
    gold=base.obj(base.pin(old/'expected_before_calculate.json'))
    native=700035
    days=sorted({x['key'][0] for x in gold['expected_rows']})
    apps=[next(dict(observation_session=day,score_at=r['signal_available_at'],
                   qualification_asof_at=r['qualification_asof_at'],quote_ready_at=r['qualification_asof_at'])
               for r in gold['expected_rows'] if r['key'][0]==day) for day in days]
    out=HERE/'public_wire'
    out.mkdir()
    prior=[]
    original=probe.instrumented_calculate(req,out/'baseline',appointments=apps,targets={native:days},sink=prior.append)
    after=[]
    optimized,reuse=run_candidate(req,out/'candidate',appointments=apps,targets={native:days},sink=after.append)
    require(optimized['expected']==original['expected']==632 and
            parts(optimized,out/'candidate')==parts(original,out/'baseline')
            and original['observed']==optimized['observed'],'EXACT_MATCHED_WIRE')
    require([x['endpoints'][0] for x in after if x['stage']=='recursive_calculation']==list(reversed(days)),
            'EVALUATED_LATEST_FIRST_AND_COMMITTED_SAME_IDENTITIES')
    require(all(reuse[k+'_hits'] for k in ('ht','rsi','stc')),'ACTUAL_REUSE_ALL_EXPECTED_NUMERIC_TRAJECTORIES')
    result=dict(pid=os.getpid(),keys=632,by_block=parts(optimized,out/'candidate'),reuse=reuse,
                ordinary_order=days,candidate_order=list(reversed(days)),baseline_metrics=prior,
                candidate_metrics=after,quote_body_reads=0,real_formula_calls=0,effects=False)
    with (out/'result.json').open('xb') as f:
        f.write(wire(result)+b'\n')
    print(json.dumps(dict(pid=os.getpid(),keys=632,canonical_equal=True,reuse=reuse),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
