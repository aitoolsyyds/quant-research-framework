"""Read back only the two A80 artificial outputs and test new axis boundaries."""
from copy import deepcopy
from datetime import datetime, timedelta
import json
from pathlib import Path

from batch_axis import make_plan, digest
from thinrunner import (A71, HERE, Inputs, decoded_microbatch, native_endpoints,
                        prepared_namespace, require_prepared_scope, rows_key)


def load(p):
    return json.loads(p.read_bytes())


def reject(fn,expected):
    try:
        fn()
    except ValueError as e:
        assert expected in str(e),(expected,str(e))
    else:
        raise AssertionError(expected)


def main():
    codec=Inputs().import_member('codec',A71,'codec.py')
    reports=[]
    for bucket,year,name in ((8,2010,'run_artificial_batch08_2010_v2'),(16,2025,'run_artificial_batch16_2025')):
        root=HERE/name
        packet=load(root/'synthetic_input'/'input.json')
        plan=packet['plan']
        scope=plan['exact_scope']
        ids=scope['native_ids']
        expected={(m,n,s,'raw') for m,ns in scope['membership'].items() for n in ns for s in scope['source_ids']}
        found=set()
        late=None
        for part in sorted((root/'baseline').iterdir()):
            c=load(part/'commit.json')
            for row in decoded_microbatch(codec,part,c,packet['geometry']):
                key=rows_key(row)
                assert key not in found and row['origin']=='ARTIFICIAL_NATIVE_SHAPE'
                found.add(key)
                q=scope['scheduled_clocks'][key[0]]
                assert row['actual_published_at'] is row['actual_available_at'] is row['score'] is None
                assert row['observation_endpoint']==q['observation_endpoint']
                score=datetime.fromisoformat(row['signal_available_at'])
                assert score==datetime.fromisoformat(row['qualification_model_clock'])
                assert score-datetime.fromisoformat(q['observation_ready_at'])==timedelta(seconds=1)
                if key==(f'{year}07',ids[1],'OSAP:2026.10:Price','raw'):
                    late=row['state']
                    assert late=='HELD' and row['raw_value'] is None
        assert found==expected and len(found)==1220
        assert digest(sorted(found))==scope['canonical_keys_sha256']
        invocation=load(next(root.glob('invocation_baseline_*')))
        assert invocation['year']==year and invocation['bucket']==bucket and invocation['original_quote_opens']==0
        assert all(e['excluded_after_native_cap']>0 for e in invocation['owned_native_events'])
        assert all(v.startswith(str(year)) for v in native_endpoints(scope).values())
        audit=load(next(root.glob('io_baseline_*')))
        assert {event['role'] for event in audit['paths']}=={'control'}
        assert invocation['reference_cache_bytes']==0
        reports.append(dict(pid=invocation['pid'],bucket=bucket,year=year,keys=len(found),identity=invocation['identity'],
                            late_quote_state=late,quote_and_qual_clock_distinct=True,raw_only=True,
                            future_rows_clipped=True,peak_rss_bytes=invocation['peak_rss_bytes']))

    assert len({r['identity'] for r in reports})==2
    invalid=deepcopy(scope['membership'])
    first=next(iter(invalid))
    invalid[first]*=2
    clocks={m:dict(score_at=t['signal_available_at'],baseline_B53_at=t['observation_ready_at'],
                   qualification_model_at=t['qualification_model_clock'],actual_qualification_published_at=None,
                   observation_endpoint=t['observation_endpoint']) for m,t in scope['scheduled_clocks'].items()}
    reject(lambda:make_plan(bucket,year,invalid,clocks,scope['source_ids']),'EXACT_BUCKET_MEMBERSHIP')
    clocks[first]['qualification_model_at']=clocks[first]['baseline_B53_at']
    reject(lambda:make_plan(bucket,year,scope['membership'],clocks,scope['source_ids']),'EXACT_CONDITIONAL_CLOCKS')
    empty_meta=dict(run_id='synthetic',natives_without_observations=[],source_groups=[])
    missing=dict(run_id='synthetic',observations={},accepted_range=['1997-12-31','2025-12-31'])
    allowed=set()
    reject(lambda:require_prepared_scope(scope,empty_meta,missing,HERE,allowed),'EXACT_NATIVE_PREPARED')
    assert allowed==set()
    reject(lambda:prepared_namespace(dict(native_ids=[641563]),dict(source_carriers={'1:0':dict(start=0,rows=1)}),
                                     {'carrier_ranges':{}}),'REQUIRED_ORDINARY_OVERLAY')
    out=dict(status='A80_ARTIFICIAL_AXIS_AND_PRODUCTION_READBACK_PASS',runs=reports,
             extra_negatives=['duplicate_membership','wrong_qualification_clock',
                              'unknown_prepared_native','missing_overlay_contract'],
             real_prepared_parquet_opens=0,real_formula_keys=0,effects_started=False)
    (HERE/'artificial_verification.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(out,ensure_ascii=False))


if __name__=='__main__':
    main()
