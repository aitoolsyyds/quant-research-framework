"""Exercise exact B106 binding and annual publication without numeric inputs."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import production_wrapper as w


def fail(action):
    try:
        action()
    except (AssertionError,KeyError,ValueError):
        return True
    raise AssertionError('invalid binding was accepted')


def synthetic_ready(root,b,contract):
    home=root/f'bucket_{b:02d}'
    home.mkdir()
    readback=home/'expected_v1'
    readback.mkdir()
    scope=contract['scope']
    released=contract['release']['sha256']
    back=w.save(readback/'readback_receipt.json',dict(status='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES',
                keys=23424,scope=scope,release_sha256=released,test_fixture_only=True))
    years={str(j['year']):dict(full_keys=j['expected_keys'],full_key_sha256=j['expected_key_sha256'],
           sample_keys=j['oracle_anchor_count'],sample_keys_sha256=j['oracle_anchor_sha256'],
           states={'SOURCE_NULL':j['oracle_anchor_count']}) for j in contract['annual']}
    path=home/'EXPECTED_READY.json'
    return w.save(path,dict(status='EXPECTED_READY',bucket=b,scope=scope,release_sha256=released,
            pending_overlay_years=[],effects=False,production_result_opens=0,original_source_opens=0,
            independent_samples=23424,years=years,readback=back,files=[back],test_fixture_only=True))


def verify_model(adapter,wave):
    _,runner=adapter.common()
    engine=runner.calculation_engine(runner.Inputs(),runner.CALC_ART)
    p=w.NUM/'A_MONTH61桶00余13年计划与事前抽样_v94/source_unit_contract.json'
    literals=w.doc(p,'47723dd3614a00bb98b4eb0d927209d0dfed6229cfedde386b4e898f9f5734bb')
    ids=set(literals['sources'])
    assert ids==set(engine.catalog) and len(ids)==61
    for sid,r in literals['sources'].items():
        source=engine.catalog[sid]
        assert (r['output_unit'],r['source_version'],r['project_version'],r['parameters'])==(
            source['unit'],source['source_version'],source['project_version'],source['parameters'])
    for j in wave['ordered_jobs']:
        t=j['release_template']
        plan=w.doc(t['batch_plan']['path'],t['batch_plan'])
        a=plan['exact_scope']
        assert set(a['source_ids'])==ids and a['keys']==j['expected_keys']
        assert t['launcher_sha256']==runner.LAUNCHER_SHA and t['runtime_config_sha256']==runner.RUNTIME_SHA
        assert t['empty_history_unit_members']==runner.A89_UNITS and t['profile']==runner.PROFILE
        assert t['released_phases']==['baseline'] and not t['real_factor_execution_released']
    return dict(model=runner.PROFILE,source_contract=w.pin(p),catalog=engine.bindings,
        source_count=len(ids),checked_full_scope_jobs=len(wave['ordered_jobs']),unchanged_a92=True)


def main():
    def no_payload(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            path=Path(os.fsdecode(args[0]))
            assert path.suffix not in {'.parquet','.arrow','.csv','.zip','.gz'},path
    import sys
    sys.addaudithook(no_payload)
    adapter,collector=w.components()
    wave,actual,release_pin=w.scope_contracts()
    model=verify_model(adapter,wave)
    ready_now={}
    for b,r in actual.items():
        p=Path(r['expected_path'])
        if p.is_file():
            ready_now[str(b)]=w.validate_ready(w.pin(p),r)
    root=w.HERE/'synthetic'
    root.mkdir()
    out=root/'collected'
    out.mkdir()
    with TemporaryDirectory(dir=root) as temp:
        current=Path(temp)
        candidates={b:synthetic_ready(current,b,actual[b]) for b in (1,2)}
        contracts={b:dict(actual[b],expected_path=candidates[b]['path']) for b in (1,2)}
        verified={b:w.validate_ready(candidates[b],contracts[b]) for b in (1,2)}
        assert sum(x['sample_keys'] for x in verified.values())==46848
        cross=fail(lambda:w.validate_ready(candidates[2],contracts[1]))
        bad_hash=fail(lambda:w.validate_ready(dict(candidates[1],sha256='f'*64),contracts[1]))
        p=Path(candidates[1]['path'])
        metadata=w.doc(p,candidates[1])
        metadata['years']['2010']['sample_keys_sha256']='f'*64
        p.write_text(json.dumps(metadata))
        bad_sample=fail(lambda:w.validate_ready(w.pin(p),contracts[1]))
        jobs=[]
        expected_exits={}
        plans={}
        for i,plan in enumerate(wave['ordered_jobs'][:4]):
            label=plan['job_id']
            n=1 if i==1 else 0
            rel=w.save(current/f'release_{label}.json',dict(independent_expectations_sha256=verified[plan['bucket']]['expected_ready']['sha256']))
            job=dict(year=label,bucket=plan['bucket'],calendar_year=plan['year'],
                release=rel['path'],release_sha256=rel['sha256'],cwd=str(root),env={},
                argv=[sys.executable,'-c',f"import sys,time;print({label!r},flush=True);time.sleep(.05);sys.exit({n})"])
            jobs.append(job)
            expected_exits[label]=n
            plans[label]=plan
        stage=root/'phase_archive'
        stage.mkdir()
        result=adapter.scheduler()(jobs,stage/'native')
        assert result['max_concurrent_children']==2 and result['automatic_retries']==0
        assert {v['year']:v['exit'] for v in result['results']}==expected_exits
        # Exercise annual publication and strict custody of the real synthetic
        # native receipts. Formula values are stubbed only in this test.
        class FixtureCollector:
            @staticmethod
            def verify_early(helper,plan,result):
                assert plan['job_id']==result['job_id']
                return []
        seen=[]
        def fixture_collect(job):
            k=job['year']
            seen.append(k)
            return dict(job_id=k,bucket=job['bucket'],year=job['calendar_year'],
                        native_exit=expected_exits[k],actual_keys=0,states={},fixture_only=True)
        envelopes=[w.publish_annual(out,stage,j,plans[j['year']],FixtureCollector,
                        {'collect':fixture_collect,'envelope':lambda x:x}) for j in jobs]
        assert len(seen)==len(envelopes)==4 and all(x for x in envelopes)
        assert [x['result']['native_exit'] for x in envelopes]==[0,1,0,0]
    summary=w.save(w.HERE/'verification.json',dict(status='PASS_PUBLIC_AND_SYNTHETIC_PREPARATION_ONLY',
      model=model,b106_release_index=release_pin,observed_bucket_ready_metadata=ready_now,
      synthetic_checks=dict(two_exact_bucket_pins=True,cross_bucket_rejected=cross,wrong_ready_pin_rejected=bad_hash,
          wrong_annual_sample_digest_rejected=bad_sample,native_high_water=2,native_exits=expected_exits,
          four_independent_annual_envelopes=True,failed_child_did_not_stop_other_jobs=True,formula_output_stubbed=True),
      real_cache_body_opens=0,real_formula_calls=0,effects_started=False))
    print(json.dumps(summary,ensure_ascii=False))


if __name__=='__main__':
    main()
