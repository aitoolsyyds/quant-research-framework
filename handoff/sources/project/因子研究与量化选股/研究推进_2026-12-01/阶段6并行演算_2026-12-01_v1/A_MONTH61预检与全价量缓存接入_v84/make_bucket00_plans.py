"""Prepare three source-independent bucket00 plans from exact linked metadata."""
from hashlib import sha256
import json
from pathlib import Path
import runpy
import sys

from batch_axis import authority, formal_plan, load_frozen, wire
from thinrunner import (A71, AXIS_CODE_SHA, CAP, CTL, COMMIT_VERSION, HERE, Inputs,
                        LAUNCHER_SHA, OWNED_OUTPUT_CAP, PROFILE, RSS_CAP, RUNTIME_SHA,
                        VERIFIER_SHA, frozen_context, prepared_metadata, prepared_namespace,
                        require_same_original_archive, staged_phase_axis)


def pin(p):
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())


def save(p,obj):
    with p.open('xb') as f:
        f.write(wire(obj)+b'\n')


def main():
    prior=HERE.parent/'A_MONTH61跨桶年参数化复用_v80'/'make_plans.py'
    load_frozen(prior,'be92c6d898822cc46df24247701269f2e7ffa5a09b317d1771534375a72a7f30')
    bounds=runpy.run_path(str(prior))['bounds']
    handoff=HERE.parent/'D_桶00全价量缓存实际准备_v75'/'consumer_handoff.json'
    handoff_sha='588c5336bb2d93ff3d0f03eed5f2ada3d770494181b061645632239d9f023354'
    hand=json.loads(load_frozen(handoff,handoff_sha))
    contract=json.loads(load_frozen(Path(hand['contract']['path']),hand['contract']))
    binding=hand['cache_manifest']
    controller=CTL/'D75共享缓存结构质量与时钟中控独验_v1.json'
    qa=pin(controller)
    assert qa['sha256']=='29780056d31f9369edefab6b9d8da53e308f5d32aeb0533861b7a664c363623b'
    qa_read=json.loads(controller.read_bytes())
    assert qa_read['status']=='PASS_PREPARED_CACHE_STRUCTURE_FIELD_QUALITY_AND_MODEL_CLOCK_ONLY'
    assert not (qa_read['frame_hash_recomputation'] or qa_read['full_source_to_output_value_recomparison'] or
                qa_read['factor_consumer_integration_accepted'])
    c79=authority()
    rx=Inputs()
    _,_,p,_,descriptor,rich=frozen_context(rx)
    actual_schema=[dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in rich]
    assert len(actual_schema)==37 and actual_schema==contract['storage']['exact_schema']
    reports=[]
    for year in (2010,2015,2025):
        plan=formal_plan(0,year,c79)
        staged_phase_axis(plan)
        scope=plan['exact_scope']
        allowed=set()
        complete,index,_,storage=prepared_metadata(rx,binding,scope,p.SCHEMA,rich,allowed)
        assert storage.equals(rich,check_metadata=True)
        assert complete['observations']==qa_read['rows']==704361
        assert len(index['observations'])==qa_read['native_observed']==322
        geo=json.loads(rx.member(A71,'pilot_v1/format_contract.json'))
        require_same_original_archive(geo,descriptor)
        assert not prepared_namespace(scope,index,geo)['overlay_ids']
        resources=bounds(plan,index,complete,storage)
        assert set(resources['source_parts_read_whitelist_paths'])==set(map(str,allowed))
        f=HERE/f'bucket00_{year}_plan.json'
        save(f,plan)
        expected=scope['keys']
        run=HERE/f'run_bucket00_{year}_a84'
        argv=[sys.executable,'-B','-u',str(HERE/'thinrunner.py'),'--real','--phase','baseline',
              '--bucket','0','--year',str(year),'--batch-plan',str(f),'--prepared-manifest',binding['path'],
              '--run-dir',str(run),'--release','<actual controller release path>']
        release=dict(profile=PROFILE,real_factor_execution_released=True,released_phases=['baseline'],
                     checkpoint_schema_version=COMMIT_VERSION,verifier_sha256=VERIFIER_SHA,
                     launcher_sha256=LAUNCHER_SHA,batch_axis_code_sha256=AXIS_CODE_SHA,
                     runtime_config_sha256=RUNTIME_SHA,peak_rss_cap_bytes=RSS_CAP,bucket=0,year=year,
                     run_path=str(run),batch_plan=pin(f),prepared_manifest=binding,expected_keys=expected,
                     batch_key_sha256=scope['canonical_keys_sha256'],
                     independent_input_acceptance_sha256=qa['sha256'],
                     independent_expectations_sha256='<actual predeclared independent expectation receipt SHA>')
        reports.append(dict(year=year,bucket=0,expected_keys=expected,eligible_security_months=scope['eligible_security_months'],
             native_ids=len(scope['native_ids']),explicitly_absent_target_ids=sorted(
                 set(scope['native_ids'])&set(complete['natives_without_observations'])),
             phase_keys={k:v['keys'] for k,v in plan['phase_keys'].items()},
             microbatches=sum(len(v['microbatches']) for v in plan['phase_keys'].values()),argv=argv,
             environment=dict(A73_FIRST_YEAR_RELEASE_SHA256='<sha256 of actual scoped release>',
                 OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2'),
             output_budget_bytes=OWNED_OUTPUT_CAP,rss_budget_bytes=RSS_CAP,
             conservative_storage_reads=resources,sample_plan=plan['independent_sample'],release_fields=release))
    save(HERE/'bucket00_candidates.json',dict(status='METADATA_AND_ARTIFICIAL_ADAPTER_ONLY_NO_REAL_RUN',
         controller_input_structure_only=qa,handoff=pin(handoff),stored_schema_fields=37,
         prepared_payload_opens=0,original_quote_opens=0,formula_calls=0,
         full_goal_keys=29870297,full_bucket_years=1024,total_candidate_keys=sum(x['expected_keys'] for x in reports),
         candidates=reports,remaining_authority='Specific actual real release must include freeze-approved expectation pin.'))
    print(json.dumps([dict(year=b['year'],keys=b['expected_keys'],parts=b['microbatches'],
           bounds=b['conservative_storage_reads']['combined_prepared_encoded_arrow_upper_bytes'],
           sample=b['sample_plan']['keys']) for b in reports],ensure_ascii=False))


if __name__=='__main__':
    main()
