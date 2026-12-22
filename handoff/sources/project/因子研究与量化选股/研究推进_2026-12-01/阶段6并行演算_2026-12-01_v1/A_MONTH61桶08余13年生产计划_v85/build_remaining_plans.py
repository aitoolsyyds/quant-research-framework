"""Build all remaining bucket08 MONTH61 batches without opening source payloads."""
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import runpy
import shutil
import sys


HERE=Path(__file__).resolve().parent
A84=HERE.parent/'A_MONTH61预检与全价量缓存接入_v84'
MANIFEST='a7ee917008d22f2509d9ac533e1f88618d291b67423cd79950b2875f48fde625'
BASE_YEARS={2010,2015,2025}
STUDY_KEYS=29870297


def pin(p):
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())


def load(p,expected=None):
    b=p.read_bytes()
    if expected is not None:
        assert sha256(b).hexdigest()==expected,p
    return json.loads(b)


def setup():
    manifest=load(A84/'delivery_manifest.json',MANIFEST)
    members={r['relative_path']:r for r in manifest['files']}
    for n in ('thinrunner.py','commit_guard.py','frozen_a73.py','batch_axis.py','runtime_config.json','bucket00_candidates.json'):
        assert pin(A84/n)=={k:v for k,v in members[n].items() if k!='relative_path'}
    sys.path.insert(0,str(A84))
    import thinrunner
    import batch_axis
    return thinrunner,batch_axis


def write(path,obj,canonical):
    with path.open('xb') as f:
        f.write(canonical(obj)+b'\n')


def ceil_ratio(x):
    return -(-x.numerator//x.denominator)


def disk_estimate(key_count,rt):
    f0=HERE.parent/'A_首桶全年真实核算_v79'/'production_result.json'
    f1=HERE.parent/'A_MONTH61跨期真实重启_v83'/'production_result.json'
    first=load(f0,'f305db3353b4db5de699e5d768246b9155658972d3216a53d1558d40a5240cc5')
    later=load(f1,'34f598cee71cbe9e16370a0da54032be0f4aeb2a1d1b79be2085ae799b6c3ad3')
    prior=[dict(year=2010,keys=first['committed_keys'],parts=len(first['parts']),bytes=first['linked_bytes'])]+[
        dict(year=x['year'],keys=x['actual_keys'],parts=len(x['commits']),bytes=x['output_pinned_bytes'])
        for x in later['batches']]
    rates=[Fraction(v['bytes'],v['keys']) for v in prior]
    midpoint=Fraction(sum(v['bytes'] for v in prior),sum(v['keys'] for v in prior))
    add=rt.OWNED_OUTPUT_CAP*13
    free=shutil.disk_usage(HERE).free
    assert free>=rt.CAP['disk']+add
    return dict(method='Extrapolate bytes per emitted key from three previously accepted buckets of the same codec.',
                projection_is_not_actual_new_disk_use=True,
                measured_reference_years=prior,new_estimated_low_bytes=ceil_ratio(key_count*min(rates)),
                new_estimated_weighted_bytes=ceil_ratio(key_count*midpoint),
                new_estimated_high_bytes=ceil_ratio(key_count*max(rates)),
                per_batch_hard_cap_bytes=rt.OWNED_OUTPUT_CAP,new_jobs_combined_output_cap_bytes=add,
                output_cap_two_simultaneous_jobs_bytes=2*rt.OWNED_OUTPUT_CAP,disk_reserve_bytes=rt.CAP['disk'],
                observed_planning_free_bytes=free,planning_free_after_output_cap_bytes=free-add,
                estimate_excludes_small_logs_and_control_artifacts=True,
                share_existing_prepared_cache_no_new_duplicate=True,old_production_results_kept=True)


def main():
    rt,ax=setup()
    b80=HERE.parent/'A_MONTH61跨桶年参数化复用_v80'/'make_plans.py'
    assert pin(b80)['sha256']=='be92c6d898822cc46df24247701269f2e7ffa5a09b317d1771534375a72a7f30'
    bounds=runpy.run_path(str(b80))['bounds']
    receipt=rt.CTL/'B65首完整桶年输入与事前答案中控限定验收_v1.json'
    accepted_input=load(receipt,'e5075eead3612eeb62ea4480ec8cda000761ab22a0d4b7df3e501341b2b7e2bb')
    input_acceptance=pin(receipt)
    assert accepted_input['status']=='B65_FROZEN_INPUT_INDEPENDENT_QA_AND_PREFROZEN_EXPECTATIONS_ACCEPTED'
    shared_input=pin(rt.A73/'INPUT_DATA_MANIFEST.json')
    assert shared_input['sha256']==rt.INPUT_SHA
    old_year=(rt.CTL/'A79首完整桶年计算正确性B70独验中控验收_v1.json')
    old_later=(rt.CTL/'A83跨期核算B73独验中控限定验收_v1.json')
    a79=load(old_year,'9c53c0b5828d1a0c57c7d3cc915fff53edcb496d345bfd88d541d2a880c3a131')
    a83=load(old_later,'b2bbcc08101f6436ec367857f0751e3c5b0c12feabf2bd83f2efaf104d9c2c33')
    assert a79['output_keys_accepted']==36844 and a83['MONTH61_accepted_formal_keys_total']==102358
    assert a83['independent_samples_all_pass'] and a83['MONTH61_total_keys']==STUDY_KEYS
    authority=ax.authority()
    summary=authority[1]
    rx=rt.Inputs()
    _,_,p,_,descriptor,schema=rt.frozen_context(rx)
    years=sorted(set(ax.YEARS)-BASE_YEARS)
    assert len(years)==13
    accepted=sum(summary[8,y]['output_rows'] for y in BASE_YEARS)
    assert accepted==102358
    plans=[]
    scope_hashes=set()
    for year in years:
        plan=ax.formal_plan(8,year,authority)
        keys=rt.staged_phase_axis(plan)
        scope=plan['exact_scope']
        assert len(keys)==scope['keys'] and {str(year)}=={k[0][:4] for k in keys}
        assert scope['canonical_keys_sha256'] not in scope_hashes
        scope_hashes.add(scope['canonical_keys_sha256'])
        allowed=set()
        complete,index,_,storage=rt.prepared_metadata(rx,shared_input,scope,p.SCHEMA,schema,allowed)
        assert storage.equals(schema,check_metadata=True)
        geom=json.loads(rx.member(rt.A71,'pilot_v1/format_contract.json'))
        rt.require_same_original_archive(geom,descriptor)
        assert not rt.prepared_namespace(scope,index,geom)['overlay_ids']
        b=bounds(plan,index,complete,storage)
        assert set(b['source_parts_read_whitelist_paths'])==set(map(str,allowed))
        assert b['combined_prepared_encoded_arrow_upper_bytes']<=rt.CAP['encoded_plus_arrow']
        path=HERE/f'bucket08_{year}_plan.json'
        write(path,plan,ax.wire)
        expected=scope['keys']
        run=A84/f'run_bucket08_{year}_a85'
        assert not run.exists()
        command=[sys.executable,'-B','-u',str(A84/'thinrunner.py'),'--real','--phase','baseline','--bucket','8',
                 '--year',str(year),'--batch-plan',str(path),'--prepared-manifest',shared_input['path'],
                 '--run-dir',str(run),'--release','<actual controller release path>']
        release=dict(profile=rt.PROFILE,real_factor_execution_released=True,released_phases=['baseline'],
            checkpoint_schema_version=rt.COMMIT_VERSION,verifier_sha256=rt.VERIFIER_SHA,
            launcher_sha256=rt.LAUNCHER_SHA,batch_axis_code_sha256=rt.AXIS_CODE_SHA,
            runtime_config_sha256=rt.RUNTIME_SHA,peak_rss_cap_bytes=rt.RSS_CAP,bucket=8,year=year,run_path=str(run),
            batch_plan=pin(path),prepared_manifest=shared_input,expected_keys=expected,
            batch_key_sha256=scope['canonical_keys_sha256'],
            independent_input_acceptance_sha256=input_acceptance['sha256'],
            independent_expectations_sha256='<controller-declared applicable independent expectation scope>')
        plans.append(dict(year=year,keys=expected,eligible_security_months=scope['eligible_security_months'],
              native_ids=len(scope['native_ids']),full_axis_sha256=scope['canonical_keys_sha256'],
              explicit_known_absence_ids=sorted(set(scope['native_ids'])&set(complete['natives_without_observations'])),
              phase_keys={k:v['keys'] for k,v in plan['phase_keys'].items()},
              partitions=sum(len(x['microbatches']) for x in plan['phase_keys'].values()),
              read_budget=b,preoutcome_reference_sample_plan=plan['independent_sample'],
              execution_argv=command,release_fields=release))
    remainder=sum(v['keys'] for v in plans)
    all08=sum(summary[8,y]['output_rows'] for y in ax.YEARS)
    assert remainder==455182 and accepted+remainder==all08==557540
    waves=[years[i:i+2] for i in range(0,len(years),2)]
    assert sum(waves,[])==years and all(len(w)<=2 for w in waves)
    route00=load(A84/'bucket00_candidates.json','c76c108d7f1f1d7afeedde9822f9d8022e9c555efca74866f23c4e5a03139400')
    disk=disk_estimate(remainder,rt)
    production=dict(status='A85_THIRTEEN_BUCKET08_YEARS_METADATA_READY_NO_REAL_EXECUTION',
          bucket=8,years=years,remaining_keys=remainder,adopted_prior_keys=accepted,whole_bucket08_keys=all08,
          full_scope_bucket_years=1024,full_scope_keys=STUDY_KEYS,serialized_year_plans=plans,
          shared_prepared_input=shared_input,shared_prepared_input_acceptance=input_acceptance,
          old_output_independent_acceptance=[pin(old_year),pin(old_later)],
          max_parallel_processes=2,deterministic_example_waves=waves,
          max_total_peak_rss_bytes=2*rt.RSS_CAP,max_combined_arrow_threads=2*rt.CAP['threads'],
          encoded_and_decoded_cap_per_process=rt.CAP['encoded_plus_arrow'],
          execution_environment=dict(A73_FIRST_YEAR_RELEASE_SHA256='<SHA256 of actual per-scope release>',
                 OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2'),
          disk=disk,bucket00_parallel_preparation=dict(plan=pin(A84/'bucket00_candidates.json'),
              planned_keys=route00['total_candidate_keys'],ready_for_value_execution=False,
              note='D75 structure adopted; exact rich reader and real formula input integration scoped separately. Share the global worker cap.'),
          acceptance_plan='One scoped controller batch decision can enumerate all 13 immutable year bindings. Samples are deterministic preoutcome coordinates only; an actual accepted expectation or validation scope must be identified without fabricating values.',
          real_prepared_parquet_opens=0,raw_quote_opens=0,real_formula_calls=0,effects_started=False)
    write(HERE/'remaining_13_bucket08.json',production,ax.wire)
    print(json.dumps(dict(years=len(years),keys=remainder,whole_bucket08=all08,waves=waves,disk=disk,
          largest_read_upper=max(v['read_budget']['combined_prepared_encoded_arrow_upper_bytes'] for v in plans)),
          ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
