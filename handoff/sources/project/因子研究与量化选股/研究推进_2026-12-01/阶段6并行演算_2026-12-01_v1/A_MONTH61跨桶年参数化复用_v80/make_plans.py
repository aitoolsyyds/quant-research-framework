"""Freeze two next bucket08 plans and their metadata-only cache bounds."""
from hashlib import sha256
import json
from pathlib import Path
import sys

import pyarrow as pa

from batch_axis import authority, formal_plan, load_frozen, wire
from thinrunner import (A73, AXIS_CODE_SHA, CAP, COMMIT_VERSION, HERE, INPUT_SHA, Inputs, LAUNCHER_SHA,
                        OWNED_OUTPUT_CAP, PROFILE, RSS_CAP, RUNTIME_SHA, VERIFIER_SHA, frozen_context,
                        native_endpoints, prepared_namespace, require_prepared_scope, A71)


def save(path,value):
    with path.open('xb') as f:
        f.write(wire(value)+b'\n')


def pin(path):
    b=path.read_bytes()
    return dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())


def bounds(plan,index,complete,schema):
    scope=plan['exact_scope']
    caps=native_endpoints(scope)
    obs=index['observations']
    sizes={v['facts']['path']:v['facts']['bytes'] for v in complete['source_groups']}
    fixed=0
    for field in schema:
        t=field.type
        if pa.types.is_string(t):
            fixed+=4
        elif not pa.types.is_boolean(t):
            fixed+=t.bit_width//8
    total_rows=sum(v['rows'] for v in complete['source_groups'])
    whole_extras=complete['counts']['normalized_arrow_bytes']-total_rows*fixed
    assert 0<=whole_extras<=complete['counts']['normalized_arrow_bytes']
    per_phase={}
    for label,phase in plan['phase_keys'].items():
        native_ids={n for m in phase['periods'] for n in scope['membership'][m]}
        selected=[w for n in sorted(native_ids) for w in obs.get(str(n),{'windows':[]})['windows']
                  if w['day_start']<=caps[n]]
        keys={(w['path'],w['cache_row_group']) for w in selected}
        assert len(selected)==len(keys)
        files=sorted({x[0] for x in keys})
        decoded_rows=sum(w['rows'] for w in selected)
        encoded_upper=sum(sizes[p]+16 for p in files)
        # Each field gets one extra byte per row for validity/boolean buffers.
        # The full-cache residual also covers all possible UTF-8 payload bytes for this subset.
        decoded_upper=decoded_rows*(fixed+len(schema))+whole_extras
        per_phase[label]=dict(cache_files=len(files),prepared_row_groups=len(selected),preclip_arrow_rows=decoded_rows,
                             encoded_body_and_footer_upper_bytes=encoded_upper,decoded_arrow_upper_bytes=decoded_upper,
                             earliest_candidate_window=min(w['day_start'] for w in selected),
                             latest_native_target_endpoint=max(caps[n] for n in native_ids))
    upper=sum(x['encoded_body_and_footer_upper_bytes']+x['decoded_arrow_upper_bytes']
              for x in per_phase.values())
    assert upper<=CAP['encoded_plus_arrow']
    return dict(method='Immutable cache sizes per visited part/half; Arrow width plus full-cache variable residual per half.',
                source_files_opened=0,read_counts_are_bounds_not_measurements=True,per_phase=per_phase,
                source_parts_read_whitelist_paths=sorted({w['path'] for n in caps
                   for w in obs.get(str(n),{'windows':[]})['windows'] if w['day_start']<=caps[n]}),
                configured_prepared_encoded_arrow_limit=CAP['encoded_plus_arrow'],
                combined_prepared_encoded_arrow_upper_bytes=upper,full_cache_normalized_arrow_bytes=complete['counts']['normalized_arrow_bytes'],
                quote_warmup_floor=index['accepted_range'][0],quote_warmup_global_cap=max(caps.values()),
                native_warmup_endpoints=caps,public_reference_exact_bytes=CAP['references'],
                per_native_sessions_cap=7400,per_microbatch_keys_cap=2048,full_month_context_tails='Original long-window schedules retained.')


def main():
    loaded=authority()
    original=Path(A73/'INPUT_DATA_MANIFEST.json')
    m=json.loads(load_frozen(original,INPUT_SHA))
    c=m['input_complete']
    complete=json.loads(load_frozen(Path(c['path']),c))
    i=next(x for x in complete['controls'] if Path(x['path']).name=='native_index.json')
    idx=json.loads(load_frozen(Path(i['path']),i))
    rx=Inputs()
    _,_,_,_,_,schema=frozen_context(rx)
    reports=[]
    for year in (2015,2025):
        plan=formal_plan(8,year,loaded)
        scope=plan['exact_scope']
        root=Path(c['path']).parent/'parts'
        allow=set()
        require_prepared_scope(scope,complete,idx,root,allow)
        geo=json.loads(rx.member(A71,'pilot_v1/format_contract.json'))
        assert prepared_namespace(scope,idx,geo)['overlay_ids']==[]
        estimate=bounds(plan,idx,complete,schema)
        assert set(estimate['source_parts_read_whitelist_paths'])==set(map(str,allow))
        dest=HERE/f'bucket08_{year}_plan.json'
        save(dest,plan)
        run=HERE/f'run_bucket08_{year}_a80'
        args=[sys.executable,'-B','-u',str(HERE/'thinrunner.py'),'--real','--phase','baseline',
              '--bucket','8','--year',str(year),'--batch-plan',str(dest),
              '--prepared-manifest',str(original),'--run-dir',str(run),'--release','<actual controller release path>']
        binding=dict(profile=PROFILE,real_factor_execution_released=True,released_phases=['baseline'],
                   checkpoint_schema_version=COMMIT_VERSION,verifier_sha256=VERIFIER_SHA,
                   launcher_sha256=LAUNCHER_SHA,batch_axis_code_sha256=AXIS_CODE_SHA,
                   runtime_config_sha256=RUNTIME_SHA,peak_rss_cap_bytes=RSS_CAP,bucket=8,year=year,
                   run_path=str(run),batch_plan=pin(dest),prepared_manifest=pin(original),
                   expected_keys=scope['keys'],batch_key_sha256=scope['canonical_keys_sha256'],
                   independent_input_acceptance_sha256='<verified cache acceptance for this batch>',
                   independent_expectations_sha256='<predeclared sample output from independent numeric QA>')
        reports.append(dict(year=year,bucket=8,keys=scope['keys'],native_ids=len(scope['native_ids']),
                       security_months=scope['eligible_security_months'],read_budget=estimate,
                       output_hard_cap=OWNED_OUTPUT_CAP,rss_hard_cap=RSS_CAP,execution_args=args,
                       release_fields=binding,independent_sample=plan['independent_sample'],
                       environment=dict(A73_FIRST_YEAR_RELEASE_SHA256='<SHA256 of actual release>',
                             OPENBLAS_NUM_THREADS='2',OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2')))
    save(HERE/'representative_batches.json',dict(batches=reports,status='METADATA_PLANNED_NO_REAL_VALUE_RUN',
           metadata_only=True,original_reads=0,prepared_parquet_opens=0,real_factor_keys=0))
    print(json.dumps([{k:r[k] for k in ('year','bucket','keys','native_ids','security_months')}
                      for r in reports],ensure_ascii=False))


if __name__=='__main__':
    main()
