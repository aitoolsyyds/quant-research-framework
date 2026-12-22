"""Bind one public A104 planning manifest to the independently locked A97 scope."""
import json
import os
from pathlib import Path
import re
import sys

from wave_gate import HERE, BUILD_FIELDS, frozen_b108, need, snapshot

LIMIT = 64 * 2**20
CONTROL_NAMES = {'plan_manifest.json', 'wave_plan.json', 'wave_03_04.json',
                 'wave_public_binding.json', 'prespecified_scope.json'}

def main():
    if len(sys.argv) != 3:
        raise SystemExit('usage: bind_production_plan.py PLAN_MANIFEST SHA256')
    path, manifest_sha = Path(sys.argv[1]), sys.argv[2]
    need(path.is_absolute() and path == path.resolve() and path.name == 'plan_manifest.json',
         'CANONICAL_PUBLIC_PLAN_MANIFEST')
    reads = 0
    def read(p, expected=None):
        nonlocal reads
        need(p.name in CONTROL_NAMES or re.fullmatch(r'bucket(03|04)_20(1[0-9]|2[0-5])_plan.json',p.name),
             'CONTROL_FILE_TYPES_ONLY')
        need(p.is_absolute() and p == p.resolve(), 'CANONICAL_PUBLIC_METADATA_PATH')
        value, ref = snapshot(p, LIMIT - reads)
        reads += ref['bytes']
        need(expected is None or expected == ref, 'EXACT_FROZEN_METADATA_MEMBER')
        return value, ref

    manifest, manifest_ref = read(path)
    need(manifest_ref['sha256'] == manifest_sha and manifest['status'] == 'A104_WAVE_PLANNED_METADATA_ONLY'
         and manifest['real_factor_execution_released'] is manifest['efficacy'] is False, 'UNRELEASED_A104_PLAN_ONLY')
    local, local_ref = read(HERE/'wave_public_binding.json')
    config_path = path.parents[2]/'wave_03_04.json'
    planned = {str(path.with_name('wave_plan.json')), str(config_path)} | {
        str(path.with_name(f'bucket{b:02}_{y}_plan.json')) for b in (3,4) for y in range(2010,2026)}
    refs = {r['path']:r for r in manifest['files']}
    need(len(refs) == len(manifest['files']) == len(planned) and refs.keys() == planned,
         'EXACT_PLAN_MEMBERS_NO_DUPLICATES')
    wave_path=path.with_name('wave_plan.json')
    wave, wave_ref=read(wave_path, refs[str(wave_path)])
    config, config_ref=read(config_path, refs[str(config_path)])
    expected={(b,y) for b in (3,4) for y in range(2010,2026)}
    jobs={(j['bucket'],j['year']):j for j in wave['ordered_jobs']}
    need(manifest['plan']==wave_ref and wave['config']==config_ref and jobs.keys()==expected
         and len(jobs)==len(wave['ordered_jobs'])==manifest['jobs']==32
         and wave['status']=='A101_METADATA_ONLY_UNRELEASED'
         and wave['wave_id']==config['wave_id']==path.parent.name
         and set(map(str,wave['oracle_metadata_by_bucket']))=={'3','4'}
         and wave['A97_schedule_sha256']==config['A97_schedule_sha256']==local['A97']['sha256']
         and (wave['expected_keys'],wave['oracle_sample_keys'])==(manifest['keys'],manifest['independent_samples'])
             ==(local['total']['formal_keys'],local['total']['samples'])
         and wave['prepared_body_opens']==wave['factor_effect_calls']==0,
         'EXACT_WAVE_AND_TOTALS')

    checks=[]; w=frozen_b108()
    for bucket in local['buckets']:
        b=bucket['bucket']
        selected, _=read(Path(bucket['scope']['path']), bucket['scope'])
        need(selected['source_readset']==wave['oracle_metadata_by_bucket'][str(b)],'SAME_EXPECTATION_METADATA')
        exact_inputs=[r['path'] for r in bucket['exact_prepared_parts']]
        for y in bucket['years']:
            j=jobs[b,y]; tag=f'{b:02}_{y}'
            p=path.with_name(f'bucket{tag}_plan.json')
            plan, plan_ref=read(p,refs[str(p)])
            rel=j['release_template']
            pick=selected['years'][str(y)]
            need(j['job_id']==tag and j['route']=='D74_BASE_A92' and j['overlay_keys']==0
                 and len(j['prepared_paths'])==len(exact_inputs)
                 and set(j['prepared_paths'])==set(exact_inputs) and rel['batch_plan']==plan_ref
                 and rel['prepared_manifest']==selected['base_input_manifest']
                 and rel['real_factor_execution_released'] is False
                 and rel['independent_expectations_sha256'] is None
                 and rel['independent_input_acceptance_sha256'] is None
                 and rel['launcher_sha256']==wave['frozen_runner_sha256'],'ANNUAL_BASE_BINDING')
            # B108 validates the entire annual key partition and all clock instants.
            # Its state-count input is only used for cardinality; no state prediction was made.
            counts=dict(full_keys=pick['full_keys'],
                full_key_sha256=pick['full_key_sha256'],sample_keys=pick['sample_keys'],
                sample_keys_sha256=pick['sample_key_sha256'], states={'PUBLIC_AXIS_ONLY':pick['sample_keys']})
            summary,_=w.planned_identity(plan,pick,counts,j,b,y,selected['sources'])
            checks.append(dict(slot=tag,**summary,annual_plan=plan_ref,
                run_path=rel['run_path'],builds={k:rel[k] for k in BUILD_FIELDS}))
    need(len(checks)==32 and sum(x['full_keys'] for x in checks)==manifest['keys']
         and sum(x['sample_keys'] for x in checks)==manifest['independent_samples']
         and len({x['run_path'] for x in checks})==32,'FINAL_ANNUAL_BINDING_COUNTS')
    out=dict(status='A104_PUBLIC_PLAN_MATCHES_INDEPENDENT_B116_SCOPE',pid=os.getpid(),
        plan_manifest=manifest_ref,wave=wave_ref,local_scope=local_ref,years=checks,
        prepared_or_production_payload_opens=0,numeric_expectations_executed=0,
        supplied_control_json_bytes=reads,real_execution_released=False,effects=False)
    target=HERE/'a104_plan_crosscheck.json'
    with target.open('x',encoding='utf-8') as f:
        json.dump(out,f,ensure_ascii=False,sort_keys=True,indent=2);f.write('\n')
    print(out['status'], 'pid',out['pid'],'years',len(checks),'control',reads,
          'body_opens',0, 'annual_parts',sum(x['parts'] for x in checks),flush=True)

if __name__=='__main__':
    main()
