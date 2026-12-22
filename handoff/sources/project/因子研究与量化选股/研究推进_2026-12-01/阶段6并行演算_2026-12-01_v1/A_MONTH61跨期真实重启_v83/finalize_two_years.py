"""Project the physical result keys and verify both A83 final artifacts."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re
import runpy

import pyarrow as pa


HERE=Path(__file__).resolve().parent
A79=HERE.parent/'A_首桶全年真实核算_v79'
HELPER=A79/'finalize_full_year.py'
assert sha256(HELPER.read_bytes()).hexdigest()=='99b24a1c5cfb0c4ecfeb3e0498ea8ec837c92fa167d85362f50682b7d361036e'
shared=runpy.run_path(str(HELPER))
canonical,load,pin,TABLES,key_digest,keys_and_states=(
    shared[n] for n in ('canonical','load','pin','TABLES','key_digest','keys_and_states'))
EXPECTED='b4b584781f8dae53c9812044c27443032426d6ad38061c7b2f414c5f8bc9a990'


def write(name,value):
    with (HERE/name).open('xb') as f:
        f.write(canonical(value)+b'\n')


def assess(year):
    start=load(HERE/f'start_{year}.json')
    end=load(HERE/f'exit_{year}.json')
    release_path=Path(start['release']['path'])
    assert pin(release_path)==start['release']
    r=load(release_path)
    assert r['year']==year and r['bucket']==8 and r['independent_expectations_sha256']==EXPECTED
    root=Path(r['run_path'])
    plan_path=Path(r['batch_plan']['path'])
    assert pin(plan_path)==r['batch_plan']
    plan=load(plan_path)
    axis=plan['exact_scope']
    expected={(m,n,s,'raw') for m,ns in axis['membership'].items() for n in ns for s in axis['source_ids']}
    assert len(axis['source_ids'])==61 and len(expected)==r['expected_keys']
    assert key_digest(expected)==r['batch_key_sha256']==axis['canonical_keys_sha256']
    available={}
    by_part={}
    for phase,segment in plan['phase_keys'].items():
        for group in segment['microbatches']:
            part=f'{phase}_{group["sequence"]:02d}'
            nodes={k for k in expected if k[0] in segment['periods'] and k[1] in group['native_ids']}
            assert len(nodes)==group['keys']<=2048 and key_digest(nodes)==group['expected_canonical_key_sha256']
            by_part[part]=(group,nodes)

    def verify(path,ref=None):
        assert path.resolve()==path
        if path not in available:
            available[path]=pin(path)
        if ref is not None:
            assert ref==available[path]
        return available[path]

    seen=set()
    phases=defaultdict(set)
    states=Counter()
    commits=[]
    identity=None
    baseline=root/'baseline'
    for d in sorted(baseline.iterdir() if baseline.is_dir() else ()):
        group,nodes=by_part[d.name]
        part=d/'commit.json'
        c=load(part)
        phase=d.name.split('_',1)[0]
        identity=c['identity'] if identity is None else identity
        assert c['identity']==identity and c['phase']==phase and c['part']==d.name and c['result_origin']=='REAL'
        assert c['complete_wire_match'] is c['no_intermediate_gzip'] is True
        for field,release_key in (('commit_schema_version','checkpoint_schema_version'),
            ('commit_verifier_sha256','verifier_sha256'),('checkpoint_launcher_sha256','launcher_sha256'),
            ('checkpoint_runtime_config_sha256','runtime_config_sha256')):
            assert c[field]==r[release_key]
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(group['native_ids'])
        paths={}
        for kind,ref in c['files'].items():
            path=d/f'{kind}.parquet'
            assert path.resolve()==path and ref['path']==str(path)
            if kind in ('facts','dictionaries'):
                paths[kind]=(path,ref)
            else:
                verify(path,ref)
        keys,cs=keys_and_states(paths)
        available.update(paths.values())
        assert keys==nodes and seen.isdisjoint(keys) and c['keys']==len(keys)
        assert c['key_sha256']==key_digest(keys) and c['states']==cs
        seen|=keys
        phases[phase]|=keys
        states.update(cs)
        for n,ref in zip(group['native_ids'],c['coordinate_pins'],strict=True):
            coord=root/'native_coordinates'/f'{n}.parquet'
            verify(coord,ref)
            marker=coord.with_suffix('.json')
            assert load(marker)==ref
            verify(marker)
        commits.append(dict(part=d.name,phase=phase,keys=len(keys),states=cs,commit=verify(part),
                            key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))

    fail=[verify(p) for p in sorted(root.glob('failed_*.json'))]
    pending=[dict(path=str(d),files=[verify(p) for p in sorted(d.iterdir()) if p.is_file()])
             for d in sorted(root.glob('*_pending_*'))]
    pid=start['production_pid']
    inv=root/f'invocation_baseline_{pid}.json'
    ledger=root/f'io_baseline_{pid}.json'
    invocation=load(inv) if inv.exists() else None
    io=load(ledger) if ledger.exists() else None
    exit_code=int((HERE/f'native_{year}.exit').read_text())
    assert exit_code==end['tool_exit']==end['native_exit']
    log=(HERE/f'native_{year}.log').read_text()
    peak=re.findall(r'^\s*(\d+)\s+maximum resident set size\s*$',log,re.M)
    assert len(peak)<=1
    if exit_code==0:
        assert seen==expected and len(commits)==len(by_part) and not fail and not pending
        assert set(phases)==set(plan['phase_keys']) and all(len(p)==plan['phase_keys'][k]['keys'] for k,p in phases.items())
        assert invocation['identity']==identity and invocation['phase']=='baseline' and invocation['origin']=='REAL'
        assert (invocation['pid'],invocation['year'],invocation['bucket'])==(pid,year,8)
        assert invocation['scope_key_sha256']==r['batch_key_sha256']
        assert invocation['counts']['new_keys']==r['expected_keys'] and invocation['counts'].get('skipped_existing_keys',0)==0
        assert invocation['runtime_config_sha256']==r['runtime_config_sha256']
        assert 0<invocation['peak_rss_bytes']<invocation['peak_rss_cap_bytes']==r['peak_rss_cap_bytes']==2*1024**3
        assert invocation['checkpoint_owned_read_bytes']==invocation['checkpoint_control_read_bytes']==0
        assert invocation['original_quote_opens']==io['raw_source_opens']==0 and invocation['emitted_intermediate_gzip']==0
        assert invocation['owned_cache_encoded_bytes']+invocation['owned_cache_arrow_bytes']<=256*1024**2
        assert invocation['reference_cache_bytes']==301548 and io['control_bytes_actual_audit']<=64*1024**2
        assert io['formula_native_calls']==invocation['counts']['engine_native_calls'] and io['native_origin']=='REAL'
        assert {x['role'] for x in io['paths']}<={'control','references','EXACT_PREPARED_NATIVE_PART'}
    output=list(available.values())
    return dict(year=year,bucket=8,run_path=str(root),actual_keys=len(seen),expected_keys=len(expected),
                key_sha256=key_digest(seen),exact_planned_keys=seen==expected,identity=identity,
                native_exit=exit_code,pid=pid,states=dict(states),commits=commits,output_pins=output,
                output_pinned_bytes=sum(x['bytes'] for x in output),part_failures=fail,
                uncommitted_attempts=pending,
                phase_keys={k:len(v) for k,v in sorted(phases.items())},release=start['release'],plan=r['batch_plan'],
                prepared_input=r['prepared_manifest'],native_invocation=pin(inv) if invocation else None,
                io_receipt=pin(ledger) if io else None,
                native_time_reported_peak_bytes=int(peak[0]) if peak else None,
                runtime=None if invocation is None else {k:invocation[k] for k in (
                    'wall_s','peak_rss_bytes','peak_rss_cap_bytes','owned_cache_encoded_bytes',
                    'owned_cache_arrow_bytes','reference_cache_bytes','counts','original_quote_opens')})


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    batches=[assess(y) for y in (2015,2025)]
    assert len({b['run_path'] for b in batches})==2
    old=HERE.parent/'A_MONTH61跨期真实核算_v81'/'delivery_manifest.json'
    old_pin=pin(old)
    assert old_pin['sha256']=='f1df8c7557a07867c675e5a3bc949454b5b17bf5ad1a2246cf47f14f535f4f3f'
    status=('TWO_REAL_YEARS_PRODUCED_AWAITING_B71_VALUE_COMPARISON'
            if all(b['native_exit']==0 for b in batches) else 'AT_LEAST_ONE_A83_RUN_FAILED_RETAINED')
    aggregate=Counter()
    for b in batches:
        aggregate.update(b['states'])
    result=dict(status=status,batches=batches,old_a81_failed_delivery=old_pin,total_expected_keys=65514,
                total_committed_keys=sum(b['actual_keys'] for b in batches),total_states=dict(aggregate),
                sample_source='B71 frozen expectations',sample_sha256=EXPECTED,independent_samples=2928,
                independent_numerical_acceptance=False,raw_market_bodies_opened_by_finalizer=0,
                labels_ic_or_effect_tests_started=False)
    write('production_result.json',result)
    files=[pin(p) for p in sorted(HERE.iterdir()) if p.is_file() and p.name not in (
        'delivery_manifest.json','RESULT_READY.json')]
    write('delivery_manifest.json',dict(status=status,files=files,
        linked_parts=sum(len(b['commits']) for b in batches),raw_data_copies=0))
    write('RESULT_READY.json',dict(status=status,manifest=pin(HERE/'delivery_manifest.json'),
                                  result=pin(HERE/'production_result.json')))
    print(json.dumps(dict(status=status,keys=result['total_committed_keys'],
        batches=[{k:r[k] for k in ('year','pid','native_exit','actual_keys','states','runtime')} for r in batches]),
        ensure_ascii=False))


if __name__=='__main__':
    main()
