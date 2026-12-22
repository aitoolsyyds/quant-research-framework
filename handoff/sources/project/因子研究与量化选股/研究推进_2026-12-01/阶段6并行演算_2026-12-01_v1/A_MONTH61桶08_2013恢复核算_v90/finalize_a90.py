"""Validate the A89 recovery and emit an A83-shaped comparison inventory."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import runpy

import pyarrow as pa


HERE=Path(__file__).resolve().parent
HELPER=HERE.parent/'A_首桶全年真实核算_v79'/'finalize_full_year.py'
assert sha256(HELPER.read_bytes()).hexdigest()=='99b24a1c5cfb0c4ecfeb3e0498ea8ec837c92fa167d85362f50682b7d361036e'
shared=runpy.run_path(str(HELPER))
pin,load,canonical,TABLES,project,key_digest,keys_and_states=(
    shared[n] for n in ('pin','load','canonical','TABLES','project','key_digest','keys_and_states'))
OLD=HERE.parent/'A_MONTH61桶08余13年真实核算_v87'/'year_receipts'/'2013.json'
TARGET=('201304',165896)


def write(name,value):
    path=HERE/name
    with path.open('xb') as f:
        f.write(canonical(value)+b'\n')
    return pin(path)


def inspect_target(paths,patch_sources):
    dictionaries=project(*paths['dictionaries'],['family','index','bytes'])
    by_family={}
    for item in dictionaries.to_pylist():
        if item['family'] in ('source','reason','clock'):
            by_family[(item['family'],item['index'])]=json.loads(item['bytes'])
    facts=project(*paths['facts'],['native','period','source','state','raw_bits','reason','clock'])
    output=[]
    for item in facts.to_pylist():
        if (str(item['period']),item['native'])!=TARGET:
            continue
        source=by_family['source',item['source']]
        why=by_family['reason',item['reason']]
        clock=by_family['clock',item['clock']]
        assert item['state']==1 and item['raw_bits'] is None
        assert source['raw_kind']=='float64' and source['component_id']=='raw'
        assert clock['observation_endpoint']=='2013-04-30'
        assert clock['signal_available_at']==clock['qualification_model_clock']=='2013-05-01T20:00:01+00:00'
        assert clock['actual_published_at'] is clock['actual_available_at'] is None
        if source['source_id'] in patch_sources:
            assert why['reason']=='NO_OBSERVED_INPUT_HISTORY'
            assert clock['latest_input_available_at'] is None and source['unit_basis']!='bound project units'
        output.append(dict(source=source['source_id'],unit=source['unit_basis'],reason=why.get('reason'),
                           known_null_reason=why.get('known_null_reason'),
                           state='SOURCE_NULL',raw=None,clock=clock['signal_available_at']))
    assert len(output)==61 and len({r['source'] for r in output})==61
    assert len({r['source'] for r in output if r['reason']=='NO_OBSERVED_INPUT_HISTORY'})==len(patch_sources)==47
    return output


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    start=load(HERE/'start_2013.json')
    exit_note=load(HERE/'exit_2013.json')
    release_path=Path(start['release']['path'])
    assert pin(release_path)==start['release']
    release=load(release_path)
    root=Path(release['run_path'])
    old=pin(OLD)
    assert old['sha256']=='2c460d9ec3816dd639c3b81864b76f63fcb1f2394f73e43e135e1cef80675783'
    assert load(OLD)['native_exit']==1 and load(OLD)['committed_keys']==0
    patch_output=root.parent/'verification.json'
    patch_sources=set(load(patch_output)['artificial']['empty_history_ids_by_source'])
    assert len(patch_sources)==47
    plan_path=Path(release['batch_plan']['path'])
    assert pin(plan_path)==release['batch_plan']
    plan=load(plan_path)
    s=plan['exact_scope']
    aim={(m,n,z,'raw') for m,ns in s['membership'].items() for n in ns for z in s['source_ids']}
    assert len(aim)==32879 and key_digest(aim)==release['batch_key_sha256']
    want={}
    for ph,step in plan['phase_keys'].items():
        for node in step['microbatches']:
            tag=f'{ph}_{node["sequence"]:02d}'
            keys={k for k in aim if k[0] in step['periods'] and k[1] in node['native_ids']}
            assert len(keys)==node['keys'] and key_digest(keys)==node['expected_canonical_key_sha256']
            want[tag]=(node,keys)
    got=set()
    counts=Counter()
    phase_counts=Counter()
    commits=[]
    physical={}
    target=None
    identity=None

    def verify(path,ref=None):
        assert path.resolve()==path
        if path not in physical:
            physical[path]=pin(path)
        if ref is not None:
            assert physical[path]==ref
        return physical[path]

    baseline=root/'baseline'
    for d in sorted(baseline.iterdir() if baseline.exists() else []):
        node,keys=want[d.name]
        cpath=d/'commit.json'
        c=load(cpath)
        identity=c['identity'] if identity is None else identity
        assert c['identity']==identity and c['part']==d.name and c['result_origin']=='REAL'
        assert c['phase']==d.name.split('_',1)[0] and c['complete_wire_match'] is c['no_intermediate_gzip'] is True
        for field,rkey in (('commit_schema_version','checkpoint_schema_version'),
             ('checkpoint_launcher_sha256','launcher_sha256'),('commit_verifier_sha256','verifier_sha256'),
             ('checkpoint_runtime_config_sha256','runtime_config_sha256')):
            assert c[field]==release[rkey]
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(node['native_ids'])
        inputs={}
        for k,f in c['files'].items():
            p=d/f'{k}.parquet'
            assert p.resolve()==p and f['path']==str(p)
            if k in ('facts','dictionaries'):
                inputs[k]=(p,f)
            else:
                verify(p,f)
        actual,states=keys_and_states(inputs)
        physical.update(inputs.values())
        assert actual==keys and got.isdisjoint(actual) and len(actual)==c['keys']
        assert key_digest(actual)==c['key_sha256'] and states==c['states']
        if any(k[:2]==TARGET for k in actual):
            assert target is None
            target=inspect_target(inputs,patch_sources)
        got|=actual
        counts.update(states)
        phase_counts[c['phase']]+=len(actual)
        for n,ref in zip(node['native_ids'],c['coordinate_pins'],strict=True):
            p=root/'native_coordinates'/f'{n}.parquet'
            verify(p,ref)
            marker=p.with_suffix('.json')
            assert load(marker)==ref
            verify(marker)
        commits.append(dict(part=d.name,phase=c['phase'],keys=c['keys'],states=states,
           commit=verify(cpath),key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))

    code=int((HERE/'native_2013.exit').read_text())
    assert code==exit_note['native_exit']==exit_note['tool_exit']
    pid=start['pid']
    i_path=root/f'invocation_baseline_{pid}.json'
    q_path=root/f'io_baseline_{pid}.json'
    i=load(i_path) if i_path.exists() else None
    q=load(q_path) if q_path.exists() else None
    failed=[verify(p) for p in sorted(root.glob('failed_*.json'))]
    pending=[dict(path=str(d),files=[verify(p) for p in sorted(d.iterdir()) if p.is_file()])
             for d in sorted(root.glob('*_pending_*'))]
    if code==0:
        assert got==aim and len(commits)==len(want) and not failed and not pending
        assert dict(phase_counts)=={name:p['keys'] for name,p in plan['phase_keys'].items()} and target is not None
        assert i['origin']=='REAL' and i['identity']==identity and i['scope_key_sha256']==release['batch_key_sha256']
        assert (i['pid'],i['bucket'],i['year'])==(pid,8,2013) and i['counts']['new_keys']==32879
        assert 0<i['peak_rss_bytes']<i['peak_rss_cap_bytes']==release['peak_rss_cap_bytes']
        assert i['owned_cache_encoded_bytes']+i['owned_cache_arrow_bytes']<=256*2**20
        assert q['raw_source_opens']==i['original_quote_opens']==0 and q['native_origin']=='REAL'
        assert i['reference_cache_bytes']==301548 and q['control_bytes_actual_audit']<=64*2**20
        assert {r['role'] for r in q['paths']}<={'control','references','EXACT_PREPARED_NATIVE_PART'}
    target_pin=write('original_no_history_branch_readback.json',dict(target=TARGET,outputs=target,
                       output_readback_only=True,independent_comparison_done=False))
    status='A90_RECOVERED_2013_AWAITING_INDEPENDENT_COMPARISON' if code==0 else 'A90_FAILED_PREFIX_RETAINED'
    batch=dict(year=2013,bucket=8,run_path=str(root),identity=identity,pid=pid,native_exit=code,
        plan=release['batch_plan'],prepared_input=release['prepared_manifest'],release=start['release'],
        exact_planned_keys=got==aim,expected_keys=32879,actual_keys=len(got),key_sha256=key_digest(got),
        phase_keys=dict(phase_counts),states=dict(counts),output_pins=list(physical.values()),
        output_pinned_bytes=sum(r['bytes'] for r in physical.values()),commits=commits,
        part_failures=failed,uncommitted_attempts=pending,original_A87_failed_receipt=old,
        runner_version_pins=dict(launcher_sha256=release['launcher_sha256'],
                                 patch_members=release['a89_unit_patch_members']),
        native_invocation=pin(i_path) if i else None,io_receipt=pin(q_path) if q else None,
        original_failure_branch_readback=target_pin,
        runtime=None if i is None else {k:i[k] for k in ('wall_s','peak_rss_bytes','owned_cache_encoded_bytes',
                 'owned_cache_arrow_bytes','reference_cache_bytes','counts','original_quote_opens')})
    product=write('production_result.json',dict(status=status,batches=[batch],effects_started=False,
                  labels_ic_or_effect_tests_started=False,independent_B75_sample_size=1525,
                  independently_compared_here=0,original_market_payload_opens_by_finalizer=0))
    entries=[pin(p) for p in sorted(HERE.iterdir()) if p.is_file() and p.name not in (
        'delivery_manifest.json','RESULT_READY.json')]
    manifest=write('delivery_manifest.json',dict(status=status,files=entries,original_A87_failed_receipt=old))
    write('RESULT_READY.json',dict(status=status,manifest=manifest,result=product))
    print(json.dumps(dict(status=status,keys=batch['actual_keys'],states=counts,
         parts=len(commits),pinned_bytes=batch['output_pinned_bytes'],runtime=batch['runtime'],
         manifest=manifest['sha256']),ensure_ascii=False))


if __name__=='__main__':
    main()
