"""Collect each exited producer's physical keys, state counts and linked pins."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import runpy

import pyarrow as pa


HERE=Path(__file__).resolve().parent
PRODUCERS=HERE/'production_ptys'
HELPER=HERE.parent/'A_首桶全年真实核算_v79'/'finalize_full_year.py'
assert sha256(HELPER.read_bytes()).hexdigest()=='99b24a1c5cfb0c4ecfeb3e0498ea8ec837c92fa167d85362f50682b7d361036e'
reuse=runpy.run_path(str(HELPER))
pin,load,canonical,TABLES,key_digest,keys_and_states=(reuse[k] for k in (
    'pin','load','canonical','TABLES','key_digest','keys_and_states'))


def write(path,doc):
    with path.open('xb') as f:
        f.write(canonical(doc)+b'\n')


def collect(job):
    year=job['year']
    release_path=Path(job['release'])
    assert pin(release_path)['sha256']==job['release_sha256']
    release=load(release_path)
    root=Path(release['run_path'])
    native_exit=PRODUCERS/f'exit_{year}.json'
    e=load(native_exit)
    assert (e['year'],e['release'],e['release_sha256'])==(year,job['release'],job['release_sha256'])
    assert e['argv']==job['argv']
    plan_path=Path(release['batch_plan']['path'])
    assert pin(plan_path)==release['batch_plan']
    plan=load(plan_path)
    scope=plan['exact_scope']
    expected={(m,n,s,'raw') for m,ns in scope['membership'].items() for n in ns for s in scope['source_ids']}
    assert len(expected)==job['keys']==release['expected_keys']
    assert key_digest(expected)==release['batch_key_sha256']
    by_part={}
    for ph,segment in plan['phase_keys'].items():
        for node in segment['microbatches']:
            name=f'{ph}_{node["sequence"]:02d}'
            keys={k for k in expected if k[0] in segment['periods'] and k[1] in node['native_ids']}
            assert len(keys)==node['keys']<=2048 and key_digest(keys)==node['expected_canonical_key_sha256']
            by_part[name]=(node,keys)

    stored={}
    def verify(path,expected_pin=None):
        assert path.resolve()==path
        if path not in stored:
            stored[path]=pin(path)
        if expected_pin is not None:
            assert stored[path]==expected_pin
        return stored[path]

    found=set()
    states=Counter()
    parts=[]
    identity=None
    baseline=root/'baseline'
    for d in sorted(baseline.iterdir() if baseline.is_dir() else ()):
        node,target_keys=by_part[d.name]
        cp=d/'commit.json'
        c=load(cp)
        ph=d.name.split('_',1)[0]
        identity=c['identity'] if identity is None else identity
        assert c['part']==d.name and c['phase']==ph and c['identity']==identity and c['result_origin']=='REAL'
        assert c['complete_wire_match'] is c['no_intermediate_gzip'] is True
        for key,authority in (('commit_schema_version','checkpoint_schema_version'),
            ('commit_verifier_sha256','verifier_sha256'),('checkpoint_launcher_sha256','launcher_sha256'),
            ('checkpoint_runtime_config_sha256','runtime_config_sha256')):
            assert c[key]==release[authority]
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(node['native_ids'])
        project={}
        for kind,ref in c['files'].items():
            path=d/f'{kind}.parquet'
            assert path.resolve()==path and ref['path']==str(path)
            if kind in ('facts','dictionaries'):
                project[kind]=(path,ref)
            else:
                verify(path,ref)
        keys,part_states=keys_and_states(project)
        stored.update(project.values())
        assert keys==target_keys and len(keys)==c['keys'] and found.isdisjoint(keys)
        assert key_digest(keys)==c['key_sha256'] and part_states==c['states']
        found|=keys
        states.update(part_states)
        for native,ref in zip(node['native_ids'],c['coordinate_pins'],strict=True):
            p=root/'native_coordinates'/f'{native}.parquet'
            verify(p,ref)
            marker=p.with_suffix('.json')
            assert load(marker)==ref
            verify(marker)
        parts.append(dict(part=d.name,phase=ph,keys=len(keys),states=part_states,
                          commit=verify(cp),key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))
    failures=[verify(f) for f in sorted(root.glob('failed_*.json'))]
    pending=[dict(path=str(d),files=[verify(p) for p in sorted(d.iterdir()) if p.is_file()])
             for d in sorted(root.glob('*_pending_*'))]
    pid=e['pid']
    invocation_path=root/f'invocation_baseline_{pid}.json'
    io_path=root/f'io_baseline_{pid}.json'
    inv=load(invocation_path) if invocation_path.exists() else None
    io=load(io_path) if io_path.exists() else None
    if e['exit']==0:
        assert found==expected and len(parts)==len(by_part) and not pending and not failures
        assert inv['identity']==identity and (inv['pid'],inv['year'],inv['bucket'])==(pid,year,8)
        assert inv['phase']=='baseline' and inv['origin']=='REAL' and inv['scope_key_sha256']==release['batch_key_sha256']
        assert inv['counts']['new_keys']==len(expected) and inv['counts'].get('skipped_existing_keys',0)==0
        assert inv['runtime_config_sha256']==release['runtime_config_sha256']
        assert 0<inv['peak_rss_bytes']<inv['peak_rss_cap_bytes']==release['peak_rss_cap_bytes']
        assert inv['checkpoint_owned_read_bytes']==inv['checkpoint_control_read_bytes']==0
        assert inv['owned_cache_encoded_bytes']+inv['owned_cache_arrow_bytes']<=256*2**20
        assert inv['reference_cache_bytes']==301548 and io['control_bytes_actual_audit']<=64*2**20
        assert inv['original_quote_opens']==io['raw_source_opens']==inv['emitted_intermediate_gzip']==0
        assert io['formula_native_calls']==inv['counts']['engine_native_calls'] and io['native_origin']=='REAL'
        assert {x['role'] for x in io['paths']}<={'control','references','EXACT_PREPARED_NATIVE_PART'}
    cache=dict(year=year,native_exit=e['exit'],pid=pid,pty=e['pty'],scheduler_wall_s=e['wall_s'],
          tool_receipt=pin(native_exit),release=pin(release_path),plan=release['batch_plan'],run_path=str(root),
          identity=identity,expected_keys=len(expected),committed_keys=len(found),
          actual_key_sha256=key_digest(found),exact_planned_keys=found==expected,
          states=dict(states),parts=parts,linked_output_bytes=sum(v['bytes'] for v in stored.values()),
          all_linked_output_pins=list(stored.values()),failure_receipts=failures,uncommitted_attempts=pending,
          invocation=pin(invocation_path) if inv else None,io_receipt=pin(io_path) if io else None,
          runtime=None if inv is None else {k:inv[k] for k in (
              'wall_s','peak_rss_bytes','peak_rss_cap_bytes','owned_cache_encoded_bytes',
              'owned_cache_arrow_bytes','reference_cache_bytes','counts','original_quote_opens')})
    write(HERE/'year_receipts'/f'{year}.json',cache)
    print(json.dumps({k:cache[k] for k in ('year','native_exit','committed_keys','states','linked_output_bytes')},
                     ensure_ascii=False),flush=True)
    return cache


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--complete',action='store_true')
    args=parser.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    jobs=load(HERE/'execution_binding.json')['jobs']
    (HERE/'year_receipts').mkdir(exist_ok=True)
    completed=[]
    for job in jobs:
        year=job['year']
        p=HERE/'year_receipts'/f'{year}.json'
        if p.exists():
            result=load(p)
            assert pin(PRODUCERS/f'exit_{year}.json')==result['tool_receipt']
            completed.append(result)
        elif (PRODUCERS/f'exit_{year}.json').exists():
            completed.append(collect(job))
    if not args.complete:
        return
    scheduler=load(PRODUCERS/'scheduler_result.json')
    assert scheduler['automatic_retries']==0 and scheduler['max_concurrent_children']==2
    assert len(completed)==len(jobs)==len(scheduler['results'])==13
    assert {n['year']:n['native_exit'] for n in completed}=={n['year']:n['exit'] for n in scheduler['results']}
    native=load(HERE/'scheduler_exit.json')
    successful=all(x['native_exit']==0 for x in completed)
    assert native['tool_exit']==native['persisted_exit']==(0 if successful else 1)
    states=Counter()
    for result in completed:
        states.update(result['states'])
    aggregate=sum(x['committed_keys'] for x in completed)
    assert aggregate==sum(states.values()) and (not successful or aggregate==455182)
    files=[pin(HERE/'year_receipts'/f'{result["year"]}.json') for result in completed]
    out=dict(status='A87_ALL_13_YEARS_PRODUCED_AWAITING_INDEPENDENT_NUMERICAL_COMPARISON' if successful
                   else 'A87_AT_LEAST_ONE_YEAR_FAILED_WITH_PREFIX_RETAINED',
             expected=455182,committed=aggregate,states=dict(states),
             exited_years=len(completed),failed_years=[x['year'] for x in completed if x['native_exit']!=0],
             parts=sum(len(x['parts']) for x in completed),year_receipts=files,
             overall_inputs=pin(HERE/'execution_binding.json'),scheduler=pin(PRODUCERS/'scheduler_result.json'),
             peak_rss_bytes=max((x['runtime']['peak_rss_bytes'] for x in completed if x['runtime']),default=None),
             output_bytes=sum(x['linked_output_bytes'] for x in completed),
             independent_B75_sample_expected_size=20008,num_independently_compared_here=0,
             raw_market_bodies_opened_by_collector=0,no_label_ic_or_effect_runs=True)
    write(HERE/'production_result.json',out)
    members=[pin(p) for p in sorted(HERE.rglob('*')) if p.is_file() and p.name not in (
        'delivery_manifest.json','RESULT_READY.json') and '__pycache__' not in p.parts]
    write(HERE/'delivery_manifest.json',dict(status=out['status'],files=members,frozen_year_receipts=files))
    write(HERE/'RESULT_READY.json',dict(status=out['status'],manifest=pin(HERE/'delivery_manifest.json'),
                                      result=pin(HERE/'production_result.json')))
    print(json.dumps({k:out[k] for k in ('status','committed','states','parts','output_bytes')},ensure_ascii=False))


if __name__=='__main__':
    main()
