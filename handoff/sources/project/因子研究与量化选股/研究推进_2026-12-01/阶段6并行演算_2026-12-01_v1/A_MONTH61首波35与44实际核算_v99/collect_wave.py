"""Reuse A96 structural readback for A98 cross-bucket native receipts."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import runpy
import time
import traceback

import pyarrow as pa


HERE=Path(__file__).resolve().parent
A98=HERE.parent/'A_MONTH61首波35与44生产准备_v98'
PRODUCERS=A98/'native_wave_v99'
JOBS=A98/'native_wave_v99_execution_binding.json'
HELPER=HERE.parent/'A_首桶全年真实核算_v79'/'finalize_full_year.py'
assert sha256(HELPER.read_bytes()).hexdigest()=='99b24a1c5cfb0c4ecfeb3e0498ea8ec837c92fa167d85362f50682b7d361036e'
reuse=runpy.run_path(str(HELPER))
pin,load,canonical,TABLES,key_digest,keys_and_states,project=(reuse[k] for k in (
    'pin','load','canonical','TABLES','key_digest','keys_and_states','project'))
UNITS=HERE.parent/'A_MONTH61桶00余13年计划与事前抽样_v94/source_unit_contract.json'
EARLY={(44,2019):('201906',634092),(44,2020):('202010',634220)}


def write(path,doc):
    with path.open('xb') as f:
        f.write(canonical(doc)+b'\n')


def check_early_nulls(project_paths,source_ids,target):
    assert pin(UNITS)['sha256']=='47723dd3614a00bb98b4eb0d927209d0dfed6229cfedde386b4e898f9f5734bb'
    source_units=load(UNITS)['sources']
    dictionaries=project(*project_paths['dictionaries'],['family','index','bytes'])
    by_family={}
    for row in dictionaries.to_pylist():
        if row['family'] in ('source','reason'):
            by_family.setdefault(row['family'],{})[row['index']]=json.loads(row['bytes'])
    facts=project(*project_paths['facts'],['native','period','source','raw_bits','state','reason'])
    items={}
    for row in facts.to_pylist():
        if (str(row['period']),row['native'])!=target:
            continue
        source=by_family['source'][row['source']]
        sid=source['source_id']
        assert sid not in items and row['state']==1 and row['raw_bits'] is None
        assert source['unit_basis']==source_units[sid]['output_unit'] and source['raw_kind']=='float64'
        items[sid]=dict(state='SOURCE_NULL',unit_basis=source['unit_basis'],
                        **{k:v for k,v in by_family['reason'][row['reason']].items() if k in ('reason','status')})
    assert set(items)==set(source_ids) and len(items)==61
    return dict(period=target[0],native=target[1],sources=items,actual_null_output_bits=61,
                bound_unit_contract=pin(UNITS))


def collect(job):
    year=job['calendar_year']
    bucket=job['bucket']
    job_id=job['year']
    release_path=Path(job['release'])
    assert pin(release_path)['sha256']==job['release_sha256']
    release=load(release_path)
    root=Path(release['run_path'])
    native_exit=PRODUCERS/f'exit_{job_id}.json'
    e=load(native_exit)
    assert (e['year'],e['release'],e['release_sha256'])==(job_id,job['release'],job['release_sha256'])
    assert e['argv']==job['argv']
    plan_path=Path(release['batch_plan']['path'])
    assert pin(plan_path)==release['batch_plan']
    plan=load(plan_path)
    scope=plan['exact_scope']
    expected={(m,n,s,'raw') for m,ns in scope['membership'].items() for n in ns for s in scope['source_ids']}
    assert len(expected)==release['expected_keys'] and release['bucket']==bucket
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
    early=None
    target=EARLY.get((bucket,year))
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
        if target is not None and any(key[:2]==target for key in target_keys):
            assert early is None
            early=check_early_nulls(project,scope['source_ids'],target)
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
        assert inv['identity']==identity and (inv['pid'],inv['year'],inv['bucket'])==(pid,year,bucket)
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
        if target is not None:
            assert early is not None
    cache=dict(year=year,bucket=bucket,job_id=job_id,native_exit=e['exit'],pid=pid,pty=e['pty'],scheduler_wall_s=e['wall_s'],
          tool_receipt=pin(native_exit),release=pin(release_path),plan=release['batch_plan'],run_path=str(root),
          identity=identity,expected_keys=len(expected),committed_keys=len(found),
          actual_key_sha256=key_digest(found),exact_planned_keys=found==expected,
          states=dict(states),parts=parts,linked_output_bytes=sum(v['bytes'] for v in stored.values()),
          all_linked_output_pins=list(stored.values()),failure_receipts=failures,uncommitted_attempts=pending,
          invocation=pin(invocation_path) if inv else None,io_receipt=pin(io_path) if io else None,
          early_history_readback=early,
          runtime=None if inv is None else {k:inv[k] for k in (
              'wall_s','peak_rss_bytes','peak_rss_cap_bytes','owned_cache_encoded_bytes',
              'owned_cache_arrow_bytes','reference_cache_bytes','counts','original_quote_opens')})
    print(json.dumps({k:cache[k] for k in ('job_id','bucket','year','native_exit','committed_keys','states','linked_output_bytes')},
                     ensure_ascii=False),flush=True)
    return cache


def envelope(cache):
    release=load(Path(cache['release']['path']))
    plan=load(Path(cache['plan']['path']))
    return dict(year=cache['year'],bucket=cache['bucket'],job_id=cache['job_id'],run_path=cache['run_path'],identity=cache['identity'],
        pid=cache['pid'],pty=cache['pty'],native_exit=cache['native_exit'],plan=cache['plan'],
        prepared_input=release['prepared_manifest'],release=cache['release'],
        exact_planned_keys=cache['exact_planned_keys'],expected_keys=cache['expected_keys'],
        actual_keys=cache['committed_keys'],key_sha256=cache['actual_key_sha256'],
        phase_keys={p:sum(c['keys'] for c in cache['parts'] if c['phase']==p) for p in plan['phase_keys']},
        states=cache['states'],commits=cache['parts'],output_pins=cache['all_linked_output_pins'],
        output_pinned_bytes=cache['linked_output_bytes'],part_failures=cache['failure_receipts'],
        uncommitted_attempts=cache['uncommitted_attempts'],native_invocation=cache['invocation'],
        io_receipt=cache['io_receipt'],runtime=cache['runtime'],native_scheduler_receipt=cache['tool_receipt'],
        early_history_readback=cache['early_history_readback'])


def completed_year(job):
    year=job['calendar_year']
    bucket=job['bucket']
    job_id=job['year']
    receipt=PRODUCERS/f'exit_{job_id}.json'
    if not receipt.is_file():
        return None
    try:
        native=load(receipt)
    except json.JSONDecodeError:
        return None
    output=HERE/f'job_{job_id}'
    ready=output/'RESULT_READY.json'
    if ready.exists():
        r=load(ready)
        assert r['manifest']==pin(output/'delivery_manifest.json') and r['result']==pin(output/'production_result.json')
        result=load(output/'production_result.json')['batches'][0]
        assert pin(receipt)==result['native_scheduler_receipt']
        return result
    cache=collect(job)
    result=envelope(cache)
    expected=load(Path(job['release']))
    expected_ready_sha=expected['independent_expectations_sha256']
    output.mkdir()
    status=('PRODUCED_AWAITING_B92_INDEPENDENT_COMPARISON' if native['exit']==0
            else 'NATIVE_FAILURE_AND_COMMITTED_PREFIX_RETAINED')
    product=output/'production_result.json'
    write(product,dict(status=status,batches=[result],independent_expectations_sha256=expected_ready_sha,
                       independent_numerical_acceptance=False,labels_ic_effects_started=False))
    manifest=output/'delivery_manifest.json'
    write(manifest,dict(status=status,files=[pin(product),pin(receipt),pin(PRODUCERS/f'native_{job_id}.log')],
                        original_data_copies=0,linked_parts=len(result['commits'])))
    write(output/'candidate_result_readset.json',dict(status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY',
        B92_expected_ready_sha256=expected_ready_sha,efficacy=False,
        years=[dict(bucket=bucket,year=year,job_id=job_id,manifest=pin(manifest),production_result=pin(product))]))
    write(ready,dict(status=status,manifest=pin(manifest),result=pin(product)))
    print(json.dumps(dict(bucket=bucket,year=year,job_id=job_id,status=status,ready=pin(ready),manifest=pin(manifest),
                          production_result=pin(product)),ensure_ascii=False),flush=True)
    return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--watch',action='store_true')
    parser.add_argument('--complete',action='store_true')
    args=parser.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    assert pin(JOBS)['sha256']=='c32bf215889067bef224144555ca18e86e6db62e2c23632ab1e08e9b85b9b45c'
    jobs=load(JOBS)['jobs']
    assert len(jobs)==32 and len({j['year'] for j in jobs})==32
    received={}
    issues={}
    while True:
        for j in jobs:
            identity=j['year']
            if identity in received or identity in issues:
                continue
            issue=HERE/f'readback_issue_{identity}.json'
            if issue.is_file():
                issues[identity]=pin(issue)
                continue
            try:
                result=completed_year(j)
            except (AssertionError,OSError,ValueError,KeyError,TypeError) as error:
                write(issue,dict(job_id=identity,error_type=type(error).__name__,
                    error=str(error),traceback=traceback.format_exc(limit=12)))
                issues[identity]=pin(issue)
                print(json.dumps(dict(job_id=identity,readback_issue=issues[identity]),ensure_ascii=False),flush=True)
            else:
                if result is not None:
                    received[identity]=result
        if not args.watch or len(received)+len(issues)==len(jobs):
            break
        time.sleep(4)
    if not args.complete:
        raise SystemExit(1 if issues else 0)
    native=load(PRODUCERS/'scheduler_result.json')
    result_by_label={r['year']:r for r in native['results']}
    assert native['automatic_retries']==0 and native['max_concurrent_children']==2
    assert set(result_by_label)=={r['year'] for r in jobs} and len(received)+len(issues)==32
    assert all(received[k]['native_exit']==result_by_label[k]['exit'] for k in received)
    native_tool=load(HERE/'scheduler_tool_exit.json')
    assert native_tool['exit_code']==int(any(r['exit'] for r in result_by_label.values()))
    batches=[received[k] for k in sorted(received)]
    count=sum(b['actual_keys'] for b in batches)
    states=Counter()
    for b in batches:states.update(b['states'])
    assert count==sum(states.values())
    ok=not issues and not native_tool['exit_code']
    assert not ok or count==949404
    status=('A99_32_REAL_ANNUAL_JOBS_AWAITING_INDEPENDENT_COMPARISON' if ok
            else 'A99_PARTIAL_OR_READBACK_ISSUES_RETAINED')
    path=HERE/'production_result.json'
    write(path,dict(status=status,total_expected_keys=949404,total_committed_keys=count,
        total_states=dict(states),batches=batches,unvalidated_jobs=issues,native_exit_failures={
            k:r['exit'] for k,r in result_by_label.items() if r['exit']},
        independent_samples=46848,independent_numerical_acceptance=False,
        labels_ic_effects_started=False,raw_market_body_opens_by_collector=0,
        actual_launch_binding=pin(JOBS),native_scheduler=pin(PRODUCERS/'scheduler_result.json'),
        native_tool_exit=pin(HERE/'scheduler_tool_exit.json')))
    manifest=HERE/'delivery_manifest.json'
    files=[pin(p) for p in sorted(HERE.rglob('*')) if p.is_file() and p not in
           (manifest,HERE/'RESULT_READY.json') and '__pycache__' not in p.parts]
    write(manifest,dict(status=status,files=files,external_native_scheduler=pin(PRODUCERS/'scheduler_result.json'),
                        linked_parts=sum(len(b['commits']) for b in batches),original_data_copies=0))
    write(HERE/'RESULT_READY.json',dict(status=status,manifest=pin(manifest),result=pin(path)))
    print(json.dumps(dict(status=status,keys=count,states=dict(states),manifest=pin(manifest)),ensure_ascii=False))


if __name__=='__main__':
    main()

