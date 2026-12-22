"""A93 structural readback for the released A96 bucket 00 years."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import pstats
import runpy
import time

import pyarrow as pa


HERE=Path(__file__).resolve().parent
PRODUCERS=HERE/'native'
HELPER=HERE.parent/'A_首桶全年真实核算_v79'/'finalize_full_year.py'
assert sha256(HELPER.read_bytes()).hexdigest()=='99b24a1c5cfb0c4ecfeb3e0498ea8ec837c92fa167d85362f50682b7d361036e'
reuse=runpy.run_path(str(HELPER))
pin,load,canonical,TABLES,key_digest,keys_and_states,project=(reuse[k] for k in (
    'pin','load','canonical','TABLES','key_digest','keys_and_states','project'))
UNITS=HERE.parent/'A_MONTH61桶00余13年计划与事前抽样_v94/source_unit_contract.json'
EARLY=('201709',121792)


def write(path,doc):
    with path.open('xb') as f:
        f.write(canonical(doc)+b'\n')


def check_early_nulls(project_paths,source_ids):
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
        if (str(row['period']),row['native'])!=EARLY:
            continue
        source=by_family['source'][row['source']]
        sid=source['source_id']
        assert sid not in items and row['state']==1 and row['raw_bits'] is None
        assert source['unit_basis']==source_units[sid]['output_unit'] and source['raw_kind']=='float64'
        items[sid]=dict(state='SOURCE_NULL',unit_basis=source['unit_basis'],
                        **{k:v for k,v in by_family['reason'][row['reason']].items() if k in ('reason','status')})
    assert set(items)==set(source_ids) and len(items)==61
    return dict(period=EARLY[0],native=EARLY[1],sources=items,actual_null_output_bits=61,
                bound_unit_contract=pin(UNITS))


def profile_summary(path):
    pp=pstats.Stats(str(path))
    selectors=(('input_native_read','thinrunner.py',('native',)),
               ('shared_engine_preparation','supply_a89.py',('prepared',)),
               ('shared_engine_calculation','supply_a89.py',('calculate',)),
               ('codec_encoder_row','codec.py',('add',)),
               ('codec_table_writer','thinrunner.py',('write_table',)),
               ('codec_decoder_rows','codec.py',('rows',)),
               ('entire_pack_includes_engine_generator','thinrunner.py',('pack',)))
    regions={}
    for label,name,functions in selectors:
        selected=[(fname,line,fun,rec) for (fname,line,fun),rec in pp.stats.items()
                  if Path(fname).name==name and fun in functions]
        assert len(selected)==1,(label,selected)
        fname,line,fun,(primitive,calls,self_s,inclusive_s,_)=selected[0]
        regions[label]=dict(function=fun,filename=fname,line=line,calls=calls,
                            primitive_calls=primitive,self_s=self_s,inclusive_s=inclusive_s)
    top=[dict(function=fn,filename=file,line=line,calls=x[1],self_s=x[2],inclusive_s=x[3])
         for (file,line,fn),x in sorted(pp.stats.items(),key=lambda pair:pair[1][2],reverse=True)[:16]]
    return dict(profiler='cProfile on the actual single A92 production run',profile_pin=pin(path),
                total_calls=pp.total_calls,total_profile_self_s=pp.total_tt,selected_regions=regions,
                top_by_exclusive_time=top,inclusive_times_may_overlap=True,
                the_profile_instruments_only_python_and_observed_native_calls=True,
                profile_overhead_not_measured_separately=True,no_duplicate_formula_run=True)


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
    assert len(expected)==release['expected_keys'] and release['bucket']==0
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
        if year==2017 and any(key[:2]==EARLY for key in target_keys):
            assert early is None
            early=check_early_nulls(project,scope['source_ids'])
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
        assert inv['identity']==identity and (inv['pid'],inv['year'],inv['bucket'])==(pid,year,0)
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
        if year==2017:
            assert early is not None
    profile_path=Path(job['profile']) if job.get('profile') else None
    profile=None
    if profile_path is not None and profile_path.is_file() and e['exit']==0:
        assert profile_path.parent==root and sum(p.stat().st_size for p in root.rglob('*') if p.is_file())<64*2**20
        try:
            profile=profile_summary(profile_path)
        except (AssertionError, OSError, ValueError, EOFError) as error:
            profile=dict(status='OPTIONAL_PROFILE_SUMMARY_UNAVAILABLE',profile_pin=pin(profile_path),
                         error=f'{type(error).__name__}: {error}')
    cache=dict(year=year,native_exit=e['exit'],pid=pid,pty=e['pty'],scheduler_wall_s=e['wall_s'],
          tool_receipt=pin(native_exit),release=pin(release_path),plan=release['batch_plan'],run_path=str(root),
          identity=identity,expected_keys=len(expected),committed_keys=len(found),
          actual_key_sha256=key_digest(found),exact_planned_keys=found==expected,
          states=dict(states),parts=parts,linked_output_bytes=sum(v['bytes'] for v in stored.values()),
          all_linked_output_pins=list(stored.values()),failure_receipts=failures,uncommitted_attempts=pending,
          invocation=pin(invocation_path) if inv else None,io_receipt=pin(io_path) if io else None,
          early_history_readback=early,profile_summary=profile,
          runtime=None if inv is None else {k:inv[k] for k in (
              'wall_s','peak_rss_bytes','peak_rss_cap_bytes','owned_cache_encoded_bytes',
              'owned_cache_arrow_bytes','reference_cache_bytes','counts','original_quote_opens')})
    print(json.dumps({k:cache[k] for k in ('year','native_exit','committed_keys','states','linked_output_bytes')},
                     ensure_ascii=False),flush=True)
    return cache


def envelope(cache):
    release=load(Path(cache['release']['path']))
    plan=load(Path(cache['plan']['path']))
    return dict(year=cache['year'],bucket=0,run_path=cache['run_path'],identity=cache['identity'],
        pid=cache['pid'],pty=cache['pty'],native_exit=cache['native_exit'],plan=cache['plan'],
        prepared_input=release['prepared_manifest'],release=cache['release'],
        exact_planned_keys=cache['exact_planned_keys'],expected_keys=cache['expected_keys'],
        actual_keys=cache['committed_keys'],key_sha256=cache['actual_key_sha256'],
        phase_keys={p:sum(c['keys'] for c in cache['parts'] if c['phase']==p) for p in plan['phase_keys']},
        states=cache['states'],commits=cache['parts'],output_pins=cache['all_linked_output_pins'],
        output_pinned_bytes=cache['linked_output_bytes'],part_failures=cache['failure_receipts'],
        uncommitted_attempts=cache['uncommitted_attempts'],native_invocation=cache['invocation'],
        io_receipt=cache['io_receipt'],runtime=cache['runtime'],native_scheduler_receipt=cache['tool_receipt'],
        early_history_readback=cache['early_history_readback'],profile_summary=cache['profile_summary'])


def completed_year(job,expected_ready_sha):
    year=job['year']
    receipt=PRODUCERS/f'exit_{year}.json'
    if not receipt.is_file():
        return None
    try:
        native=load(receipt)
    except json.JSONDecodeError:
        return None
    output=HERE/f'year_{year}'
    ready=output/'RESULT_READY.json'
    if ready.exists():
        r=load(ready)
        assert r['manifest']==pin(output/'delivery_manifest.json') and r['result']==pin(output/'production_result.json')
        result=load(output/'production_result.json')['batches'][0]
        assert pin(receipt)==result['native_scheduler_receipt']
        return result
    cache=collect(job)
    result=envelope(cache)
    output.mkdir()
    status=('PRODUCED_AWAITING_B84_INDEPENDENT_COMPARISON' if native['exit']==0
            else 'NATIVE_FAILURE_AND_COMMITTED_PREFIX_RETAINED')
    product=output/'production_result.json'
    write(product,dict(status=status,batches=[result],independent_expectations_sha256=expected_ready_sha,
                       independent_numerical_acceptance=False,labels_ic_effects_started=False))
    manifest=output/'delivery_manifest.json'
    write(manifest,dict(status=status,files=[pin(product),pin(receipt),pin(PRODUCERS/f'native_{year}.log')],
                        original_data_copies=0,linked_parts=len(result['commits'])))
    write(output/'candidate_result_readset.json',dict(status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY',
        B84_expected_ready_sha256=expected_ready_sha,efficacy=False,
        years=[dict(year=year,manifest=pin(manifest),production_result=pin(product))]))
    write(ready,dict(status=status,manifest=pin(manifest),result=pin(product)))
    print(json.dumps(dict(year=year,status=status,ready=pin(ready),manifest=pin(manifest),
                          production_result=pin(product)),ensure_ascii=False),flush=True)
    return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--complete',action='store_true')
    parser.add_argument('--watch',action='store_true')
    args=parser.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    started=load(HERE/'started_jobs.json')
    returned={}
    while True:
        for job in started['jobs']:
            if job['year'] not in returned:
                result=completed_year(job,started['expected_ready_sha256'])
                if result is not None:
                    returned[job['year']]=result
        if not args.watch or len(returned)==len(started['jobs']):
            break
        time.sleep(3)
    batches=[returned[y] for y in sorted(returned)]
    if not args.complete:
        return
    scheduler=load(PRODUCERS/'scheduler_result.json')
    assert scheduler['automatic_retries']==0 and scheduler['max_concurrent_children']==2
    assert len(batches)==13 and {b['year']:b['native_exit'] for b in batches}=={
        r['year']:r['exit'] for r in scheduler['results']}
    scheduler_exit=load(HERE/'scheduler_tool_exit.json')
    success=all(b['native_exit']==0 for b in batches)
    assert scheduler_exit['exit_code']==(0 if success else 1)
    states=Counter()
    for b in batches:
        states.update(b['states'])
    count=sum(b['actual_keys'] for b in batches)
    assert count==sum(states.values()) and (not success or count==392596)
    status=('A96_THIRTEEN_REAL_YEARS_AWAITING_B84_INDEPENDENT_COMPARISON' if success
            else 'A96_NATIVE_FAILURE_WITH_COMMITTED_PREFIX_RETAINED')
    product=HERE/'production_result.json'
    write(product,dict(status=status,batches=batches,total_expected_keys=392596,total_committed_keys=count,
                       total_states=dict(states),independent_samples=19032,independent_numerical_acceptance=False,
                       independent_expectations_sha256=started['expected_ready_sha256'],
                       scheduler_tool_exit=pin(HERE/'scheduler_tool_exit.json'),
                       labels_ic_effects_started=False,raw_market_body_opens_by_collector=0))
    files=[pin(p) for p in sorted(HERE.rglob('*')) if p.is_file() and p not in
           (HERE/'delivery_manifest.json',HERE/'RESULT_READY.json') and '__pycache__' not in p.parts]
    manifest=HERE/'delivery_manifest.json'
    write(manifest,dict(status=status,files=files,original_data_copies=0,
                        linked_parts=sum(len(b['commits']) for b in batches)))
    write(HERE/'RESULT_READY.json',dict(status=status,manifest=pin(manifest),result=pin(product)))
    print(json.dumps(dict(status=status,keys=count,states=dict(states),
        output_bytes=sum(b['output_pinned_bytes'] for b in batches),manifest=pin(manifest)),ensure_ascii=False))


if __name__=='__main__':
    main()

