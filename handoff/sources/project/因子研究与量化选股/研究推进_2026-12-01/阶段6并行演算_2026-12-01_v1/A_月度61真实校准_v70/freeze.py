"""Freeze the A70 run identities using already-verified payload pins."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil

H=Path(__file__).resolve().parent
A69=H.parent/'A_MONTH61共享计算与恢复_v69'
RUN=A69/'real_calibration_v70'


def require(b,reason):
    if not b:
        raise ValueError(reason)


def load(p):
    return json.loads(p.read_bytes())


def pin(path,hash_pin=None):
    if hash_pin is None:
        data=path.read_bytes()
        hash_pin=dict(bytes=len(data),sha256=sha256(data).hexdigest())
    require(path.stat().st_size==hash_pin['bytes'],'SIZE_DRIFT:'+str(path))
    return dict(path=str(path),relative_path=str(path.relative_to(H.parent)),
                bytes=hash_pin['bytes'],sha256=hash_pin['sha256'])


def save(path,obj):
    with path.open('x',encoding='utf8') as f:
        json.dump(obj,f,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())


def main():
    controls=load(H/'preflight.json')
    input_doc=load(RUN/'input/input_manifest.json')
    identity=input_doc['identity']
    run_id=input_doc['run_id']
    compared=load(H/'resume_vs_uninterrupted.json')
    require(run_id==compared['run_id'] and compared['status']=='A70_SELF_COMPARE_PASS'
            and compared['differences']==0 and compared['rows']==16287,'SELF_COMPARISON_NOT_COMPLETE')
    logs=load(H/'native_sessions.json')
    axes=('prefix','resume','idempotent','baseline','compare')
    require(set(logs)==set(axes),'NATIVE_SESSION_COVERAGE')
    threads={k:os.environ.get(k) for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','POLARS_MAX_THREADS')}
    require(set(threads.values())=={'2'},'THREAD_LIMIT_ENV')
    phases={}
    external=Counter()
    a68paths=[]
    a68refpaths=[]
    shards=[]
    by_year={p['year']:p for p in compared['per_year']}
    for phase in axes:
        log=H/(phase+'_native.log')
        status=H/(phase+'_native.exit')
        exit_code=int(status.read_text().strip())
        require(exit_code==logs[phase]['exit_code']==0 and logs[phase]['tty'] is True,'NATIVE_PHASE_EXIT')
        messages=[json.loads(l) for l in log.read_text().splitlines() if l.lstrip().startswith('{')]
        hit=messages[-1]
        if phase=='compare':
            require(hit['stage']=='A70_SELF_COMPARE_PASS' and hit['pid']==compared['pid'],'COMPARE_NATIVE_TRACE')
            phases[phase]=dict(logs[phase],pid=hit['pid'],rss_bytes=compared['peak_rss'],
               elapsed_s=compared['elapsed_seconds'],owned_result_encoded_bytes=compared['compressed_bytes_consumed'],
               owned_result_opens=compared['owned_result_files_opened'])
            continue
        require(hit['stage']=='A69_PHASE_COMPLETE' and hit['run_id']==run_id,'RUN_NATIVE_TRACE')
        if phase=='idempotent':
            require(hit['keys']==16287 and hit['context_calls']==0,'EMPTY_RESUME_NATIVE_TRACE')
            phases[phase]=dict(logs[phase],pid=hit['pid'],keys=hit['keys'],native_contexts=0,
                 rss_bytes=hit['peak_rss'],native_quote_cache_opens=0,A68_price_cache_opens=0,
                 A68_public_reference_opens=0,receipt_kind='stdout confirmation; runner reuses original resume receipt')
            continue
        producer=load(RUN/(phase+'_receipt.json'))
        require(hit['pid']==producer['pid'] and producer['run_id']==run_id and producer['original_quote_store_opens']==0
                and hit['keys']==producer['combined_scope_keys'] and hit['context_calls']==producer['formula_contexts'],
                'PHASE_RECEIPT_TRACE_MISMATCH')
        external.update(producer['actual_external_reads'])
        refs=[r for r in producer['read_events'] if r['category']=='a68_public']
        prices=[r for r in producer['read_events'] if r['category']=='a68']
        a68paths.extend(prices)
        a68refpaths.extend(refs)
        require(phase=='prefix' or not prices and not refs,'A68_REOPENED')
        phases[phase]=dict(logs[phase],pid=producer['pid'],keys_after_commit=producer['combined_scope_keys'],
             new_years=producer['years_newly_committed'],native_contexts=producer['formula_contexts'],
             native_cache_opens=producer['context_native_shards_read'],
             native_cache_encoded_read_bytes=producer['encoded_native_cache_bytes'],
             native_cache_arrow_decoded_bytes=producer['decoded_native_cache_arrow_bytes'],
             actual_external_reads=producer['actual_external_reads'],
             rss_bytes=producer['peak_rss_bytes'],elapsed_s=producer['elapsed_seconds'])
        if phase in ('resume','baseline'):
            d=RUN/('shards' if phase=='resume' else 'baseline')
            for year,r in producer['completed'].items():
                require(load(d/year/'commit.json')==r==by_year[year]['resumed' if phase=='resume' else 'baseline'],
                        'DURABLE_YEAR_COMMIT_DRIFT')
                shards.append(dict(kind=phase,year=year,commit=pin(d/year/'commit.json'),
                     payload=pin(d/year/'features.jsonl.gz',r['compressed']),
                     plain_sha256=r['plain_sha256'],key_sha256=r['key_sha256'],rows=r['keys'],states=r['states']))
    require(len(a68paths)==len({r['path'] for r in a68paths})==14 and external['a68']==8916884,
            'A68_14_OPEN_LEDGER')
    require(len(a68refpaths)==len({r['path'] for r in a68refpaths})==3 and external['a68_public']==301548,
            'A68_3_REFERENCE_OPEN_LEDGER')
    require(external['a68']+external['a68_decoded_arrow']<=controls['budget']['a68_encoded_plus_decoded'],'SOURCE_DECODE_CAP')
    peak=max(p['rss_bytes'] for p in phases.values())
    runtime_size=sum(p.stat().st_size for p in RUN.rglob('*') if p.is_file())
    require(peak<controls['budget']['rss'] and runtime_size<controls['budget']['output']
            and shutil.disk_usage(RUN).free>=controls['budget']['disk_reserved'],'RESOURCE_CAP')
    own=[pin(p) for p in sorted(H.iterdir()) if p.is_file() and p.name not in ('execution_receipt.json','delivery_manifest.json','READY.json')]
    numeric={f'input/{p["path"]}':p for p in identity['native_parts'].values()}
    numeric['input/references.json']=identity['reference_dto']
    for r in shards:
        item=r['payload']
        p=Path(item['path'])
        numeric[str(p.relative_to(RUN))]=item
    require(len(identity['native_parts'])==90 and len(shards)==10,'OWNED_CACHE_AND_RESULT_FILES')
    runtime=[pin(p,numeric.get(str(p.relative_to(RUN)))) for p in sorted(RUN.rglob('*')) if p.is_file()]
    require(sum(f['bytes'] for f in runtime)==runtime_size and sum(f['bytes'] for f in own)+runtime_size<controls['budget']['output'],
            'PRODUCTION_AND_DELIVERY_SPACE')
    p69=pin(A69/'delivery_manifest.json')
    require(p69['sha256']==controls['A69_manifest'],'FROZEN_A69_MANIFEST_DRIFT')
    require(all(pin(A69/p['relative_path'])['sha256']==p['sha256']
                for p in controls['execution_code_and_contract_pins']),'FROZEN_A69_CODE_DRIFT')
    prefix_result_bytes=sum(p['resumed']['compressed']['bytes'] for p in compared['per_year']
                            if p['year'] in ('2010','2019'))
    whole_result_bytes=sum(p['resumed']['compressed']['bytes'] for p in compared['per_year'])
    own_result_io=dict(basis='Reconstructed exact payload size and file count from frozen verifier open paths and successful commits. Not filesystem or device telemetry.',
                       prefix=dict(opens=2,bytes=prefix_result_bytes),
                       resume=dict(opens=5,bytes=whole_result_bytes),
                       repeated_resume=dict(opens=5,bytes=whole_result_bytes),
                       baseline=dict(opens=5,bytes=whole_result_bytes),
                       streaming_comparison=dict(opens=compared['owned_result_files_opened'],
                                                bytes=compared['compressed_bytes_consumed'],measured_by_stream=True))
    receipt=dict(status='A70_PRODUCTION_AND_SELF_COMPARISON_COMPLETE_AWAIT_C76_INDEPENDENT_ACCEPTANCE',
      scope_profile=identity['scope_profile'],run_id=run_id,release=controls['controller_receipt'],
      release_sha256=controls['controller_sha256'],native_phases=phases,pty_native_terminal_sessions=True,
      native_terminal_ui_opened=False,output_states=compared['states'],keys=16287,
      time_and_leaf_checks=dict(differences=0,compared_full_result_fields=True,
         output_unit_float_state_clock_exact=True,leaf_occurrences=compared['leaves']),
      a68_cache_and_public_read_counts=dict(price_parts=len(a68paths),public_references=len(a68refpaths),
         streams=a68paths+a68refpaths,actual_external_reads_prefix_resume_baseline=external),
      outputs=dict(run_directory=str(RUN),runtime_bytes=runtime_size,peak_rss_bytes=peak,
          result_compressed_total_bytes=sum(k['payload']['bytes'] for k in shards),
          free_bytes_after=shutil.disk_usage(RUN).free),
      owned_native_read_bytes=sum(p.get('native_cache_encoded_read_bytes',0) for p in phases.values()),
      owned_native_shard_read_count=sum(p.get('native_cache_opens',0) for p in phases.values()),
      owned_public_reference_DTO_reads=dict(opens=3,bytes=3*identity['reference_dto']['bytes']),
      owned_result_read_accounting=own_result_io,
      measurement='Producer receipts count encoded filesystem reads and Arrow decoded bytes. Resume, identical retry and baseline can read committed output files. No device-level IO measurement.',
      repeat_resume_native_calculations=0,original_quote_opens=0,prior_accepted_numeric_outputs_opened=0,
      independent_expected_numeric_body_opened=0,labels=0,effect_tests=0,full_history_production=False,
      actual_publication_unknown=True,controller_independent_acceptance=None,
      commands_are_bound_to_native_logs=True)
    save(H/'execution_receipt.json',receipt)
    own.append(pin(H/'execution_receipt.json'))
    manifest=dict(status=receipt['status'],run_id=run_id,release={'path':controls['controller_receipt'],'sha256':controls['controller_sha256']},
        a69_frozen=p69,C76_control_pins=controls['C76_control_pins'],
        files=own+runtime,file_count=len(own)+len(runtime),part_commits=shards,
        comparison=pin(H/'resume_vs_uninterrupted.json'),runtime_not_duplicated=True)
    save(H/'delivery_manifest.json',manifest)
    save(H/'READY.json',dict(status=receipt['status'],run_id=run_id,manifest=pin(H/'delivery_manifest.json'),
                            execution_receipt=pin(H/'execution_receipt.json'),production_rows=16287,
                            comparison_mismatches=0,independent_acceptance=None))
    print(json.dumps(dict(stage='A70_FROZEN',files=manifest['file_count'],bytes=runtime_size,run_id=run_id,
          readback_sha256=pin(H/'delivery_manifest.json')['sha256'],peak_rss=peak),ensure_ascii=False))


if __name__=='__main__':
    main()
