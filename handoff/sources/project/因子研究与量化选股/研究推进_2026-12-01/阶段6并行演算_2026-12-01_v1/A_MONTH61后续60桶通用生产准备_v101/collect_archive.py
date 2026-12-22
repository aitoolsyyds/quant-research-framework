"""Reuse A99 structural result validation for an exact A101 execution archive."""
import argparse
import json
from pathlib import Path

from wave_adapter import HERE, NUM, doc, read, save


def support(archive):
    src=NUM/'A_MONTH61首波35与44实际核算_v99/collect_wave.py'
    raw,_=read(src,'256a28c6d2072f7902b892f70701fc6c1439ea5f88dbca936ec962788daaa05c')
    module={'__file__':str(src),'__name__':'_a101_frozen_result_validator'}
    exec(compile(raw,str(src),'exec'),module)
    module['HERE']=archive
    module['PRODUCERS']=archive/'native'
    module['EARLY']={}
    module['pa'].set_cpu_count(2)
    module['pa'].set_io_thread_count(2)
    return module


def verify_early(module,planned,result):
    plan=doc(result['plan']['path'],result['plan'])
    commits={part['part']:part['commit'] for part in result['commits']}
    early=[]
    for row in planned['early_history']:
        month,native=row['period_id'],row['native']
        phase,= [label for label,p in plan['phase_keys'].items() if month in p['periods']]
        node,= [node for node in plan['phase_keys'][phase]['microbatches'] if native in node['native_ids']]
        cp=commits[f'{phase}_{node["sequence"]:02d}']
        files=doc(cp['path'],cp)['files']
        physical={kind:(Path(files[kind]['path']),files[kind]) for kind in ('facts','dictionaries')}
        early.append(module['check_early_nulls'](physical,plan['exact_scope']['source_ids'],(month,native)))
    return early


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--archive',type=Path,required=True)
    p.add_argument('--binding-sha256',required=True)
    args=p.parse_args()
    archive=args.archive.resolve()
    assert archive.parent.parent==HERE/'waves'
    execution=doc(archive/'execution_binding.json',args.binding_sha256)
    release_index=execution['index']
    releases=doc(release_index['path'],release_index['sha256'])
    wave=doc(archive.parent/'wave_plan.json',releases['wave_plan'])
    plans={j['job_id']:j for j in wave['ordered_jobs']}
    module=support(archive)
    pin=module['pin']
    for job in execution['jobs']:
        label=job['year']
        native_exit=archive/'native'/f'exit_{label}.json'
        out=archive/f'job_{label}'
        if not native_exit.is_file() or out.exists():
            continue
        # Scheduler exit receipts are written once. A caller can retry this
        # metadata check after the child receipt finishes being flushed.
        try:
            exit_receipt=json.loads(native_exit.read_bytes())
        except json.JSONDecodeError:
            continue
        result=module['envelope'](module['collect'](job))
        if not exit_receipt['exit']:
            result['early_history_readback']=verify_early(module,plans[label],result)
        state=('PRODUCED_AWAITING_INDEPENDENT_COMPARISON' if not exit_receipt['exit']
               else 'NATIVE_FAILURE_PREFIX_RETAINED')
        release=doc(job['release'],job['release_sha256'])
        ready_sha=release['independent_expectations_sha256']
        out.mkdir()
        product=save(out/'production_result.json',dict(status=state,batches=[result],
            independent_expectations_sha256=ready_sha,independent_numerical_acceptance=False,efficacy_started=False))
        manifest=save(out/'delivery_manifest.json',dict(status=state,files=[product,pin(native_exit),
                      pin(archive/'native'/f'native_{label}.log')],raw_copies=0))
        save(out/'candidate_result_readset.json',dict(status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY',
            independent_expected_ready_sha256=ready_sha,efficacy=False,years=[dict(
              bucket=job['bucket'],year=job['calendar_year'],job_id=label,production_result=product,manifest=manifest)]))
        ready=save(out/'RESULT_READY.json',dict(status=state,result=product,manifest=manifest))
        print(json.dumps(dict(job_id=label,ready=ready),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
