"""Read C133 receipts and file stats without reopening any data bodies."""
from pathlib import Path
from hashlib import sha256
from collections import Counter
import argparse
import json
import os

HERE = Path(__file__).resolve().parent
PROD = HERE.parent / 'C_技术265两桶断点恢复准备_v133'
OUT = PROD / 'real_fixed_reference_recovery_v1'


def verify(pred, explanation):
    if not pred:
        raise ValueError(explanation)


def metadata(path, ref=None):
    data = path.read_bytes()
    actual = dict(path=str(path), bytes=len(data), sha256=sha256(data).hexdigest())
    verify(ref is None or ref == actual, 'META_PIN '+path.name)
    return actual, json.loads(data)


def stat(ref):
    p = Path(ref['path'])
    verify(p.resolve() == p and p.is_file() and p.stat().st_size == ref['bytes'], 'LINKED_STAT '+p.name)


def write(path, obj):
    draft = path.with_name(path.name+'.pending')
    with draft.open('x') as f:
        json.dump(obj,f,ensure_ascii=False,sort_keys=True,indent=2)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    os.link(draft,path)
    draft.unlink()


def bucket_receipt(num, plan, scope, release):
    folder = OUT/f'bucket_{num}'
    c_ref, c = metadata(folder/'COMMIT.json')
    i_ref, indirect = metadata(folder/'RECOVERY_INPUTS.json')
    _, index = metadata(Path(indirect['checkpoints']['path']), indirect['checkpoints'])
    bound = next(x for x in scope['expected_bucket_bounds'] if x['bucket'] == num)
    target = {t['native']: t for t in bound['targets']}
    checkpoints = {x['native']: x for x in index}
    verify(len(index) == len(checkpoints) == len(target) and set(checkpoints) == set(target), 'FULL_CHECKPOINT_INDEX')
    verify(c['role'] == scope['profiles']['fixed'] and c['keys'] == bound['keys']
           and c['keys_sha256'] == bound['keys_sha256'] and sum(c['states'].values()) == c['keys'],
           'FULL_BUCKET_COMMIT_COUNTS')
    inputs = [x['pin'] for x in bound['parts']]
    verify(indirect['original_binding'] == dict(release=plan['bindings']['original_release'],readset=plan['bindings']['readset'],
           bucket=num,inputs=inputs), 'CHECKPOINT_BINDING')
    verify(c['cache_objects'] == [dict(path=x['path'],bytes=x['bytes'],pin_verified=True,returned=True) for x in inputs],
           'ORIGINAL_LOGICAL_CACHE_LEDGER')
    records = {int(Path(x['path']).name.split('.')[0]):x for x in c['files']}
    verify(len(records) == len(c['files']) == len(target) and set(records) == set(target), 'COMPLETE_COMMITTED_NATIVE_PINS')
    old = {x['native']: x for x in plan['retained']} if num == 35 else {}
    bodies = {}
    states = Counter()
    charged = Counter()
    for n, t in target.items():
        rec, window = records[n], checkpoints[n]
        p = folder/f'{n}.native.json.gz'
        if n in old:
            p = Path(old[n]['contents']['path'])
            verify({k:rec[k] for k in ('path','bytes','sha256')} == old[n]['contents'], 'EXACT_RETAINED_BYTES_PIN')
        verify(Path(rec['path']) == p and rec['keys'] == len(t['dates'])*316 and len(rec['canonical_sha256']) == 64,
               'EXACT_RESULT_PIN_AND_KEY_COUNT')
        stat(rec)
        stat(window['manifest'])
        body = dict(path=str(Path(window['manifest']['path']).with_name('window.parquet')), **window['body'])
        stat(body)
        bodies[n] = body
    ledger = indirect['physical_reads']
    verify(len({x['path'] for x in ledger}) == len(ledger), 'PHYSICAL_LEDGER_DISTINCT')
    for entry in ledger:
        verify(entry['returned'] and entry['pin_verified'] and entry['bytes'] == entry['requested_bytes'],
               'PHYSICAL_LEDGER_NOT_RETURNED')
        states[entry['category']] += 1
        charged[entry['category']] += entry['bytes']
    if num == 35:
        missing = {x['native'] for x in plan['missing']}
        verify(states.get('retained_35_result_body') == 63 and states.get('owned_35_checkpoint_body') == 11 and
               states.get('first_44_prepared', 0) == 0 and
               charged['retained_35_result_body'] == plan['proposed']['retained_result_body_read_bytes'] and
               charged['owned_35_checkpoint_body'] == plan['proposed']['old_checkpoint_bodies_read_bytes'],
               'EXACT_35_PARTIAL_RECOVERY_PHYSICAL_COUNTS')
        verify({x['path'] for x in ledger if x['category']=='owned_35_checkpoint_body'} == {bodies[n]['path'] for n in missing}
               and {x['path'] for x in ledger if x['category']=='retained_35_result_body'} == {records[n]['path'] for n in old},
               'EXACT_35_PARTIAL_RECOVERY_PHYSICAL_PATHS')
    else:
        verify(states == {'first_44_prepared':10} and charged == {'first_44_prepared':45300050} and
               {x['path'] for x in ledger} == {x['path'] for x in inputs}, 'EXACT_44_FIRST_PHYSICAL_READS')
    return dict(bucket=num,commit=c_ref,inputs=i_ref,index=indirect['checkpoints'],checkpoints=len(index),
                keys=c['keys'],keys_sha256=c['keys_sha256'],result_files=len(records),states=c['states'],
                result_encoded_bytes=sum(x['bytes'] for x in c['files']),read_counts=states,read_bytes=charged,
                reused_logical_files=len(old),release=release,actual_data_body_reads_by_collector=0,
                independent_formula_check=False,effects=False)


def main():
    arg = argparse.ArgumentParser(description=__doc__)
    mode = arg.add_mutually_exclusive_group(required=True)
    mode.add_argument('--bucket',choices=[35,44],type=int)
    mode.add_argument('--terminal',action='store_true')
    a = arg.parse_args()
    _, launch = metadata(HERE/'native_launch.json')
    release = launch['release']
    _, approved = metadata(Path(release['path']),release)
    _, plan = metadata(PROD/'recovery_plan.json',approved['recovery_plan'])
    _, scope = metadata(Path(plan['bindings']['readset']['path']),plan['bindings']['readset'])
    if a.bucket:
        receipt = bucket_receipt(a.bucket,plan,scope,release)
        write(HERE/f'bucket_{a.bucket}_handoff.json',receipt)
        print(f"C134_HANDOFF pid={os.getpid()} bucket={a.bucket} keys={receipt['keys']} commit={receipt['commit']['sha256']}")
        return
    native_exit = int((HERE/'native.exit').read_text().strip())
    pending = sorted(str(x) for x in OUT.rglob('*.pending'))
    if native_exit:
        failure_pin, failure = metadata(OUT/'FAILURE.json')
        verify(failure['pid'] == launch['pid'] and failure['automatic_retry'] is False and
               not (OUT/'READY.json').exists(),'ORIGINAL_FAILED_PRODUCER')
        write(HERE/'terminal_readback.json',dict(status='FAILED_OR_PARTIAL',exit=native_exit,producer=launch,
              failure=failure_pin,receipts=failure['commits'],read_ledger=failure['ledger'],pending=pending,
              actual_data_body_reads_by_collector=0,effects=False))
        return
    ready_pin, ready = metadata(OUT/'READY.json')
    receipts = [bucket_receipt(n,plan,scope,release) for n in (35,44)]
    verify(ready['commits'] == [x['commit'] for x in receipts] and ready['keys'] == sum(x['keys'] for x in receipts) == 162108
           and ready['pid'] == launch['pid'] and ready['source_reads'] == ready['native_first_rows'] == 0
           and ready['effects'] is False and ready['recovery_release'] == release and not pending,
           'ATOMIC_READY_AND_ALL_KEYS')
    verify(ready['peak_rss'] <= approved['caps']['peak_rss_bytes'], 'FROZEN_RSS_BUDGET')
    incremental = sum(p.stat().st_size for p in OUT.rglob('*') if p.is_file())
    verify(incremental+plan['old_budget_evidence']['bucket_35_bytes'] <= approved['caps']['combined_outputs_bytes'],
           'FROZEN_LOGICAL_OUTPUT_BUDGET')
    write(HERE/'terminal_readback.json',dict(status='PRODUCER_COMMITTED_PENDING_INDEPENDENT_QA',exit=native_exit,
          producer=launch,ready=ready_pin,receipts=receipts,peak_rss_bytes=ready['peak_rss'],
          actual_new_physical_bytes=incremental,actual_data_body_reads_by_collector=0,effects=False))
    print(f"C134_TERMINAL pid={os.getpid()} keys={ready['keys']} bytes={incremental}")


if __name__ == '__main__':
    main()
