"""Find and prepare the earliest permitted MONTH61 gap without opening production data."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
SCOPE = 'month61.33.2014'
BUCKET, YEAR = 33, 2014
sys.path.insert(0, str(MONTHLY/'wave10'))
import recovery
import scan_existing
import select_earliest

sys.path.insert(0, str(MONTHLY/'wave16'))
from prepare_month import controlled_readset as readset_from
import prepare_month
from resume_monthly import prepare, reconcile, save


def guard(event, args):
    if event != 'open' or isinstance(args[0], int):
        return
    name, _, flags = args
    p = Path(os.fsdecode(name)).resolve()
    recovery.need(p != recovery.LOCK, 'PRODUCTION_LOCK_OPEN_FORBIDDEN')
    if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
        recovery.need(p.is_relative_to(HERE) or p == Path('/dev/null'), 'WRITE_OUTSIDE_WAVE19 '+str(p))
    if p.suffix.lower() in {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz'}:
        eligibility = recovery.ROOT/('因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/'
                                    'A_正式月度61网格与列式原型_v66/eligibility_axes.npz')
        recovery.need(p == eligibility, 'BODY_READ_OUTSIDE_FROZEN_ELIGIBILITY '+str(p))


def current_scan():
    scan_existing.THIS = SCOPE
    found = scan_existing.scan()
    recovery.need(not found['read_only_adoption_candidates'], 'RETAINED_COMPLETE_CANDIDATE_MUST_TAKE_PRIORITY')
    return found


def priority(rows, accepted, scan):
    need, doc, pin, checked = recovery.need, recovery.doc, recovery.pin, recovery.checked
    audit = doc(select_earliest.AUDIT)
    released = set(audit['resource_bucket_deferred_unattempted'])
    nodes = {r['scope']:r for r in doc(select_earliest.NODES)['jobs']}
    lane_files = sorted((recovery.LANE/'lane_results').glob('lane*.json'))
    lanes = {r['bucket']:(p, r) for p in lane_files for r in doc(p)}
    partial = {r['scope'] for r in scan['other_retained_partial_controls']}
    results = []
    for row in sorted(rows, key=lambda r:(r['year'], r['bucket'])):
        y, b = row['year'], row['bucket']
        scope = f'month61.{b:02d}.{y}'
        if scope in accepted or y > YEAR:
            continue
        old = [str(p) for p in recovery.historical_paths(scope) if p.exists()]
        status = 'NO_OLD_QUEUE_RELEASE'
        evidence = {}
        if scope in partial or old:
            status = 'OLD_OUTPUT_OR_ATTEMPT'
        elif scope in released:
            expected = recovery.HIST/'month61_remaining_preparation'/f'bucket_{b:02d}'/'EXPECTED_READY.json'
            f, lane = lanes[b]
            stop = doc(checked(lane['receipt']))
            one = doc(expected)['years'].get(str(y), {})
            need(scope in nodes and row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and not row['overlay_keys']
                 and (one.get('full_keys'),one.get('full_key_sha256'),one.get('sample_keys'),one.get('sample_keys_sha256'))
                 == (row['keys'],row['full_key_sha256'],row['source_expectation_keys'],row['source_expectation_keys_sha256'])
                 and lane['status']=='BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT'
                 and stop['status']=='PARTIAL_STOPPED_FOR_REVIEW'
                 and scope not in stop['completed']+stop['failed'], 'DEFERRED_SCOPE_BINDING_CHANGED '+scope)
            node_ref = nodes[scope]['node']
            checked(node_ref)
            evidence = {'frozen_B_expectation':pin(expected),'old_lane_terminal':lane['receipt'],
                        'lane_result':pin(f),'native_registry_node':node_ref}
            status = 'FROZEN_RELEASED_UNOWNED'
        results.append({'scope':scope,'status':status,'keys':row['keys'],'old_paths':old,**evidence})
    return results


def main():
    sys.addaudithook(guard)
    need, doc, pin, checked = recovery.need, recovery.doc, recovery.pin, recovery.checked
    target = HERE/SCOPE
    need(not target.exists(), 'USE_EXISTING_WAVE19_PLAN')
    inventory = scan_existing.INVENTORY
    inv = doc(inventory)
    _, live = reconcile(SCOPE, inv)
    scan = current_scan()
    need(scan['formal_baseline']['formal_event_file']==live['events'], 'FORMAL_CHANGED_DURING_PRODUCT_SCAN')
    ranked = priority(inv['rows'], set(live['accepted_scopes']), scan)
    eligible = [r for r in ranked if r['status']=='FROZEN_RELEASED_UNOWNED']
    need([r['scope'] for r in eligible]==[SCOPE,'month61.43.2014'], 'EARLIEST_ORDER_CHANGED')
    active = []
    for line in subprocess.check_output(['ps','-ww','-axo','pid,ppid,stat,command'],text=True).splitlines()[1:]:
        pid, ppid, state, command = line.split(maxsplit=3)
        if command.startswith('/Library/Frameworks/Python.framework/'):
            need(SCOPE not in command, 'TARGET_APPEARS_IN_LIVE_PROCESS')
            if str(recovery.HIST) in command and 'month61' in command:
                need(state.startswith(('T','Z')), 'OLD_MONTH61_PROCESS_ACTIVE')
                active.append({'pid':int(pid),'ppid':int(ppid),'state':state,'command':command})
    owner = {**eligible[0], 'legacy_bucket_lease':str(recovery.LANE/'bucket_leases/bucket_33.lock'),
             'unoccupied_historical_paths':[str(p) for p in recovery.historical_paths(SCOPE)],
             'old_stopped_processes':active}
    runner = checked(doc(MONTHLY/'wave7/RESULT.json')['runner'])
    entry = checked(doc(MONTHLY/'wave10/RESULT.json')['isolated_entry'])
    sys.path.insert(0,str(MONTHLY/'wave7'))
    import entry as isolated
    trial, row, _ = prepare(target, SCOPE, owner, persist=False)
    prepare_month.SCOPE, prepare_month.BUCKET, prepare_month.YEAR = SCOPE, BUCKET, YEAR
    readset = readset_from(runner, trial, row, target, isolated)
    readset['native_date_caps'] = {str(k):v for k,v in readset['native_date_caps'].items()}
    total = readset['frozen_B_states']
    need(sum(x['keys'] for x in readset['expected_parts'].values())==row['keys']==31720
         and total['sample_keys']==row['source_expectation_keys']==1464, 'FROZEN_STRUCTURE_OR_B_COUNT_CHANGED')
    _, after = reconcile(SCOPE, inv)
    need((after['events'],after['progress'])==(live['events'],live['progress']), 'FORMAL_CHANGED_DURING_EXACT_PLAN')
    target.mkdir()
    bound = HERE/'next_entry.py'
    with bound.open('xb') as out:
        out.write(entry.read_bytes())
    need(pin(bound)['sha256']==pin(entry)['sha256'], 'ISOLATED_ADAPTER_BYTES_DRIFT')
    year_file = target/'YEAR_READSET.json'
    save(year_file, readset)
    task = trial['task'] | {field:trial['task'][field][:3]+[str(bound),str(target),phase,SCOPE]
                           for field,phase in (('command','compute'),('check_command','check'))}
    binding = trial['isolated_binding'] | {'task':task,'adapter':pin(bound),'year_readset':pin(year_file)}
    from contracts import digest
    identity = digest(binding)
    node = target/f'{SCOPE}.native_plan.json'
    save(node,trial | {'task':task,'isolated_binding':binding,'identity':identity})
    save(HERE/'EXISTING_PRODUCTION_AUDIT.json',scan)
    observed = recovery.observe_shared_lock()
    report = {'status':'EXACT_YEAR_CONTROL_PREPARED_NO_PRODUCTION','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
              'scope':SCOPE,'owner':str(target),'native_task_identity':identity,'node':pin(node),'year_readset':pin(year_file),
              'structure_keys':row['keys'],'full_key_sha256':row['full_key_sha256'],'sample_key_sha256':row['source_expectation_keys_sha256'],
              'frozen_B':total,'expected_parts':len(readset['expected_parts']),'prepared_frames':len(readset['prepared_frames']),
              'prepared_files':len(readset['prepared_payloads']),'B_files':len(readset['B_payloads']),
              'encoded_plus_decoded_cap':readset['exact_annual_row']['base_encoded_plus_decoded_upper_bytes'],
              'resources':{key:trial[key] for key in ('work_resource','check_resource')},
              'formal':live['axis'],'formal_snapshot':{'ledger':live['events'],'status':live['progress']},
              'sources':{'inventory':pin(inventory),'released_queue':pin(select_earliest.AUDIT),
                         'runtime_registry':pin(select_earliest.NODES),'original_readback':pin(runner),
                         'retained_scan':pin(HERE/'EXISTING_PRODUCTION_AUDIT.json'),'entry':pin(bound)},
              'next_eligible_in_year':eligible,'chosen_ownership':owner,'unposted_early_scopes':ranked,
              'early_reason_counts':dict(Counter(r['status'] for r in ranked)),'lock_metadata_observation':observed,
              'cache_and_B_scope_check':'Exact manifest hashes, row-group/date range and referenced file sizes. Payload bodies unread.',
              'formal_write':False,'shared_lock_opened':False,'production_started':False}
    save(HERE/'NEXT_SCOPE.json',report)
    print(json.dumps({'report':pin(HERE/'NEXT_SCOPE.json'),'node':pin(node),'scope':SCOPE},ensure_ascii=False))


if __name__=='__main__':
    main()
