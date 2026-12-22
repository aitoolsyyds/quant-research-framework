"""Check only retained outputs, historical ownership and exact-year control metadata."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
SCOPE = 'month61.43.2014'
BUCKET,YEAR = 43,2014
sys.path.insert(0,str(MONTHLY/'wave19'))
import next_scope
from next_scope import guard, priority
sys.path.insert(0,str(MONTHLY/'wave10'))
import recovery
import scan_existing
import select_earliest
sys.path.insert(0,str(MONTHLY/'wave16'))
import prepare_month
from resume_monthly import prepare, reconcile


def main():
    next_scope.HERE = HERE
    sys.addaudithook(guard)
    doc,need,pin,checked = recovery.doc,recovery.need,recovery.pin,recovery.checked
    inv_path = scan_existing.INVENTORY
    inventory = doc(inv_path)
    axis_row,live = reconcile(SCOPE,inventory)
    scan_existing.THIS = SCOPE
    scan = scan_existing.scan()
    need(scan['formal_baseline']['formal_event_file']==live['events'],'LEDGER_CHANGED_DURING_ARCHIVE_SCAN')
    full_candidates = scan['read_only_adoption_candidates']
    full = [x for x in full_candidates if x['scope']==SCOPE]
    partial = [x for x in scan['other_retained_partial_controls'] if x['scope']==SCOPE]
    historical = [str(p) for p in recovery.historical_paths(SCOPE) if p.exists()]
    ranked = priority(inventory['rows'],set(live['accepted_scopes']),scan)
    one, = [r for r in ranked if r['scope']==SCOPE]
    need(not (full or partial or historical) and one['status']=='FROZEN_RELEASED_UNOWNED',
         'EXISTING_43_PRODUCT_OR_QUEUE_OWNER')
    p = subprocess.check_output(['ps','-ww','-axo','pid,ppid,stat,command'],text=True)
    processes = [s for s in p.splitlines()[1:] if '/Python' in s and SCOPE in s and 'ps -ww' not in s]
    need(not processes,'43_NATIVE_PROCESS_PRESENT')
    if 'month61.33.2014' not in set(live['accepted_scopes']):
        prior = MONTHLY/'wave20/controller_runs/controller_20261208_1356/RESULT.json'
        settled = doc(prior)
        need(settled['status']=='PASS_PAIR' and settled['waits']['month']['native_exit']==0 and
             settled['drain']['all_other_openers_gone'] and set(x['scope'] for x in full_candidates)=={'month61.33.2014'},
             'EARLIER_RETAINED_ANNUAL_DISPOSITION_UNKNOWN')
        predecessor = {'status':'MONTH33_2014_COMPLETE_PENDING_ORIGINAL_FORMAL_ACCEPTANCE','joint':pin(prior)}
    else:
        need(not full_candidates,'OTHER_RETAINED_COMPLETE_BEFORE_43')
        predecessor = {'status':'MONTH33_2014_ALREADY_FORMAL'}
    pending = HERE/'read_only_preview_43_2014'
    need(not pending.exists(),'PREVIEW_PATH_ALREADY_OWNED')
    private = recovery.LANE/'bucket_leases/bucket_43.lock'
    need(private.is_file() and private.resolve()==private,'LEGACY_BUCKET43_LOCK_PATH')
    chosen = {**one,'legacy_bucket_lease':str(private),'unoccupied_historical_paths':[str(x) for x in recovery.historical_paths(SCOPE)]}
    runner = checked(doc(MONTHLY/'wave7/RESULT.json')['runner'])
    sys.path.insert(0,str(MONTHLY/'wave7'))
    import entry as isolated
    node,row,_ = prepare(pending,SCOPE,chosen,persist=False)
    need(row==axis_row,'INVENTORY_CHANGED_AFTER_PRECHECK')
    prepare_month.SCOPE,prepare_month.BUCKET,prepare_month.YEAR = SCOPE,BUCKET,YEAR
    readset = prepare_month.controlled_readset(runner,node,row,pending,isolated)
    frozen = readset['frozen_B_states']
    need(sum(x['keys'] for x in readset['expected_parts'].values())==row['keys']==23851
         and frozen['sample_keys']==row['source_expectation_keys']==1464 and not pending.exists(),'ANNUAL_SCOPE_OR_OWNER_CHANGED')
    report = {'status':'PASS_NO_OLD_43_OUTPUT_AND_EXACT_YEAR_CONTROLS_AVAILABLE','scope':SCOPE,
              'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'observed_formal':live['axis'],
              'ledger':live['events'],'original_inventory':pin(inv_path),'old_release_audit':pin(select_earliest.AUDIT),
              'predecessor':predecessor,'formal_by_archive_scan':scan['formal_baseline'],
              'archive_roots':scan['roots_scanned'],'archive_control_counts':scan['control_file_counts'],
              'already_produced_complete_for_43':full,'retained_partial_for_43':partial,'active_43_processes':processes,
              'historical_ownership':chosen,'native_original_plan':node['isolated_binding']['frozen_original_node'],
              'exact_readset_metadata':readset,'resource_schedule':{k:node[k] for k in ('work_resource','check_resource')},
              'native_time_seconds_per_phase':node['task']['timeout_seconds'],
              'native_state_or_candidate_owner_created':False,'formal_write':False,'production_lock_opened':False,
              'market_or_B_payload_bodies_opened':False,'payload_check':'approved references, row groups, dates and existing lengths',
              'needed_for_launch':'After 33/2014 disposition and current queue approval, commit a new isolated owner and use an authorized exact-year payload hash preflight before native launch.'}
    out = HERE/'PREFLIGHT_43_2014.json'
    with out.open('x') as stream:
        json.dump(report,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print(json.dumps({'audit':pin(out),'keys':row['keys'],'samples':frozen['sample_keys'],
                      'parts':len(readset['expected_parts']),'frames':len(readset['prepared_frames'])},ensure_ascii=False))


if __name__=='__main__':
    main()
