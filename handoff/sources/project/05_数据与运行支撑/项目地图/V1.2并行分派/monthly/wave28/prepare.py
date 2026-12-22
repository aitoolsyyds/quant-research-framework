"""Read-only admission and native preview for the next frozen MONTH61 year."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import FunctionType
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
W24 = MONTHLY/'wave24'
W27 = MONTHLY/'wave27'
MONTH = 'month61.36.2016'
BUCKET, YEAR = 36, 2016
OWNER = HERE/MONTH
FILES = ('runs','native_state','compute-001-control','check-001-control','VERIFIED.json')
BINARIES = {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz','.csv'}

sys.path.insert(0,str(W24))
import stage as prior
from stage import (PY, REAL_LOCK, EVENTS, PROGRESS, HIST, checked, historical_paths, load, need,
                   pin, prepare, prepare_month, priority, read, reconcile, recovery, scan_existing,
                   seal, select_earliest)
from pair_parent import observed_openers

ELIGIBILITY = recovery.ROOT/('因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/'
                           'A_正式月度61网格与列式原型_v66/eligibility_axes.npz')


def bind(function, **namespace):
    bound = FunctionType(function.__code__,function.__globals__|namespace,function.__name__,
                         function.__defaults__,function.__closure__)
    bound.__kwdefaults__ = function.__kwdefaults__
    return bound


def guard(permitted, opens):
    def audit(event, args):
        if event in ('os.rename','os.mkdir','os.remove','os.rmdir'):
            paths = args[:2] if event=='os.rename' else args[:1]
            need(all(Path(p).resolve().is_relative_to(HERE) for p in paths),'WRITE_OUTSIDE_WAVE28')
        if event!='open' or isinstance(args[0],int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        need(path!=REAL_LOCK and path.name!='export.lock','NO_SHARED_LOCK_OPEN')
        if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            need(path.is_relative_to(HERE) or path==Path('/dev/null'),'WRITE_OUTSIDE_WAVE28')
        if path.suffix.lower() in BINARIES and path!=ELIGIBILITY:
            need(str(path) in permitted,'PAYLOAD_NOT_IN_EXACT_ANNUAL_READSET '+str(path))
            opens.append(str(path))
    return audit


def prior_closure(live):
    official = pin(W27/'moderator_candidate/MODERATOR_FORMAL_ACCEPTANCE.json')
    official_doc = read(checked(official))
    need(official_doc['status']=='PASS_MONTH61_33_2016_FORMAL'
         and official_doc['first']['added']==['month61.33.2016']
         and not official_doc['repost']['added'] and not official_doc['repost']['recovered'],
         'ORIGINAL_MONTH33_ADOPTION_MARKER')
    previous = pin(W27/'moderator_candidate/CANDIDATE_B_RECORD.json')
    record = read(checked(previous))
    need(official_doc['first']['evidence']==official_doc['repost']['evidence']==[record]
         and record['formal_keys']==28365 and record['independent_samples']==1464,
         'ORIGINAL_MONTH33_ADOPTION_BINDING')
    posted, = [e for line in EVENTS.read_bytes().splitlines()
               if (e:=json.loads(line)).get('slots')==['month61.33.2016']]
    need(posted['evidence']==read(checked(previous)) and 'month61.33.2016' in live['accepted_scopes'],
         'PRIOR_MONTH_OFFICIAL_EVENT_DIFFERS')
    run = W27/'controller_runs/moderator_after_fiscal201810_11'
    result = pin(run/'RESULT.json')
    parent_wait = pin(run/'WAIT.json')
    released = pin(W27/'moderator_after_fiscal201810_11/JOINT_SAME_LOCK_RELEASE.json')
    probe = read(checked(released))
    parent = read(checked(parent_wait))
    need(parent['source']=='ACTUAL_PARENT_WAIT' and parent['native_exit']==0
         and parent['controller_result']==result,'PRIOR_PAIR_ACTUAL_PARENT_EXIT')
    pair = read(checked(result))
    need(pair['status']=='PASS_PAIR' and pair['production'] and pair['shared_fd_closed']
         and pair['drain']['all_other_openers_gone'] and not pair['drain']['other_openers']
         and all(pair['waits'][k]['native_exit']==0 and pair['waits'][k]['source']=='OWN_SUBPROCESS_WAIT'
                 for k in ('month','daily')),'PRIOR_MONTH_ORIGINAL_PAIR_NOT_CLOSED')
    waits = {}
    for role in ('month','daily'):
        wait_path = Path(result['path']).with_name(f'{role}.exit.json')
        wait = read(wait_path)
        need(wait==pair['waits'][role],'PRIOR_NATIVE_WAIT_DRIFT')
        checked(wait['launch'])
        waits[role] = pin(wait_path)
    lease = read(checked(pair['acquisition']))
    need(probe['native_parent_wait']==parent_wait and probe['path']==lease['lock']==str(REAL_LOCK)
         and all(probe[k]==lease[k] for k in ('device','inode')) and probe['acquired'] and probe['closed']
         and datetime.fromisoformat(parent['at'])<=datetime.fromisoformat(probe['acquired_at'])
         <=datetime.fromisoformat(probe['closed_at']),'PRIOR_JOINT_ACTUAL_SAME_INODE_RELEASE')
    return {'event':posted,'formal':official,'candidate':previous,'pair':result,'waits':waits,
            'pair_acquisition':pair['acquisition'],'drain':pair['drain'],'parent_wait':parent_wait,'same_inode_release':released}


def select(inventory_ref):
    inventory = read(checked(inventory_ref))
    _, live = reconcile(MONTH,inventory)
    scan_existing.THIS = MONTH
    scan = scan_existing.scan()
    need(scan['formal_baseline']['formal_event_file']==live['events']
         and not scan['read_only_adoption_candidates'],'PREFER_EXISTING_COMPLETE_PRODUCTION_OR_RECHECK_CHANGED_LEDGER')
    retained = seal(HERE/'WHOLE_HORIZON_RETAINED_SCAN.json',scan)
    ranked = bind(priority,YEAR=YEAR)(inventory['rows'],set(live['accepted_scopes']),scan)
    eligible = [row for row in ranked if row['status']=='FROZEN_RELEASED_UNOWNED']
    need(eligible and eligible[0]['scope']==MONTH,'NEXT_RELEASED_SCOPE_DIFFERS')
    selected = eligible[0]
    earlier = ranked[:ranked.index(selected)]
    old_paths = historical_paths(MONTH)
    legacy_lock = recovery.LANE/f'bucket_leases/bucket_{BUCKET:02}.lock'
    competing = [str(p) for p in MONTHLY.glob(f'wave*/{MONTH}') if p!=OWNER]
    need(not competing and not any(p.exists() for p in old_paths) and legacy_lock.is_file(),
         'DUPLICATE_TENTATIVE_OWNER_OR_OLD_OUTPUT')
    owner = selected|{'unoccupied_historical_paths':[str(p) for p in old_paths],
                      'legacy_bucket_lease':str(legacy_lock),
                      'old_stopped_processes':bind(prior.process_check,MONTH=MONTH,HIST=HIST)()}
    queue = seal(HERE/'QUEUE_AND_RETAINED_OUTPUTS.json',{
        'scope':MONTH,'formal':live['axis'],'formal_events':live['events'],'formal_progress':live['progress'],
        'previous_33_2016':prior_closure(live),'inventory':inventory_ref,'ranked_through_year':YEAR,
        'earlier_unposted':earlier,'earlier_reasons':dict(Counter(r['status'] for r in earlier)),
        'earlier_retained_partial_outputs':[r for r in scan['other_retained_partial_controls']
                                          if r['scope'] in {x['scope'] for x in earlier}],
        'completed_reuse_count':0,'whole_horizon_retained':retained,'retained_scan_control_counts':scan['control_file_counts'],
        'released_candidates':eligible,'ownership':owner,'prior_queue_audit':pin(select_earliest.AUDIT),
        'native_registry':pin(select_earliest.NODES),'competing_wave_owners':competing})
    return owner, live, queue


def admitted(control, year, permitted, opens):
    groups = {'prepared_cache':year['prepared_payloads'],'public_reference':year['public_references'],
              'B_frozen_packet':year['B_payloads']}
    refs = {r['path']:r for files in groups.values() for r in files}
    permitted.update(refs)
    need(len(refs)==sum(map(len,groups.values())) and not year['original_quote_ok'],'EXACT_DISTINCT_INPUT_FILES')
    src = read(W24/'RELEASE.json')['files']['coordinator']
    native = load('_current_native_monthly_admission',checked(src))
    checked_controls = {}
    def traced(ref):
        p = checked(ref)
        checked_controls[str(p)] = ref
        if str(p) in refs:
            need(refs[str(p)]==ref,'NATIVE_INPUT_PIN_DIFFERS_FROM_YEAR')
        return p
    begin = time.monotonic()
    gate = bind(native.month_preflight,HERE=HERE,CONTRACT=HERE/'MONTH_CONTROL.json',
                MONTH=MONTH,checked=traced)(control,body_hash=True)
    need(len(opens)==len(refs)==gate['exact_payload_hashes'] and set(opens)==set(refs)
         and set(refs)<=checked_controls.keys(),'YEAR_BODY_HASH_OPEN_COVERAGE')
    return {'checked_native_gate':src,'formal_snapshot':gate,'payloads_by_group':groups,
            'native_gate_reference_hashes':list(checked_controls.values()),'body_open_count':len(opens),
            'body_bytes':sum(r['bytes'] for r in refs.values()),'hash_seconds':time.monotonic()-begin}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'USE_EXACT_PYTHON_I_B')
    if sys.argv[1:]==['--audit']:
        audit_existing()
        return
    need(len(sys.argv)==1,'USE_STAGE_OR_AUDIT')
    permitted, opens = {}, []
    sys.addaudithook(guard(permitted,opens))
    need(not OWNER.exists(),'NEW_EXCLUSIVE_OWNER_REQUIRED')
    inventory = pin(scan_existing.INVENTORY)
    owner,live,queue = select(inventory)
    runner = checked(read(MONTHLY/'wave7/RESULT.json')['runner'])
    sys.path.insert(0,str(MONTHLY/'wave7'))
    import entry as native_entry
    node,row,_ = prepare(OWNER,MONTH,owner,persist=False)
    prepare_month.SCOPE,prepare_month.BUCKET,prepare_month.YEAR = MONTH,BUCKET,YEAR
    year = prepare_month.controlled_readset(runner,node,row,OWNER,native_entry)
    year['native_date_caps'] = {str(k):v for k,v in year['native_date_caps'].items()}
    frozen = year['frozen_B_states']
    need(sum(x['keys'] for x in year['expected_parts'].values())==row['keys']==frozen['full_keys']
         and frozen['sample_keys']==row['source_expectation_keys']==1464
         and not year['original_quote_ok'] and not year['effects'],'FROZEN_YEAR_STRUCTURE_AND_SAMPLE_DRIFT')
    OWNER.mkdir()
    source = checked(read(MONTHLY/'wave19/NEXT_SCOPE.json')['sources']['entry'])
    adapter = HERE/'next_entry.py'
    with adapter.open('xb') as out:
        out.write(source.read_bytes())
    need(pin(adapter)['sha256']==pin(source)['sha256'],'ISOLATED_ADAPTER_BYTES_DRIFT')
    yr = seal(OWNER/'YEAR_READSET.json',year)
    path = OWNER/'runs'/MONTH
    task = node['task']|{'cwd':str(OWNER),'outputs':[str(path)]}
    for label,phase in (('command','compute'),('check_command','check')):
        task[label] = task[label][:3]+[str(adapter),str(OWNER),phase,MONTH]
    from contracts import digest
    binding = node['isolated_binding']|{'task':task,'adapter':pin(adapter),'year_readset':yr}
    full = node|{'task':task,'isolated_binding':binding,'identity':digest(binding)}
    node_ref = seal(OWNER/f'{MONTH}.native_plan.json',full)
    old = read(checked(read(W27/'RELEASE.json')['files']['contract']))
    install = old['installed']
    for ref in (install['entry'],install['manifest'],install['scheduler']):
        checked(ref)
    empty = bind(prior.preview,HERE=HERE,OWNER=OWNER,MONTH=MONTH)(install,node_ref,yr,task)
    control = {'status':'EXACT_MONTHLY_NATIVE_PLAN_READ_ONLY','month':{
        'scope':MONTH,'owner':str(OWNER),'state':str(OWNER/'native_state'),'output':str(path),
        'private_lock':owner['legacy_bucket_lease'],'identity':full['identity'],'keys':row['keys'],
        'samples':row['source_expectation_keys'],'node':node_ref,'year_readset':yr,'inventory':inventory,'source':queue},
        'installed':install,'receipt_code':old['receipt_code'],'resource':{k:node[k] for k in ('work_resource','check_resource')},
        'native_empty_plan':empty,'timeout_seconds':task['timeout_seconds'],'shared_lock_path':str(REAL_LOCK),
        'full_key_sha256':row['full_key_sha256'],'sample_key_sha256':row['source_expectation_keys_sha256'],
        'year_counts':{'parts':len(year['expected_parts']),'frames':len(year['prepared_frames']),
                       'native_caps':len(year['native_date_caps'])}}
    seal(HERE/'MONTH_CONTROL.json',control)
    child = subprocess.run([str(PY),'-I','-B',__file__,'--audit'],timeout=90)
    raise SystemExit(child.returncode)


def audit_existing():
    permitted, opens = {}, []
    sys.addaudithook(guard(permitted,opens))
    control_ref = pin(HERE/'MONTH_CONTROL.json')
    control = read(checked(control_ref))
    m = control['month']
    year = read(checked(m['year_readset']))
    queue = read(checked(m['source']))
    runtime_source = """import json, sys
sys.path.insert(0, sys.argv[1])
from pair_parent import runtime
_, _, memory_available = runtime(json.loads(sys.argv[2]))
print(json.dumps({'memory_available_bytes':memory_available()}))
"""
    child = subprocess.run([str(PY),'-I','-B','-c',runtime_source,str(MONTHLY/'wave17'),
                            json.dumps(control['installed'])],capture_output=True,text=True,timeout=30)
    need(child.returncode==0,'ISOLATED_INSTALLED_RUNTIME_CHECK_FAILED '+child.stderr)
    memory = json.loads(child.stdout)['memory_available_bytes']
    proof = admitted(control,year,permitted,opens)
    disk = os.statvfs(HERE)
    holders = observed_openers(Path(m['private_lock']))
    need(not holders and not any((OWNER/name).exists() for name in FILES)
         and (pin(EVENTS),pin(PROGRESS))==(proof['formal_snapshot']['ledger'],proof['formal_snapshot']['progress']),
         'RANGE_CHANGED_DURING_ADMISSION')
    need(queue['scope']==m['scope']==year['scope']==MONTH,'ADMISSION_WRONG_SCOPE')
    report = {
        'status':'PASS_NATIVE_MONTHLY_READ_ONLY_ADMISSION_EXACT_HASHES','scope':MONTH,
        'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'bound_control':control_ref,
        'queue':m['source'],'native_empty_plan':control['native_empty_plan'],'eligibility_axis':pin(ELIGIBILITY),
        'frozen_b_summary':year['frozen_B_states'],
        'frozen_control_pins':[year[k] for k in ('A97_scope','prepared_input_manifest','frozen_B_expected')],
        'cache_rows_decoded':False,'raw_quote_archives_opened':False,'shared_lock_opened':False,
        'production_started':False,'formal_write':False,'memory_available_bytes':memory,
        'installed_runtime_probe_exit':child.returncode,
        'disk_free_bytes':disk.f_bavail*disk.f_frsize,'private_lock_openers_metadata_only':holders}|proof
    out = HERE/'INPUT_AND_NATIVE_ADMISSION.json'
    print(json.dumps(report if out.exists() else seal(out,report),ensure_ascii=False))


if __name__=='__main__':
    main()
