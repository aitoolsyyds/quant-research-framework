"""Prepare the established monthly branch interface for a future signed pair."""
from datetime import datetime
from difflib import unified_diff
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
sys.path.insert(0,str(HERE))
from prepare import BUCKET, FILES, LANES, MONTH, OWNER, PY, REAL_LOCK, W24, YEAR, checked, guard, need, pin, read, seal

TECH = 'price265_std5_v3_2010_03_192707'
FISCAL = 'fiscal162.201806.201807'


def month_worker(source_ref, *, verify_only):
    source = checked(source_ref)
    original = source.read_text()
    fields = [("released 33/2015 pair branch",f"released {BUCKET:02}/{YEAR} pair branch"),
              ("'SCOPE':MONTH,'YEAR':2015,'BUCKET':33",f"'SCOPE':MONTH,'YEAR':{YEAR},'BUCKET':{BUCKET}")]
    changed = original
    for old, new in fields:
        need(changed.count(old)==1,'ORIGINAL_MONTH_BRANCH_SOURCE_DRIFT')
        changed = changed.replace(old,new,1)
    target = HERE/'month_worker.py'
    compile(changed,str(target),'exec')
    delta = ''.join(unified_diff(original.splitlines(keepends=True),changed.splitlines(keepends=True),
                                 fromfile=str(source),tofile=str(target)))
    patch = HERE/'MONTH_WORKER.diff'
    if verify_only:
        need(target.read_text()==changed and patch.read_text()==delta,'MONTH_BRANCH_BYTES_DRIFT')
    else:
        for path,text in ((target,changed),(patch,delta)):
            with path.open('x') as f:
                f.write(text)
    return pin(target)


def predecessor_readback(queue, technical_pin):
    fiscal = LANES/'fiscal/wave14'
    staging_pin = pin(fiscal/'STAGING.json')
    candidate_pin = pin(fiscal/'START_CANDIDATE.json')
    staged, candidate = read(checked(staging_pin)), read(checked(candidate_pin))
    active_pin = staged['technical_active_binding']
    active = read(checked(active_pin))
    lock = active['lock']
    prior = queue['previous_33_2015']
    technical = read(checked(technical_pin))
    bridge = read(checked(active['acquisition']))
    parent_request = read(checked(bridge['previous_request']))
    lease = read(checked(prior['pair_acquisition']))
    need(technical['technical_scope']==active['scope']==candidate['technical_scope']==TECH
         and candidate['scope']==staged['scope']==FISCAL
         and candidate['staging']==staging_pin and not candidate['production_started'] and not candidate['slots_signed']
         and bridge['previous_pair']==prior['pair'] and bridge['previous_waits']==prior['waits']
         and parent_request['pid']==lease['pid'] and bridge['pair_parent_exit']==0
         and bridge['acquired_by']==active['controller_pid'] and str(REAL_LOCK)==lease['lock']==lock['path']
         and lock==bridge['lock']==staged['shared_lock']==technical['resources']['shared_lock']
         and all(lock[k]==lease[k] for k in ('device','inode'))
         and datetime.fromisoformat(prior['drain']['at'])<=datetime.fromisoformat(bridge['at'])
         and not technical['lock_attempted'] and not technical['production_started'],'PREDECESSOR_SCOPE_OR_SHARED_LOCK_DRIFT')
    for field in ('started','controller_launch','original_slot'):
        checked(active[field])
    observed_technical_exit = int((HERE/'technical-predecessor.exit').read_text())
    need(observed_technical_exit in (0,75),'ORIGINAL_TECH_READ_ONLY_GATE_FAILED')
    completion = technical['technical_completion']
    if observed_technical_exit==0:
        need(completion and completion['status']=='PASSED_NATIVE_COMPUTE_AND_CHECK_AND_OBSERVED_OLD_RELEASE',
             'ORIGINAL_TECH_RELEASE_NOT_READ_BACK')
        checked(completion['native_wait'])
        for phase in ('compute','check'):
            checked(completion['phases'][phase])
    verified = {k:pin(fiscal/k) for k in ('run-001/compute.exit.json','run-001/check.exit.json',
                                       'run-001/final_live_readback.json','MODERATOR_PARENT_WAIT.json',
                                       'MODERATOR_LOCK_RELEASE_PROBE.json') if (fiscal/k).is_file()}
    return {'same_original_lock':lock,'ordered_scopes':[TECH,FISCAL],
            'previous_pair_from_actual_next_acquisition':active['acquisition'],
            'previous_pair_parent_exit_recorded_by_moderator':bridge['pair_parent_exit'],
            'previous_pair_request':bridge['previous_request'],
            'technical':{'launch_binding':active_pin,'slot':active['original_slot'],
                         'native_launch':active['started'],'actual_read_only_predecessor':technical_pin,
                         'actual_read_only_predecessor_exit':observed_technical_exit,'observed_completion':completion,
                         'closing_controller_evidence_still_required':'Own parent wait and positive same inode release before fiscal dispatch'},
            'fiscal':{'exact_candidate':candidate_pin,'staging':staging_pin,
                      'observed_files_without_claim_of_release':verified,
                      'closing_controller_evidence_still_required':'Actual compute and B waits, parent wait and same inode release; preserve official predecessor disposition'}}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'USE_EXACT_PYTHON_I_B')
    sys.addaudithook(guard({},[]))
    verify_only = sys.argv[1:]==['--verify']
    control_ref, admission_ref = [pin(HERE/n) for n in ('MONTH_CONTROL.json','INPUT_AND_NATIVE_ADMISSION.json')]
    control, admission = read(checked(control_ref)),read(checked(admission_ref))
    month = control['month']
    queue = read(checked(month['source']))
    native = read(checked(control['native_empty_plan']))
    need(admission['bound_control']==control_ref and admission['scope']==month['scope']==MONTH
         and native['native_exit']==0 and native['inert_child_exit']==78
         and not any((OWNER/n).exists() for n in FILES),'BOUND_MONTH_ADMISSION_NOT_READY')
    previous = pin(W24/'RELEASE.json')
    release = read(checked(previous))
    old = {k:release['files'][k] for k in ('coordinator','month_worker','binder','queue_gate','contract')}
    for ref in (*old.values(),*control['receipt_code'].values()):
        checked(ref)
    proof = predecessor_readback(queue,pin(HERE/'technical-predecessor.stdout'))
    worker = month_worker(old['month_worker'],verify_only=verify_only)
    view = {'status':'EXACT_MONTH_READY_FOR_FUTURE_PAIR_BINDING','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
            'scope':MONTH,'month':month|{'native_plan':control['native_empty_plan']},'month_control':control_ref,
            'read_only_input_admission':admission_ref,'installed':control['installed'],'receipt_code':control['receipt_code'],
            'prior_verified_pair_release':previous,'prior_verified_interface':old,'month_worker_candidate':worker,
            'month_worker_diff':pin(HERE/'MONTH_WORKER.diff'),'predecessors':proof,
            'shared_descriptor_contract':{
                'parent_join':'joined(job, lock, identity, stop, start_day, day_probe, start_month, collect, deadline, synthetic=False)',
                'daily':'Use the peer launcher and its exact Board for run-inherited; rebind the audited daily final plan check.',
                'launch_order':'Parent acquires original lock once, passes same descriptor to daily, verifies daily final Board, then launches month.',
                'monthly_argv':[str(PY),'-B','-u',worker['path'],'<controller_runs absolute job directory>','<MONTH_DISPATCH sha256>'],
                'monthly_dispatch_file':'MONTH_DISPATCH.json',
                'monthly_private_lock':month['private_lock'],
                'monthly_verification':'Keep both native attempts and exit receipts, verify retained artifacts, then join both children and drain before close.',
                'controller_must_bind':{'pair_binding.py':['HERE','MONTH','DAY','CONTRACT','FISCAL'],
                     'coordinator.py':['load_release','runtime','final_daily_plan','month_preflight','SIGNALS'],
                     'queue_gate':'Replace Wave24 four-day gate with the actual 2010 full-year technical then 201806/07 fiscal evidence and current controller order.'}},
            'daily_binding_pending_from_peer':True,'controller_slot_issued':False,'lock_opened':False,
            'production_started':False,'formal_write':False}
    destination = HERE/'PAIR_INTERFACE.json'
    if verify_only:
        existing = read(destination)
        for k in ('scope','month','month_control','read_only_input_admission','installed','receipt_code',
                  'month_worker_candidate','month_worker_diff','shared_descriptor_contract'):
            need(existing[k]==view[k],'PAIR_INTERFACE_CHANGED '+k)
        print(json.dumps({'verified':pin(destination),'worker':worker,'production_started':False},ensure_ascii=False))
    else:
        print(json.dumps(seal(destination,view),ensure_ascii=False))


if __name__=='__main__':
    if sys.argv[1:] not in ([],['--verify']):
        raise SystemExit('PAIR_MATERIAL_HAS_NO_REAL_MODE')
    main()
