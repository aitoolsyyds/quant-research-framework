"""Capture the next pair's exact predecessor and installed preview without launching."""
from datetime import datetime
from difflib import unified_diff
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, HIST, LANES, MONTH, REAL_LOCK, W26, checked, guard, need, pin, read, seal
from pair_parent import observed_openers


def optional(path):
    return pin(path) if path.is_file() else None


def predecessor_refs(prior):
    root = LANES/'cross26/wave9'
    outer = root/'moderator_064_072_launch'
    result,wait_pref,rev = [pin(p) for p in (root/'NATIVE_RESULT.json',outer/'WAIT.json',root/'MODERATOR_TERMINAL_REVIEW.stdout')]
    r,wait,review = [read(checked(ref)) for ref in (result,wait_pref,rev)]
    lease = read(checked(r['acquisition']))
    leaving = read(checked(r['leaving']))
    pair_close = read(checked(prior['same_inode_release']))
    launch = read(checked(wait['launch']))
    lock = {k:r['lock_after'][k] for k in ('path','device','inode')}
    need(lock['path']==str(REAL_LOCK) and all(lease[k]==leaving[k]==pair_close[k]==lock[k] for k in ('device','inode'))
         and wait['source']=='ACTUAL_PARENT_WAIT' and wait['native_exit']==0
         and lease['pid']==wait['pid']==launch['pid']==leaving['pid'] and wait['result']==result
         and leaving['acquisition']==r['acquisition'] and launch['task']==r['task']==lease['task']
         and review['original_result']==result and review['current_lock']['observed_open_pids']==[]
         and not r['formal_writes'] and r['formal_credit']==0 and not r['whole_year_complete'],
         'CROSS_EXACT_TERMINAL_OR_LOCK_CHAIN')
    need(datetime.fromisoformat(pair_close['closed_at'])<=datetime.fromisoformat(lease['at'])
         <=datetime.fromisoformat(leaving['at'])<=datetime.fromisoformat(wait['at']),'CROSS_AFTER_PREVIOUS_PAIR_ONLY')
    for phase,refs in r['native_terminals'].items():
        ref, = refs
        a = read(checked(ref))
        need(a['source']=='OWN_SUBPROCESS_WAIT' and a['native_exit']==0 and a['reason'] is None,
             'CROSS_ACTUAL_NATIVE_CHILD_EXIT '+phase)
    openers = observed_openers(REAL_LOCK)
    need(wait['pid'] not in openers and not r['lock_after']['observed_open_pids'],'CROSS_PARENT_STILL_HOLDS_DESCRIPTOR')
    f16 = LANES/'fiscal/wave16'
    successor_ref = pin(f16/'CROSS26_ATTEMPT.json')
    successor = read(checked(successor_ref))
    need(successor['scope']==r['task'] and successor['parent_pid']==lease['pid'] and successor['lock']==lock
         and successor['lossless_receipts']['lock_acquired']==r['acquisition'],'FISCAL_NEXT_ATTEMPT_CHAIN')
    scope = successor['target_fiscal_scope']
    pre = pin(HIST/'fiscal_queue_v2'/f'{scope}.preflight.log')
    prep = read(checked(pre))
    need(prep['scope']==scope and prep['numeric_body_opens']==0 and not prep['effects'],
         'FISCAL_SUCCESSOR_EXACT_ORIGINAL_PLAN')
    receipt = pin(LANES/'fiscal/wave15/formal_post_candidate/FORMAL_ACCEPTANCE.json')
    need(read(checked(receipt))['official_months']==106,'FISCAL_PREVIOUS_OFFICIAL_POSITION')
    return {'original_shared_inode':lock,'observed_openers_metadata_only':openers,
       'current_order':[r['task'],scope,'future_joint_daily_monthly'],
       'cross':{'scope':r['task'],'actual_parent_wait':wait_pref,'result':result,'acquisition':r['acquisition'],
                'actual_leaving_receipt':r['leaving'],'monitor_review':rev,'native_terminals':r['native_terminals'],
                'native_exits':[0,0,0],'segment_keys':r['keys'],'fixed_state_samples':r['fixed_state_samples'],
                'numerical_samples':r['finite_numeric_samples'],'formal_credit':r['formal_credit'],
                'same_inode_no_original_openers_observed':True},
       'fiscal':{'scope':scope,'above_cross_attempt':successor_ref,'original_frozen_preflight':pre,
                 'scheduled_keys':prep['keys'],'previous_official_106_months':receipt,
                 'next_staging_if_published':optional(f16/'STAGING.json'),
                 'next_native_compute_if_present':optional(f16/'run-001/compute.exit.json'),
                 'next_native_B_if_present':optional(f16/'run-001/check.exit.json'),
                 'next_original_verification_if_present':optional(f16/'VERIFICATION.json'),
                 'requires_parent_wait_and_same_inode_close_before_real_pair':True}}


def worker(previous):
    old = checked(previous)
    text = old.read_text()
    new = text
    for before,after in [('released 43/2015 pair branch','released 33/2016 pair branch'),
                         ("'SCOPE':MONTH,'YEAR':2015,'BUCKET':43","'SCOPE':MONTH,'YEAR':2016,'BUCKET':33")]:
        need(new.count(before)==1,'ORIGINAL_ANNUAL_WORKER_CHANGED')
        new = new.replace(before,after)
    target = HERE/'month_worker.py'
    compile(new,str(target),'exec')
    diff = ''.join(unified_diff(text.splitlines(keepends=True),new.splitlines(keepends=True),str(old),str(target)))
    for p,v in ((target,new),(HERE/'MONTH_WORKER.diff',diff)):
        with p.open('x') as output:
            output.write(v)
    return pin(target)


def main():
    sys.addaudithook(guard({},[]))
    month_ref = pin(HERE/'MONTH_CONTROL.json')
    input_ref = pin(HERE/'INPUT_AND_NATIVE_ADMISSION.json')
    month,inputs = [read(checked(ref)) for ref in (month_ref,input_ref)]
    need(inputs['bound_control']==month_ref and month['month']['scope']==inputs['scope']==MONTH,'MONTH_CONTROL_NOT_ADMITTED')
    original_ref = pin(W26/'RELEASE_V2.json')
    original = read(checked(original_ref))
    source = original['files']['proven_parent']
    checked(source)
    prior = read(checked(month['month']['source']))['previous_43_2015']
    queue = seal(HERE/'CURRENT_PREDECESSOR_READBACK.json',predecessor_refs(prior))
    m = month['month']
    report = {'status':'MONTH_READY_FOR_EXACT_PUBLISHED_DAILY_BINDING','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
       'scope':MONTH,'monthly':m,'month_control':month_ref,'monthly_admission':input_ref,'installed':month['installed'],
       'receipt_code':month['receipt_code'],'resource':month['resource'],'shared_lock':str(REAL_LOCK),
       'prior_closed_pair':prior,'prior_production_version':original_ref,'original_parent_source':source,
       'month_worker':worker(original['files']['month_worker.py']),'month_worker_diff':pin(HERE/'MONTH_WORKER.diff'),
       'predecessor_readback':queue,'callbacks':{'parent_module':'controller_hooks.py','daily_prepare_before_month':[
          'control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan'],
          'daily_native_action':'run-inherited','monthly_dispatch_file':'MONTH_DISPATCH.json'},
       'unbound_peer':True,'controller_slot_issued':False,'production_started':False,'shared_lock_opened':False,'formal_write':False}
    print(json.dumps(seal(HERE/'PAIR_INTERFACE.json',report),ensure_ascii=False))


if __name__=='__main__':
    main()
