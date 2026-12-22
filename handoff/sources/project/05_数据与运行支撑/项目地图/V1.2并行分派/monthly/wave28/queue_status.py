"""Recheck the original Cross26 handoff and report only observed fiscal receipts."""
from datetime import datetime
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, LANES, checked, guard, need, pin, read
from pair_parent import now, observed_openers


def at(text):
    return datetime.fromisoformat(text)


def main():
    sys.addaudithook(guard({},[]))
    pair = read(HERE/'PAIR_BOUND_READ_ONLY.json')
    before = read(checked(pair['prior_queue']))
    prior = before['prior_closed_pair']
    f = LANES/'fiscal/wave17'
    stage = read(checked(before['fiscal']['stage']))
    order = read(checked(before['fiscal']['order']))
    fiscal_entry_ref = pin(f/'run-001/admission.json')
    fiscal_entry = read(checked(fiscal_entry_ref))
    cross_ref = pin(f/'CROSS26_TERMINAL_READBACK.json')
    cross = read(checked(cross_ref))['cross_and_joint']
    cross_id = 'cross26.00.2016.segment.080_088'
    lock = before['fiscal']['lock']
    need(cross['cross_scope']==cross_id
         and cross['pair']['refs']['pair_result']==prior['pair']
         and cross['pair']['refs']['pair_parent_wait']==prior['parent_wait']
         and cross['pair']['refs']['pair_same_lock_release']==prior['same_inode_release']
         and fiscal_entry['predecessors']['queue_predecessors']==cross
         and fiscal_entry['predecessors']['controller_order_receipt']==before['fiscal']['order']
         and fiscal_entry['staged']==before['fiscal']['stage']
         and fiscal_entry['lock_device']==lock['device'] and fiscal_entry['lock_inode']==lock['inode']
         and cross['physical_inode']==order['shared_lock']==lock,'EXACT_ACTUAL_QUEUE_HANDOFF')
    for key,name in (('cross_slot','cross_slot'),('cross_result','cross_result'),
                     ('cross_parent_wait','cross_parent_wait'),('cross_same_inode_leaving','cross_leaving')):
        need(cross[key]==order[name],'CROSS_ORIGINAL_ORDER_PIN_DRIFT')
        checked(cross[key])
    result = read(checked(cross['cross_result']))
    acquisition = read(checked(result['acquisition']))
    release = read(checked(result['leaving']))
    wait = read(checked(cross['cross_parent_wait']))
    launch = read(checked(cross['cross_parent_launch']))
    need(cross['cross_same_inode_leaving']==result['leaving']
         and release['acquisition']==result['acquisition']
         and all(acquisition[k]==release[k]==result['lock_after'][k]==lock[k] for k in ('device','inode'))
         and result['lock_after']['path']==lock['path'] and not result['lock_after']['observed_open_pids']
         and wait['result']==cross['cross_result'] and wait['launch']==cross['cross_parent_launch']
         and wait['pid']==launch['pid']==release['pid']==acquisition['pid']
         and wait['source']=='ACTUAL_PARENT_WAIT' and wait['native_exit']==0
         and result['status']=='NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED' and result['task']==cross_id
         and result['formal_writes']==result['formal_credit']==0 and not result['whole_year_complete']
         and at(cross['pair']['released_at'])<=at(acquisition['at'])<=at(release['at'])
         <=at(wait['at'])<=at(fiscal_entry['at']),'CROSS_ACTUAL_NATIVE_CLOSURE_OR_TIME_ORDER')
    for role, ref in cross['cross_native_exits'].items():
        exit_value = read(checked(ref))
        need(result['native_terminals'][role]==[ref] and exit_value['source']=='OWN_SUBPROCESS_WAIT'
             and exit_value['native_exit']==0 and exit_value['reason'] is None,'ORIGINAL_CROSS_EXIT '+role)
    paths = {'native_compute':f/'run-001/compute.exit.json','native_B':f/'run-001/check.exit.json',
             'original_compare_report':f/'VERIFICATION.json',
             'actual_parent_WAIT':f/'moderator_native_launch/WAIT.json',
             'observed_formal_receipt':f/'formal_post_candidate/FORMAL_ACCEPTANCE.json'}
    found = {k:pin(v) if v.is_file() else None for k,v in paths.items()}
    report = {'status':'NO_PRODUCTION_AUTHORITY_ISSUED','at':now(),'pair':pair['pair'],
        'prior_closed_formal_monthly':prior['formal'],'prior_closed_pair':prior['pair'],
        'cross':{'scope':cross_id,'terminal':cross['cross_result'],'original_wait':cross['cross_parent_wait'],
                 'original_exit':0,'verified_native_phases':cross['cross_native_exits'],
                 'actual_fiscal_admission_on_same_inode':fiscal_entry_ref,'release_departure':result['leaving'],
                 'bounded_keys':result['keys'],'fixed_state_samples':result['fixed_state_samples'],'formal_credit':0},
        'fiscal':{'scope':stage['scope'],'planned_keys':stage['expected_keys'],'planned_B_samples':stage['expected_samples'],
                  'original_start':before['fiscal']['launch'],'original_parent_pid':before['fiscal']['pid'],
                  'same_inode_openers_metadata':observed_openers(Path(lock['path'])),'observed_only':found,
                  'same_inode_release_and_formal_readback_required':True},
        'same_inode':lock,'production_lock_opened':False,'production_started':False,'formal_write':False}
    print(json.dumps(report,ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
