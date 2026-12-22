"""Check that the newly available exact Daily55 launcher can bind to the staged month."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK,checked,load,need,pin,read,seal


def main():
    handoff = read(HERE/'PAIR_HANDOFF.json')
    monthly = handoff['monthly']
    month_control = read(checked(handoff['month_control']))
    before = handoff['daily']['exact_launcher_binding']
    binding = Path(before['path'])
    need(binding==MONTHLY.parent/'daily6/wave13/PAIR_DAILY_BINDING.json','UNEXPECTED_DAILY55_BINDING_PATH')
    current = pin(binding)
    declared = read(checked(current))
    daily = declared['daily']
    canonical = read(checked(daily['staging']))
    entry = checked(daily['launcher'])
    # The daily author's actual plan and launch-readiness receipts are already sealed.
    # Read those controls instead of running any preparation or rehashing the day's data bodies here.
    own = read(checked(daily['native_control']))
    sys.path.insert(0,str(entry.parent))
    try:
        peer = load('_exact_next_daily_launcher',entry)
    finally:
        sys.path.remove(str(entry.parent))
    prior = peer.predecessor_facts()
    monthly_closed = read(checked(monthly['source']))['closed_43_2014']
    joint = read(checked(monthly_closed['actual_native_pair']))
    canonical_shared = declared['lock']
    left,right = [Path(x['owner']) for x in (monthly,daily)]
    lm,ld,shared = (Path(x) for x in (monthly['private_lock'],daily['private_lock'],canonical_shared))
    need(left.resolve()==left and right.resolve()==right and not left.is_relative_to(right) and not right.is_relative_to(left)
         and lm.resolve()==lm and ld.resolve()==ld and len({lm,ld,shared})==3 and shared==REAL_LOCK
         and not right.exists() and not Path(monthly['state']).exists() and not Path(monthly['output']).exists(),
         'PAIR_EXACT_ISOLATED_OWNERS_AND_LEASES')
    need(canonical['scope']==daily['scope']==handoff['daily']['scope'] and canonical['board']==daily['owner']
         and canonical['native_state']==daily['state'] and canonical['output']==daily['output']
         and canonical['private_scheduler_lock']==daily['private_lock'] and (daily['keys'],daily['samples'])==(71436,72)
         and canonical['installed']==declared['installed']==month_control['installed']
         and canonical['shared_lock_path']==str(REAL_LOCK) and own['native_exit']==0,
         'DAY55_RUNTIME_BOARD_OR_NATIVE_PLAN_BINDING')
    need(prior['completion_evidence']==monthly_closed['actual_native_pair'] and joint['status']=='PASS_PAIR'
         and joint['shared_fd_closed'] and joint['drain']['all_other_openers_gone']
         and all(joint['waits'][r]['native_exit']==0 and joint['waits'][r]['source']=='OWN_SUBPROCESS_WAIT' for r in ('month','daily')),
         'EXACT_DAY54_AND_MONTH43_ORIGINAL_RELEASE')
    need(len(declared['preparation_phases'])==6 and declared['candidate_precheck_passed'] and not declared['controller_slot_supplied'],
         'DAILY55_ALREADY_ISSUED_OR_PREPARATION_PROTOCOL_CHANGED')
    proof = {'status':'READY_TO_BIND_IN_NEW_SIGNED_JOINT_CONTROLLER','pair':[daily['scope'],monthly['scope']],
             'daily_binding_from_previous_inventory':before,'daily_binding_at_prepublication':current,
             'monthly':monthly,'daily':daily,'shared_lock':canonical_shared,'installed':declared['installed'],
             'day55_preparation_phases':declared['preparation_phases'],'day55_original_launcher':pin(entry),
             'day55_prestage':pin(entry.with_name('PREFLIGHT.json')),'day55_native_control':daily['native_control'],
             'day55_command_contract':{'python_prefix':[str(peer.R.PYTHON),'-B','-u',str(entry)],'action':'run-inherited',
               'required_arguments':['--slot','--slot-sha256','--production-lease-fd'],'production_slot_present':False},
             'day54_original_pair_schedule_predecessor':prior,'month43_formal_predecessor':monthly_closed,
             'combined_declared_caps':handoff['combined_declared_caps'],'approved_scope_requires_current_slot':True,
             'resources_can_change_recheck_before_dispatch':True,'production_started':False,'formal_write':False}
    print(seal(HERE/'PAIR_START_MATERIAL_LIVE_VERSION.json',proof)['path'])


if __name__=='__main__':
    main()
