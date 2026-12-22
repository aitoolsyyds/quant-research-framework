"""Seal the Wave28 production interface using published read-only inputs."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from production_binding import (CONTRACT, CROSS, CROSS_NEXT, CROSS_SCOPE, DAY, FISCAL, FISCAL_KEYS,
    FISCAL_SCOPE, HERE, LANES, MONTH, REAL_LOCK, RELEASE, SCHEMA, checked, need, pin, read, seal)

CODE = ('build_joint.py','coordinator.py','controller_hooks.py','month_worker.py','pair_binding.py',
        'production_binding.py','queue_next.py','prepare_predecessors.py','launch_prepared.py')


def seal_once(path,value):
    if path.exists():
        need(read(path)==value,'EXISTING_SEALED_FILE_DIFFERS '+path.name)
        return pin(path)
    return seal(path,value)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    bound_ref = pin(HERE/'PAIR_BOUND_READ_ONLY.json')
    b = read(checked(bound_ref))
    i = read(checked(b['month_interface']))
    d = read(checked(b['daily_peer_binding']))
    observations = read(checked(b['prior_queue']))
    observed = observations['fiscal']
    who = seal_once(HERE/'FISCAL_LIVE_IDENTITY.json',dict(observed,status='OBSERVED_ORIGINAL_FISCAL_PARENT_ON_SHARED_INODE'))
    launch = read(checked(observed['launch']))
    stage = read(checked(observed['stage']))
    order = read(checked(observed['order']))
    lock = observed['lock']
    cross_terminal = pin(FISCAL/'CROSS26_TERMINAL_READBACK.json')
    cross = read(checked(cross_terminal))['cross_and_joint']
    later = CROSS/'wave11'
    later_ref = pin(later/'CONTINUATION_096_104_V2.json')
    next_board = read(checked(later_ref))
    day_home = LANES/'daily6/wave17'
    day_review = pin(day_home/'INTERFACE_VERIFICATION.json')
    daily_facts = pin(day_home/'PREDECESSOR_EVIDENCE.json')
    need(read(checked(daily_facts))==read(checked(b['daily_parent_predecessor_stdout'])),'NATIVE_DAILY_PREDECESSOR_DRIFT')
    m,day = b['monthly'],b['daily']
    need(b['pair']==[DAY,MONTH] and d['daily']==day and i['monthly']==m and i['installed']==d['installed']
         and Path(b['daily_peer_binding']['path']).parent==day_home
         and all(m[k]!=day[k] for k in ('owner','output','state','private_lock'))
         and b['disjoint_prepared_cache'] and b['resource_budget']['fits']
         and str(REAL_LOCK)==lock['path']==i['shared_lock']==d['lock']
         and observed['observed_holding_exact_inode'] and observed['pid'] in observed['observed_openers']
         and stage['scope']==launch['scope']==FISCAL_SCOPE and stage['expected_keys']==FISCAL_KEYS
         and stage['expected_samples']==5832 and stage['periods']==['201812','201901']
         and launch['stage']==observed['stage'] and stage['shared_lock']==cross['physical_inode']==lock
         and cross['cross_scope']==CROSS_SCOPE and cross['cross_result']==order['cross_result']
         and cross['cross_parent_wait']==order['cross_parent_wait']
         and next_board['task']==CROSS_NEXT and next_board['pair_registrations']==[bound_ref,b['prior_queue']]
         and next_board['fiscal_entry']=={k:observed[k] for k in ('scope','pid','identity')}
         and next_board['observed_fiscal_launch']==observed['launch']
         and next_board['actual_slot_orders']==[[FISCAL_SCOPE],[FISCAL_SCOPE,[DAY,MONTH]]]
         and next_board['status']=='ONE_FROZEN_SEGMENT_STAGED_UNISSUED','EXACT_DEPLOYMENT_OR_QUEUE_BINDING')
    formal_index = stage['baseline']['fiscal_index']['path']
    events = str(Path(formal_index).parent/'验收记录.jsonl')
    q = {'fiscal_root':str(FISCAL),'fiscal_stage':observed['stage'],'fiscal_live_identity':who,
         'fiscal_order':observed['order'],'cross_terminal':cross_terminal,'cross_parent_wait':cross['cross_parent_wait'],
         'previous_daily':daily_facts,'lock':lock,'fiscal_formal_index':formal_index,'fiscal_events':events,
         'successor_native_markers':[str(later/'NATIVE_RESULT.json'),
                                    str(later/'native'/CROSS_NEXT/'compute.launch.json')]}
    caps = b['resource_budget']
    limits = {plain:caps[original] for plain,original in (
        ('rss','rss_bytes'),('threads','threads'),('output_bytes','output_bytes'),('disk_reserve','reserve_bytes'))}
    files = {name:pin(HERE/name) for name in CODE}
    files |= {'read_only_pair':bound_ref,'month_interface':b['month_interface'],'month_control':i['month_control'],
              'month_admission':i['monthly_admission'],'monthly_node':m['node'],'monthly_readset':m['year_readset'],
              'original_pair_engine':i['original_parent_source'],'prior_joint_release':i['prior_production_version'],
              'fiscal_stage':observed['stage'],'fiscal_live_identity':who,'fiscal_prior_order':observed['order'],
              'cross_terminal':cross_terminal,'cross_parent_wait':cross['cross_parent_wait'],
              'cross_successor_board':next_board['launcher'],'cross_successor_pair_gate':next_board['pair_gate'],
              'cross_successor_staged_contract':later_ref,'cross_successor_prepared_plan':next_board['prepared_plan'],
              'daily_binding':b['daily_peer_binding'],'daily_review':day_review,'daily_launcher':day['launcher'],
              'daily_staging':day['staging'],'daily_native_control':day['native_control'],'previous_daily':daily_facts}
    for ref in files.values():
        checked(ref)
    contract = {'pair':[DAY,MONTH],'month':m,'daily':day,'monthly_interface':b['month_interface'],
                'original_parent_source':i['original_parent_source'],'installed':i['installed'],'receipt_code':i['receipt_code'],
                'resource_group':limits,'real_shared_lock_path':str(REAL_LOCK),'queue':q,
                'decision':'RUN_MONTH36_2016_AND_DAILY59_AFTER_VERIFIED_RELEASE',
                'following_cross':{'scope':CROSS_NEXT,'contract':later_ref,'planned_disposition':'PAIR_RELEASED_BEFORE_CURRENT_SEGMENT'}}
    files['contract'] = seal_once(CONTRACT,contract)
    result = {'schema':SCHEMA,'owner':str(HERE),'files':files,
              'production_order_issued':False,'formal_write':False}
    print(json.dumps(seal_once(RELEASE,result),ensure_ascii=False))


if __name__=='__main__':
    main()
