"""Seal the exact read-only inputs and this wave's coordinator once."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import CONTRACT, CROSS, CROSS_SCOPE, DAY, FISCAL, FISCAL_SCOPE, HERE, LANES, MONTH, REAL_LOCK, RELEASE, SCHEMA, checked, need, pin, read, seal

CODE = ('build_joint.py','coordinator.py','controller_hooks.py','month_worker.py',
        'pair_binding.py','queue_next.py','prepare_predecessors.py')


def seal_once(path, value):
    if path.exists():
        need(read(path)==value,'EXISTING_RELEASE_OR_CONTRACT_DIFFERS '+path.name)
        return pin(path)
    return seal(path,value)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    bound_ref = pin(HERE/'BOUND_PAIR_HANDOFF.json')
    b = read(checked(bound_ref))
    i = read(checked(b['monthly_interface']))
    d = read(checked(b['daily_binding']))
    read(checked(b['daily_published_review']))
    live_ref = pin(HERE/'FISCAL_LIVE_IDENTITY.json')
    live = read(checked(live_ref))
    launch = read(checked(live['launch']))
    stage = read(checked(b['fiscal_staging']))
    cross_ref = pin(FISCAL/'CROSS26_TERMINAL.json')
    c = read(checked(cross_ref))
    order = read(checked(launch['order']))
    lock = b['same_shared_original_inode']
    m, day = b['month'],b['daily']
    need(b['pair']==[DAY,MONTH] and day['scope']==DAY and m['scope']==MONTH
         and d['daily']==day and i['monthly']==m and i['installed']==d['installed']
         and Path(b['daily_binding']['path']).parent==LANES/'daily6/wave16'
         and all(m[k]!=day[k] for k in ('owner','state','output','private_lock'))
         and b['resource_budget']['live_host_budget_pass']
         and str(REAL_LOCK)==lock['path']==i['shared_lock']==d['lock']
         and not b['production_started'] and not b['production_lock_opened']
         and launch['scope']==live['scope']==order['scope']==stage['scope']==FISCAL_SCOPE
         and live['lock']==stage['shared_lock']==c['lock']==lock
         and order['cross26_terminal']==cross_ref and c['scope']==CROSS_SCOPE
         and Path(c['original_result']['path'])==CROSS/'wave9/NATIVE_RESULT.json','PAIR_OR_PREDECESSOR_BINDING')
    ctl = Path(order['formal_index']['path']).parent
    context = {'fiscal_root':str(FISCAL),'fiscal_stage':b['fiscal_staging'],'fiscal_live_identity':live_ref,
               'cross_terminal':cross_ref,'cross_parent_wait':c['original_parent_wait'],'lock':lock,
               'previous_daily':b['daily_previous_terminal_evidence'],
               'fiscal_formal_index':order['formal_index']['path'],'fiscal_events':str(ctl/'验收记录.jsonl')}
    budget = b['resource_budget']
    caps = {left:budget[right] for left,right in (
        ('rss','rss_bytes'),('threads','threads'),('output_bytes','output_bytes'),('disk_reserve','reserve_bytes'))}
    files = {name:pin(HERE/name) for name in CODE}
    files |= {'pair_handoff':bound_ref,'month_interface':b['monthly_interface'],'month_control':i['month_control'],
              'month_audit':i['monthly_admission'],'monthly_node':m['node'],'monthly_readset':m['year_readset'],
              'proven_parent':i['original_parent_source'],'prior_joint_release':i['prior_production_version'],
              'fiscal_stage':context['fiscal_stage'],'fiscal_live_identity':live_ref,
              'cross_terminal':cross_ref,'cross_parent_wait':context['cross_parent_wait'],
              'daily_binding':b['daily_binding'],'daily_review':b['daily_published_review'],
              'daily_launcher':day['launcher'],'daily_staging':day['staging'],'daily_native_control':day['native_control'],
              'previous_daily':context['previous_daily']}
    for ref in files.values():
        checked(ref)
    contract = {'pair':[DAY,MONTH],'month':m,'daily':day,'installed':i['installed'],'receipt_code':i['receipt_code'],
                'resource_group':caps,'real_shared_lock_path':str(REAL_LOCK),'monthly_interface':files['month_interface'],
                'original_parent_source':files['proven_parent'],'queue':context,
                'decision':'RUN_MONTH33_2016_AND_DAILY58_AFTER_VERIFIED_RELEASE'}
    files['contract'] = seal_once(CONTRACT,contract)
    print(json.dumps(seal_once(RELEASE,{'schema':SCHEMA,'owner':str(HERE),'files':files,
                                      'production_order_issued':False,'formal_write':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
