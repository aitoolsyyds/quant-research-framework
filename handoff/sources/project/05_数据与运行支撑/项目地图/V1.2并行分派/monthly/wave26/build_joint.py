"""Prepare or freeze the versioned parent after the peer publishes exact binding."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import CONTRACT, CROSS, FISCAL, FISCAL_SCOPE, HERE, LANES, MONTH, REAL_LOCK, RELEASE, SCHEMA, checked, need, pin, read, seal
from pair_candidate import paired_contract
from prepare import guard

CODE = ('build_joint.py','coordinator.py','controller_hooks.py','month_worker.py','pair_binding.py','pair_candidate.py',
        'queue_next.py','test_joint_next.py')


def seal_once(path, value):
    if path.exists():
        need(read(path)==value,'EXISTING_RELEASE_OR_CONTRACT_DIFFERS '+path.name)
        return pin(path)
    return seal(path,value)


def witnesses():
    stage = pin(FISCAL/'STAGING.json')
    unit = pin(HERE/'FISCAL_LIVE_IDENTITY.json')
    source = read(checked(stage))
    live = read(checked(unit))
    launch = read(checked(live['launch']))
    cross = pin(CROSS/'wave9/PREFLIGHT_064_072.json')
    data = read(checked(cross))
    need(source['scope']==live['scope']==launch['scope']==FISCAL_SCOPE and
         source['shared_lock']['path']==str(REAL_LOCK) and launch['argv'][5]==stage['sha256']
         and data['status']=='READ_ONLY_064_072_ORIGINAL_CONTINUATION_PRECHECK_PASSED'
         and not data['first']['production_launched'] and not data['first']['shared_lock_opened'],
         'PREDECESSOR_LIVE_OR_READONLY_ANCHOR_DRIFT')
    return {'fiscal_root':str(FISCAL),'fiscal_stage':stage,'fiscal_live_identity':unit,
            'cross_preflight':cross,'cross_root':str(CROSS),'lock':source['shared_lock']}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    modes = p.add_subparsers(dest='mode',required=True)
    modes.add_parser('draft')
    bound = modes.add_parser('bind')
    bound.add_argument('--daily-binding',required=True,type=Path)
    bound.add_argument('--daily-verification',required=True,type=Path)
    args = p.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    sys.addaudithook(guard({},[]))
    lane = pin(HERE/'PAIR_INTERFACE.json')
    interface = read(checked(lane))
    w = witnesses()
    files = {name:pin(HERE/name) for name in CODE}
    files |= {'month_interface':lane,'month_control':interface['month_control'],'month_audit':interface['monthly_admission'],
              'monthly_node':interface['monthly']['node'],'monthly_readset':interface['monthly']['year_readset'],
              'proven_parent':interface['original_parent_source'],'prior_joint_release':interface['prior_production_version'],
              'fiscal_stage':w['fiscal_stage'],'fiscal_live_identity':w['fiscal_live_identity'],'cross_preflight':w['cross_preflight']}
    if args.mode=='draft':
        report = seal_once(HERE/'JOINT_DRAFT_V2.json',{'schema':SCHEMA,'files':files,'witnesses':w,'owner':str(HERE),
                          'pair_preflight':pin(HERE/'PEER_PREFLIGHT_LINK.json'),'real_release':False})
    else:
        binding,review = (x.resolve() for x in (args.daily_binding,args.daily_verification))
        need(binding.parent==review.parent and binding.parent.parent==LANES/'daily6'
             and binding.name=='PAIR_DAILY_BINDING.json' and review.name=='INTERFACE_VERIFICATION.json',
             'EXACT_PUBLISHED_DAILY_BINDINGS')
        peer_ref,review_ref = pin(binding),pin(review)
        c = paired_contract(lane,peer_ref,review_ref)
        c['queue'] = w|{'previous_daily':c['daily_predecessor']}
        c['decision'] = 'RUN_MONTH43_2015_AND_DAILY_AFTER_VERIFIED_RELEASE'
        contract = seal_once(CONTRACT,c)
        files |= {'contract':contract,'daily_binding':peer_ref,'daily_review':review_ref,
                  'daily_launcher':c['daily']['launcher'],'daily_staging':c['daily']['staging'],
                  'previous_daily':c['daily_predecessor'],'daily_native_control':c['daily']['native_control']}
        report = seal_once(RELEASE,{'schema':SCHEMA,'files':files,'owner':str(HERE),
                                    'production_order_issued':False,'formal_write':False})
    print(json.dumps(report,ensure_ascii=False))


if __name__=='__main__':
    main()
