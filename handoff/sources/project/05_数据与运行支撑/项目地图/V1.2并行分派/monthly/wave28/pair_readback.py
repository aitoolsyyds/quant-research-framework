"""Verify the exact published daily binding and unchanged original pair boundaries."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, LANES, MONTH, REAL_LOCK, checked, guard, need, pin, read, seal


def main():
    sys.addaudithook(guard({},[]))
    interface_ref = pin(HERE/'PAIR_INTERFACE.json')
    month = read(checked(interface_ref))
    pair = read(HERE/'PEER_PREFLIGHT_LINK.json')
    peer_ref = pin(LANES/'daily6/wave17/PAIR_DAILY_BINDING.json')
    peer = read(checked(peer_ref))
    d,m = peer['daily'],month['monthly']
    exact = read(checked(d['staging']))
    need(int((HERE/'daily-original-predecessor.exit').read_text())==0,'DAY_PREDECESSOR_DID_NOT_RUN')
    native = read(checked(d['installed_native_plan']))
    daily_preflight = read(checked(pair['read_only_daily_preflight']))
    direct = pin(HERE/'daily-original-predecessor.json')
    previous = read(checked(direct))
    need(pair['pair']==[d['scope'],MONTH] and m['scope']==MONTH and exact['board']==d['owner']
         and exact['launcher']==d['launcher'] and exact['installed']==peer['installed']==month['installed']
         and month['shared_lock']==peer['lock']==str(REAL_LOCK) and peer['candidate_precheck_passed']
         and not peer['controller_slot_supplied'] and native['exit']==0 and native['argv'][-1]=='plan',
         'DAILY59_INSTALLED_OWNER_PHASE_CHANGED')
    need(d['owner']==daily_preflight['pair_interface']['daily']['owner'] and
         d['native_control']==daily_preflight['pair_interface']['shared_control']['daily_exact_native_plan']
         and previous['completion_evidence']==month['prior_closed_pair']['pair']
         and previous['pair_parent_wait']==month['prior_closed_pair']['parent_wait']
         and previous['same_inode_release']==month['prior_closed_pair']['same_inode_release']
         and peer['prior_formal_receipt']==previous['formal_receipt'],'EXACT_DAILY59_PRIOR_REAL_CLOSURE')
    for f in ('owner','output','state','private_lock'):
        a,b = Path(m[f]),Path(d[f])
        need(a.resolve()==a and b.resolve()==b and a!=b and
             not a.is_relative_to(b) and not b.is_relative_to(a),'PAIR_HAS_SHARED_PRIVATE_PATH '+f)
    need(not Path(d['owner']).exists() and not Path(m['state']).exists() and not Path(m['output']).exists(),
         'PAIR_ALREADY_OWNED_OR_WRITTEN')
    y = read(checked(m['year_readset']))
    m_cache = {r['path'] for r in y['prepared_payloads']}
    d_cache = {r['path'] for r in exact['cache']}
    need(not m_cache.intersection(d_cache),'PREPARED_INPUT_PATH_OVERLAP')
    ro = {r['path']:r for r in y['prepared_payloads']+y['B_payloads']+y['public_references']}
    shared = [r for r in exact['input_refs'] if r['path'] in ro]
    need(all(ro[r['path']]==r for r in shared),'SHARED_READONLY_REFERENCE_DIFFERS')
    caps = daily_preflight['live_capacity']['combined_declared_and_observed']
    monthly,day = month['resource']['work_resource'],exact['caps']
    need((caps['rss_bytes'],caps['threads'],caps['output_bytes'],caps['reserve_bytes'])==
         (monthly['rss_bytes']+day['rss_bytes'],monthly['threads']+day['threads'],
          monthly['output_bytes']+day['output_bytes'],day['min_free_disk_bytes'])
         and caps['fits'] and set(peer['preparation_phases'])==set(month['callbacks']['daily_prepare_before_month']),
         'PAIR_RESOURCE_OR_NATIVE_PHASES_DRIFT')
    native_help = (HERE/'daily-launcher-help.stdout').read_text()
    need(int((HERE/'daily-launcher-help.exit').read_text())==0 and all(a in native_help for a in
         ('--slot','--slot-sha256','--production-lease-fd')),'DAILY_INHERITED_ARGV_NOT_READ_BACK')
    report = seal(HERE/'PAIR_BOUND_READ_ONLY.json',{
        'status':'EXACT_PUBLISHED_DAILY_AND_MONTHLY_BINDINGS_READ_ONLY','pair':pair['pair'],'month_interface':interface_ref,
        'monthly':m,'daily':d,'daily_peer_binding':peer_ref,'daily_parent_predecessor_stdout':direct,
        'daily_inherited_help':pin(HERE/'daily-launcher-help.stdout'),'shared_input_hash_pins':shared,
        'disjoint_prepared_cache':True,'resource_budget':caps,'prior_queue':month['predecessor_readback'],
        'required_steps':['Original fiscal terminal and verified same-inode release',
                          'Main controller binds current Cross/Fiscal order and issues a fresh joint slot'],
        'actual_launch_authorized_here':False,'formal_write':False,'production_lock_opened':False})
    print(json.dumps(report,ensure_ascii=False))


if __name__=='__main__':
    main()
