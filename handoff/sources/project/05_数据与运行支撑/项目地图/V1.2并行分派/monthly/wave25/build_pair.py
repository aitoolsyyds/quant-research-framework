"""Bind the two rechecked owner contracts and exact preceding production attempts."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import (CONTRACT, DAY, FISCAL, HERE, LANES, MONTH, MONTHLY, REAL_LOCK,
                          RELEASE, SCHEMA, TECH, checked, need, pin, read, seal)
from fiscal_recovery import bound_sources

DAY56 = LANES/'daily6/wave14'
W24 = MONTHLY/'wave24'
PINNED = {
    'PAIR_DAILY_BINDING.json':'fc906e54c68606f25a6dbf03ba05ec6984c578b8406fbb7f90a82d25a9752d3b',
    'START_CANDIDATE.json':'568dec106e386af94a8ccdd7f15dc2b8d19bc730c2217c9eca8752ac5dcab5cc',
    'launch56.py':'eb478147d53f607ad17f5b2e8d3f24f1a1e1df4742f12d2dec0d2eb913e636f4',
}


def save(path, document):
    if path.exists():
        need(read(path)==document,'EXISTING_VERSIONED_RELEASE_DRIFT '+path.name)
        return pin(path)
    return seal(path,document)


def main():
    for name, digest in PINNED.items():
        need(pin(DAY56/name)['sha256']==digest,'EXPECTED_DAY56_SOURCE_HASH '+name)
    peer_ref, peer_verified = (pin(DAY56/name) for name in ('PAIR_DAILY_BINDING.json','INTERFACE_VERIFICATION.json'))
    peer, peer_proof = read(checked(peer_ref)),read(checked(peer_verified))
    interface_ref = pin(HERE/'PAIR_INTERFACE.json')
    month = read(checked(interface_ref))
    day = peer['daily']
    staging = read(checked(day['staging']))
    compat = peer_proof['monthly_compatibility']
    need(peer_proof['pair_daily_binding']==peer_ref and compat['monthly_interface']==interface_ref
         and peer_proof['status']=='PASS_DAY56_NATIVE_ADMISSION_AND_ISOLATED_REFUSALS'
         and not peer_proof['production_started'] and not peer['controller_slot_supplied']
         and month['month']['scope']==MONTH and day['scope']==staging['scope']==DAY
         and (day['keys'],day['samples'])==(66036,72)
         and (month['month']['keys'],month['month']['samples'])==(23180,1464)
         and peer['installed']==month['installed'] and peer['lock']==str(REAL_LOCK),'PAIR_OWNER_AND_VERSION_BINDING')
    for field in ('owner','private_lock'):
        left,right = (Path(record[field]).resolve() for record in (month['month'],day))
        need(left!=right and not left.is_relative_to(right) and not right.is_relative_to(left),'PAIR_DISTINCT_OWNERS_AND_LOCKS')
    need(not Path(day['owner']).exists() and compat['prepared_market_paths_overlap']==0
         and len(compat['shared_readonly_refs'])==1,'FRESH_DAILY_OR_DATA_SEPARATION_DRIFT')
    stage = read(checked(month['month_control']))
    day_plan = pin(DAY56/'installed_plan.exit.json')
    n = read(checked(day_plan))
    plan = read(checked(n['stdout']))
    need(n['exit']==0 and n['argv'][-1]=='plan' and plan['dry_run'] and
         [x['id'] for x in plan['tasks']]==[DAY],'EXACT_DAY56_NATIVE_INERT_PLAN')
    m,d = stage['resource']['work_resource'],staging['caps']
    group = {'rss':m['rss_bytes']+d['rss_bytes'],'threads':m['threads']+d['threads'],
             'output_bytes':m['output_bytes']+d['output_bytes'],'disk_reserve':d['min_free_disk_bytes']}
    need(list(group.values())==[compat[key] for key in ('paired_rss_bytes','paired_threads','paired_output_bytes',
                                                       'reserve_before_outputs')],'PAIRED_RESOURCE_CAP_DISAGREEMENT')
    queue = month['predecessors']
    active = queue['technical']['launch_binding']
    native = read(checked(active))
    tech_home = Path(native['started']['path']).parents[2]
    tech_runtime_active = pin(tech_home/'ACTIVE_SLOT.json')
    tech_runtime = read(checked(tech_runtime_active))
    fiscal_recovery = bound_sources(FISCAL)
    need(native['scope']==TECH and native['lock']==queue['same_original_lock'],'TECH_EXACT_ACTIVE_SLOT')
    need(tech_runtime['sha256']==native['original_slot']['sha256'] and
         tech_runtime['launcher_pid']==native['launcher_pid'],'TECH_ORIGINAL_RUNTIME_SLOT_ACTIVE')
    contract = {'pair':[DAY,MONTH],'real_shared_lock_path':str(REAL_LOCK),'month':month['month'],'daily':day|{
        'installed_native_plan':day_plan},'installed':month['installed'],'resource_group':group,'receipt_code':month['receipt_code'],
        'queue':{'lock':queue['same_original_lock'],'daily55_predecessor':peer_proof['predecessor'],
                 'technical_active':active,'technical_attempts':str(tech_home/'state/attempts'/TECH),
                 'technical_runtime_active_slot':tech_runtime_active,
                 'technical_job':str(Path(native['controller_launch']['path']).parent),
                 'fiscal_home':str(FISCAL),'fiscal_staging':queue['fiscal']['staging'],
                 'fiscal_recovery':fiscal_recovery},
        'read_only_input_admission':month['read_only_input_admission'],'no_production_order_issued_here':True}
    ref = save(CONTRACT,contract)
    old_ref = pin(W24/'RELEASE.json')
    old = read(checked(old_ref))
    files = {'contract':ref,'wave24_release':old_ref,'wave24_controller':old['files']['coordinator'],
             'wave24_queue_loader':old['files']['queue_gate'],'daily_binding':peer_ref,'daily_interface_readback':peer_verified,
             'daily_launcher':day['launcher'],'daily_staging':day['staging'],'daily_empty_plan':day_plan,
             'daily_native_exact_control':day['native_control'],'daily55_predecessor':peer_proof['predecessor'],
             'monthly_interface':interface_ref,'monthly_admission':month['read_only_input_admission'],
             'monthly_node':month['month']['node'],'monthly_year':month['month']['year_readset'],
             'technical_active':active,'technical_runtime_active_slot':tech_runtime_active,
             'fiscal_stage':queue['fiscal']['staging']}
    for name,ref in fiscal_recovery['evidence'].items():
        files['fiscal_recovery_'+name] = ref
    files['fiscal_formal_acceptance'] = pin(Path(fiscal_recovery['formal_receipt']))
    need(files['fiscal_formal_acceptance']['sha256']=='93e37eec5556dfd90c0da851aa356c826c7b7c020bafa1cd1c4c3ddd58874a74',
         'FISCAL_EXACT_ORIGINAL_TRANSACTED_RECEIPT')
    for filename in ('build_pair.py','coordinator.py','pair_binding.py','joint_queue.py','month_worker.py',
                     'synthetic_worker.py','test_pair.py','test_queue.py','fiscal_recovery.py','test_fiscal_recovery.py'):
        files[filename] = pin(HERE/filename)
    for source in files.values():
        checked(source)
    print(json.dumps(save(RELEASE,{'schema':SCHEMA,'owner':str(HERE),'files':files,
                    'production_order_issued':False,'formal_write':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
