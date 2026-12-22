"""Validate exact predecessor terminal evidence before the paired writers can launch."""
from datetime import datetime
from pathlib import Path

from pair_binding import ISSUER, PRIOR, TECH, FISCAL_SCOPE, checked, need, pin, read
import fiscal_recovery


def time(value):
    moment = datetime.fromisoformat(value)
    need(moment.tzinfo is not None,'QUEUE_TIME_MUST_INCLUDE_ZONE')
    return moment


def live_phase(ref, root, phase, lock):
    path = checked(ref)
    value = read(path)
    need(path.parent.parent==root and path.name=='exit.json' and path.parent.name.startswith(phase+'-')
         and value['phase']==phase and value['native_exit']==value['supervisor_exit']==0
         and value['reason'] is None and not value['reconciled_orphan'],'TECH_ACTUAL_NATIVE_PHASE_'+phase)
    launch_ref = value['proofs']['worker_launched']
    launch = read(checked(launch_ref))
    need(Path(launch_ref['path'])==path.with_name('worker_launched.json') and launch['pid']==value['supervisor_pid']
         and all(launch['production_lease'][k]==lock[k] for k in ('device','inode')),'TECH_PHASE_INHERITED_INODE')
    return value


def completion(ref, expected_path, reason):
    need(Path(ref['path'])==expected_path and expected_path.is_file(),reason)
    return read(checked(ref))


def closed(release, entry, lock, identity, openers, root, trailing_wait, participant_pids):
    wait_ref = release.get('parent_wait')
    need(wait_ref and Path(wait_ref['path']).is_relative_to(root),'MISSING_ACTUAL_PARENT_WAIT '+entry['scope'])
    parent = read(checked(wait_ref))
    need(parent['source']=='OWN_SUBPROCESS_WAIT' and parent['exit_code']==0
         and (parent['pid'],parent['identity'])==(entry['pid'],entry['identity'])
         and time(parent['exited_at'])>=trailing_wait,'PARENT_WAIT_IDENTITY_OR_TIME '+entry['scope'])
    ref = release.get('lock_release')
    need(ref and Path(ref['path']).is_relative_to(root),'MISSING_SAME_INODE_RELEASE '+entry['scope'])
    proof = read(checked(ref))
    need(proof['native_parent_wait']==wait_ref and {k:proof[k] for k in lock}==lock
         and proof['method']=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE'
         and proof['acquired'] is True and proof['closed'] is True
         and time(parent['exited_at'])<=time(proof['acquired_at'])<=time(proof['closed_at']),
         'UNPROVEN_SAME_INODE_RELEASE '+entry['scope'])
    owners = set(openers)
    need(identity(entry['pid'])!=tuple(entry['identity'])
         and not ({parent['pid']}|participant_pids).intersection(owners),
         'PREDECESSOR_STILL_OWNS_DESCRIPTOR '+entry['scope'])
    return time(proof['closed_at']), {'parent_wait':wait_ref,'lock_release':ref}


def technical_closed(release, entry, contract, active, lock, identity, openers, trailing_wait, holders):
    root = Path(contract['technical_job'])
    wait_ref = release.get('parent_wait')
    need(wait_ref and Path(wait_ref['path']).is_relative_to(root),'MISSING_ACTUAL_PARENT_WAIT '+TECH)
    parent = read(checked(wait_ref))
    if parent['source']!='ACTUAL_PARENT_WAIT':
        return closed(release,entry,lock,identity,openers,root,trailing_wait,holders)

    need(Path(wait_ref['path'])==root/'WAIT.json','TECH_EXACT_MODERATOR_WAIT_PATH')
    control = completion(active['controller_launch'],root/'LAUNCH.json','TECH_EXACT_MODERATOR_LAUNCH')
    registered = read(checked(active['original_slot']))
    runtime = read(checked(contract['technical_runtime_active_slot']))
    launcher = active['launcher_pid']
    launcher_identity = active['lock_openers'][str(launcher)]['identity']
    argv = control['argv']
    need(control['pid']==launcher==runtime['launcher_pid']==parent['pid']
         and control['coordinator_pid']==entry['pid']==active['controller_pid']
         and runtime['launcher_start']==launcher_identity[1]
         and control['slot']==active['original_slot'] and runtime['sha256']==control['slot']['sha256']
         and registered['task']==TECH and registered['lock']==control['lock']==lock
         and argv[-3:]==['run-authorized',runtime['sha256'],'3']
         and Path(argv[3])==root.parent/'operate.py','TECH_ACTUAL_WAIT_LAUNCH_OR_ACTIVE_IDENTITY')
    need(type(parent['native_exit']) is int and parent['native_exit']==0
         and time(parent['at'])>=trailing_wait and checked(parent['log'])==root/'native.stdout',
         'TECH_ACTUAL_MODERATOR_WAIT_OR_LOG')
    proof_ref = release.get('lock_release')
    need(proof_ref,'MISSING_SAME_INODE_RELEASE '+TECH)
    proof = completion(proof_ref,root/'RELEASE.json','TECH_EXACT_MODERATOR_RELEASE_PATH')
    need(proof['native_wait']==wait_ref and proof['lock']==lock and proof['same_inode_reacquired_and_closed'] is True
         and time(proof['at'])>=time(parent['at']),'UNPROVEN_SAME_INODE_RELEASE '+TECH)
    need(identity(entry['pid'])!=tuple(entry['identity'])
         and not ({entry['pid'],launcher}|holders).intersection(openers),'PREDECESSOR_STILL_OWNS_DESCRIPTOR '+TECH)
    return time(proof['at']), {'parent_wait':wait_ref,'lock_release':proof_ref,'wait_source':'ACTUAL_PARENT_WAIT'}


def technical(entry, release, contract, lock, identity, openers):
    active = read(checked(contract['technical_active']))
    native = read(checked(active['started']))
    bridge = read(checked(active['acquisition']))
    known = active['lock_openers'][str(active['controller_pid'])]['identity']
    need(release['active_binding']==contract['technical_active'] and
         (entry['pid'],entry['identity'])==(active['controller_pid'],known) and
         active['scope']==TECH and active['lock']==native['lock']==bridge['lock']==lock,
         'TECH_EXACT_PARENT_RELEASE_BINDING')
    wait_path = Path(active['started']['path']).with_name('WAIT.json')
    wait = completion(release['completion_evidence'],wait_path,'TECH_ACTUAL_SCHEDULER_TERMINAL_MISSING')
    status = read(checked(wait['scheduler_state']))
    need(wait['pid']==native['scheduler']==active['scheduler_pid'] and wait['exit']==0
         and not wait['release_requested']
         and status['counts']['passed']==status['counts']['total']==1,'TECH_FULL_YEAR_SCHEDULER_TERMINAL')
    root = Path(contract['technical_attempts'])
    phases = {phase:live_phase(one(release,phase),root,phase,lock) for phase in ('compute','check')}
    # Native scheduler terminal attests a completed worker and independent checker, not the preflight or four-day fixture.
    receipt_path = Path(one(release,'check')['path']).with_name('receipt.json')
    receipt = completion(release['full_year_receipt'],receipt_path,'TECH_FULL_YEAR_B_REQUIRED')
    counts = receipt['observed']['counts']
    need(receipt['task_id']==TECH and receipt['status']=='passed' and receipt['complete']
         and counts['structure']['checked']==79632 and counts['numeric']['checked']==252
         and counts['structure']['differences']==counts['numeric']['differences']==0,'TECH_EXACT_FULL_YEAR_B')
    holders = {int(p) for p in active['lock_openers']} | {
        p[k] for p in phases.values() for k in ('pid','supervisor_pid')}
    acquired_at = time(bridge['at'])
    end, close = technical_closed(release,entry,contract,active,lock,identity,openers,time(wait['at']),holders)
    return acquired_at,end,close|{'scheduler_wait':release['completion_evidence'],'full_year_receipt':release['full_year_receipt']}


def one(release, phase):
    refs = release.get('native_terminals',{}).get(phase) or []
    need(len(refs)==1,'REQUIRE_ONE_NATIVE_TERMINAL '+phase)
    return refs[0]


def fiscal_phase(phase, release, root, verified, lock, stage, driver, parent_pid):
    ref = one(release,phase)
    wait = completion(ref,root/f'{phase}.exit.json','FISCAL_ACTUAL_NATIVE_PHASE_'+phase)
    ev = verified['native'][phase]
    launch = completion(ev['launch'],root/f'{phase}.launch.json','FISCAL_NATIVE_LAUNCH_MISSING')
    who = completion(ev['identity'],root/f'{phase}.identity.json','FISCAL_NATIVE_IDENTITY_MISSING')
    argv = launch['argv']
    need(ev['wait']==ref==pin(root/f'{phase}.exit.json') and wait['source']=='OWN_SUBPROCESS_WAIT'
         and wait['exit_code']==ev['exit_code']==0 and wait['launched']==ev['launch']
         and wait['pid']==who['pid']==launch['pid']==ev['pid'] and who['ppid']==ev['ppid']==parent_pid
         and who['staged_sha256']==stage['sha256']==argv[-1]
         and argv[3]==driver['path'] and argv[4:6]==['child',phase]
         and who['inherited_lock_inode']==lock['inode'] and who['inherited_lock_device']==lock['device'],
         'FISCAL_TERMINAL_LAUNCH_PARENT_OR_INODE '+phase)
    return wait,launch


def fiscal(entry, release, contract, lock, identity, openers):
    root = Path(contract['fiscal_home'])
    run = root/'run-001'
    stage = contract['fiscal_staging']
    staged = read(checked(stage))
    admission = completion(release['admission'],run/'admission.json','FISCAL_ACTUAL_ADMISSION_MISSING')
    recovered = 'recovery' in release
    if recovered:
        proof,child_deadline,close_at,refs,evidence = fiscal_recovery.verify_evidence(
            entry,release,contract,lock,identity,openers,admission)
    else:
        proof = completion(release['completion_evidence'],root/'VERIFICATION.json','FISCAL_ORIGINAL_VERIFICATION_MISSING')
        child_deadline = time(proof['at'])
    need(staged['scope']==proof['scope']==FISCAL_SCOPE and staged['shared_lock']==proof['shared_lock']==lock
         and proof['status']=='PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK'
         and proof['verification_published_under_shared_flock'] is (not recovered)
         and proof['staged']==admission['staged']==stage
         and admission['code']==staged['implementation'] and admission['lock_inode']==lock['inode']
         and admission['lock_device']==lock['device'] and admission['predecessors']==proof['predecessors']
         and (proof['keys'],proof['prespecified_samples'],proof['prespecified_differences'])==(765450,5832,0),
         'FISCAL_NATIVE_RESULT_OR_LOCK_SCOPE')
    phases = {phase:fiscal_phase(phase,release,run,proof,lock,stage,staged['implementation'],entry['pid'])
              for phase in ('compute','check')}
    started = time(admission['at'])
    need(started<=time(phases['compute'][1]['at'])<=time(phases['compute'][0]['at'])
         <=time(phases['check'][1]['at'])<=time(phases['check'][0]['at'])<=child_deadline,'FISCAL_REAL_PHASE_ORDER')
    if recovered:
        formal,formal_at = fiscal_recovery.official_acceptance(contract['fiscal_recovery'],release,refs,evidence)
        return started,max(close_at,formal_at),{
            'verification':release['completion_evidence'],'admission':release['admission'],
            'recovered_parent_exit':1,'parent_wait':refs['parent_wait'],'lock_release':refs['lock_release'],
            'recovery_final':refs['final'],'publication_failure':refs['failure'],'formal_receipt':formal,
            'closure_at':close_at.isoformat(),'transaction_at':formal_at.isoformat()}
    end, close = closed(release,entry,lock,identity,openers,root,time(proof['at']),
                        {wait['pid'] for wait,_ in phases.values()})
    return started,end,close|{'verification':release['completion_evidence'],'admission':release['admission']}


def validate(order, contract, identity, openers):
    entries = order['predecessors']
    need([e['scope'] for e in entries]==[PRIOR,TECH,FISCAL_SCOPE],'REQUIRE_DAILY55_THEN_FULL_TECH_THEN_FISCAL')
    lock = order['shared_lock']
    need(lock==contract['lock'],'QUEUE_EXACT_SHARED_INODE')
    releases = [read(checked(entry['verified_terminal_and_release'])) for entry in entries]
    need(all(r['scope']==e['scope'] and r['issuer_chat']==ISSUER and r['disposition']=='NATIVE_COMPLETE_AND_RELEASED'
             for e,r in zip(entries,releases,strict=True)),'QUEUE_REQUIRES_ACTUAL_TERMINAL_DISPOSITIONS')
    earlier = read(checked(contract['daily55_predecessor']))
    base = read(checked(earlier['completion_evidence']))
    acquired = read(checked(base['acquisition']))
    need((entries[0]['pid'],entries[0]['identity'])==(earlier['pid'],earlier['identity'])
         and releases[0]['completion_evidence']==earlier['completion_evidence']
         and releases[0]['native_terminals']==earlier['native_terminals']
         and base['status']=='PASS_PAIR' and base['shared_fd_closed'] and base['drain']['all_other_openers_gone']
         and not base['drain']['other_openers'] and acquired['pid']==earlier['pid']
         and acquired['lock']==lock['path'] and all(acquired[k]==lock[k] for k in ('device','inode'))
         and identity(earlier['pid'])!=tuple(earlier['identity']) and earlier['pid'] not in openers,
         'DAILY55_ACTUAL_ORIGINAL_PAIR_CLOSE')
    for refs in earlier['native_terminals'].values():
        for ref in refs:
            checked(ref)
    t0,t1,t = technical(entries[1],releases[1],contract,lock,identity,openers)
    f0,f1,f = fiscal(entries[2],releases[2],contract,lock,identity,openers)
    need(time(base['drain']['at'])<=t0<=t1<=f0<=f1<=time(order['start_at']),
         'ACTUAL_LOCK_PREDECESSOR_CHRONOLOGY')
    return {'daily55_pair':earlier['completion_evidence'],'technical':t,'fiscal':f,
            'order':[e['scope'] for e in entries],'same_lock':lock}
