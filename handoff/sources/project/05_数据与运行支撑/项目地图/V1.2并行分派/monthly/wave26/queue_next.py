"""Validate actual authorities, original waits and chronology on the shared inode."""
from datetime import datetime
from pathlib import Path

from pair_binding import FISCAL_SCOPE, ISSUER, PRIOR, checked, need, pin, read


def timestamp(value):
    result = datetime.fromisoformat(value)
    need(result.tzinfo is not None,'QUEUE_REQUIRES_ZONED_TIME')
    return result


def exact(ref, path, message):
    need(ref and Path(ref['path'])==path and path.is_file(),message)
    return read(checked(ref))


def one(r,role):
    outcome = r.get('native_terminals',{}).get(role,[])
    need(len(outcome)==1,'EXACT_NATIVE_PHASE_REQUIRED '+role)
    return outcome[0]


def parent_wait(r, e, directory, after):
    path = directory/'WAIT.json'
    wait = exact(r.get('parent_wait'),path,'ACTUAL_PARENT_WAIT_MISSING '+e['scope'])
    need(wait['pid']==e['pid'] and wait['source']=='ACTUAL_PARENT_WAIT' and type(wait['native_exit']) is int
         and wait['native_exit']==0 and timestamp(wait['at'])>=after,'UNACCEPTABLE_ORIGINAL_PARENT_EXIT '+e['scope'])
    for stream in ('stdout','stderr','log'):
        if stream in wait:
            checked(wait[stream])
    return wait


def close(r, e, lock, identity, openers, root, wait, participants):
    ref = r.get('lock_release')
    need(ref and Path(ref['path']).is_relative_to(root),'MISSING_SAME_INODE_RELEASE '+e['scope'])
    release = read(checked(ref))
    if 'same_inode_reacquired_and_closed' in release:
        need(release['native_wait']==r['parent_wait'] and release['lock']==lock
             and release['same_inode_reacquired_and_closed'] is True,'UNPROVEN_SAME_INODE_CLOSE '+e['scope'])
        end = timestamp(release['at'])
    else:
        need(release.get('source',release.get('method'))=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE'
             and release['native_parent_wait']==r['parent_wait'] and {k:release[k] for k in lock}==lock
             and release['acquired'] is True and release['closed'] is True
             and timestamp(wait['at'])<=timestamp(release['acquired_at'])<=timestamp(release['closed_at']),
             'UNPROVEN_SAME_INODE_CLOSE '+e['scope'])
        end = timestamp(release['closed_at'])
    need(end>=timestamp(wait['at']) and identity(e['pid'])!=tuple(e['identity'])
         and not (set(participants)|{e['pid']}).intersection(openers),'ORIGINAL_PREDECESSOR_STILL_HOLDS_LEASE '+e['scope'])
    return end


def fiscal(e,r,context,lock,identity,openers):
    d = Path(context['fiscal_root'])
    run, job = d/'run-001',d/'moderator_native_launch'
    who = read(checked(context['fiscal_live_identity']))
    launch = exact(who['launch'],job/'LAUNCH.json','FISCAL_ORIGINAL_LAUNCH_MISSING')
    stage = context['fiscal_stage']
    frozen = exact(stage,d/'STAGING.json','FISCAL_EXACT_STAGING')
    admission = exact(r.get('admission'),run/'admission.json','FISCAL_EXACT_ADMISSION')
    proof = exact(r.get('completion_evidence'),d/'VERIFICATION.json','FISCAL_VERIFICATION_TERMINAL_MISSING')
    need(who['status']=='OBSERVED_ORIGINAL_FISCAL_PARENT_ON_SHARED_INODE'
         and (e['pid'],e['identity'])==(who['pid'],who['identity']) and e['pid']==launch['pid']
         and e['pid'] in who['observed_openers'] and who['scope']==launch['scope']==frozen['scope']==proof['scope']==FISCAL_SCOPE
         and launch['status']=='ACTUAL_FISCAL_NATIVE_LAUNCH'
         and launch['argv'][3:]==[admission['code']['path'],'run',stage['sha256'],launch['order']['path']]
         and launch['order']==admission['predecessors']['controller_order_receipt']
         and checked(launch['order'])==d/'CONTROLLER_ORDER.json'
         and frozen['shared_lock']==proof['shared_lock']==lock and proof['staged']==admission['staged']==stage
         and admission['code']==frozen['implementation'] and
         (admission['lock_device'],admission['lock_inode'])==(lock['device'],lock['inode'])
         and proof['verification_published_under_shared_flock'] is True
         and proof['status']=='PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK'
         and (proof['keys'],proof['prespecified_samples'],proof['prespecified_differences'])==(770796,5832,0),
         'FISCAL_SCOPE_AND_ORIGINAL_PUBLISHER_MISMATCH')
    phases = {}
    for role in ('compute','check'):
        ref = one(r,role)
        wait = exact(ref,run/f'{role}.exit.json','FISCAL_ORIGINAL_NATIVE_EXIT '+role)
        source = proof['native'][role]
        child = exact(source['identity'],run/f'{role}.identity.json','FISCAL_ORIGINAL_CHILD_IDENTITY')
        started = exact(source['launch'],run/f'{role}.launch.json','FISCAL_ORIGINAL_CHILD_LAUNCH')
        need(source['wait']==ref and wait['exit_code']==source['exit_code']==0 and wait['source']=='OWN_SUBPROCESS_WAIT'
             and wait['launched']==source['launch'] and child['pid']==wait['pid']==source['pid']==started['pid']
             and child['ppid']==source['ppid']==e['pid'] and child['staged_sha256']==stage['sha256']
             and (child['inherited_lock_device'],child['inherited_lock_inode'])==(lock['device'],lock['inode'])
             and started['argv'][3:6]==[admission['code']['path'],'child',role],'FISCAL_NATIVE_CHILD_PID_SCOPE_OR_LOCK '+role)
        phases[role] = (wait,started)
    began = timestamp(admission['at'])
    need(timestamp(launch['at'])<=began<=timestamp(phases['compute'][1]['at'])<=timestamp(phases['compute'][0]['at'])
         <=timestamp(phases['check'][1]['at'])<=timestamp(phases['check'][0]['at'])<=timestamp(proof['at']),
         'FISCAL_NATIVE_PHASE_ORDER')
    wait = parent_wait(r,e,job,timestamp(proof['at']))
    end = close(r,e,lock,identity,openers,d,wait,[v[0]['pid'] for v in phases.values()])
    return began,end,{'scope':FISCAL_SCOPE,'parent_wait':r['parent_wait'],'lock_release':r['lock_release'],
                      'completion':r['completion_evidence'],'native_terminals':r['native_terminals']}


def cross(e,r,context,lock,identity,openers):
    root = Path(context['cross_root'])
    preflight = read(checked(context['cross_preflight']))['first']
    result_ref = r.get('completion_evidence')
    result_path = Path(result_ref['path'])
    work = result_path.parent
    need(result_path.name=='NATIVE_RESULT.json' and work.parent==root and e['scope']==preflight['task'],
         'CROSS_EXACT_OPTIONAL_TASK')
    result = read(checked(result_ref))
    take = exact(result['acquisition'],work/'LOCK_ACQUIRED.json','CROSS_ACTUAL_ACQUISITION')
    leaving = exact(result['leaving'],work/'LEAVING_LOCK.json','CROSS_ACTUAL_LEAVING_LOCK')
    need(result['task']==take['task']==e['scope'] and result['status']=='NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED'
         and not result['formal_writes'] and result['native_terminals']==r['native_terminals']
         and (take['pid'],take['identity'])==(e['pid'],e['identity']) and leaving['pid']==e['pid']
         and leaving['acquisition']==result['acquisition']
         and all(take[k]==leaving[k]==result['lock_after'][k]==lock[k] for k in ('device','inode'))
         and result['lock_after']['path']==lock['path'],'CROSS_ORIGINAL_TERMINAL_OR_INODE')
    pids = []
    for role in ('compute','check'):
        source = one(r,role)
        value = exact(source,work/'native'/e['scope']/f'{role}.exit.json','CROSS_EXACT_NATIVE_ROLE '+role)
        need(value['source']=='OWN_SUBPROCESS_WAIT' and value['native_exit']==0 and value['reason'] is None,
             'CROSS_NATIVE_ROLE_FAILED '+role)
        pids.append(value['pid'])
    job = Path(r['parent_wait']['path']).parent
    need(job.is_relative_to(work),'CROSS_OUTER_WAIT_OUTSIDE_NATIVE_OWNER')
    launch = exact(r.get('parent_launch'),job/'LAUNCH.json','CROSS_ORIGINAL_PARENT_LAUNCH')
    need(launch['pid']==e['pid'] and launch['slot']==take['slot'] and
         timestamp(launch['at'])<=timestamp(take['at']),'CROSS_ORIGINAL_PARENT_PID_OR_ORDER')
    wait = parent_wait(r,e,job,timestamp(leaving['at']))
    end = close(r,e,lock,identity,openers,work,wait,pids)
    return timestamp(take['at']),end,{'scope':e['scope'],'parent_wait':r['parent_wait'],'lock_release':r['lock_release'],
                                    'completion':result_ref,'native_terminals':r['native_terminals']}


def validate(order,context,identity,openers):
    entries = order['predecessors']
    active_cross = read(checked(context['cross_preflight']))['first']['task']
    names = [x['scope'] for x in entries]
    need(names in ([PRIOR,FISCAL_SCOPE],[PRIOR,FISCAL_SCOPE,active_cross]),'REQUIRE_PREVIOUS_PAIR_THEN_FISCAL_THEN_SCHEDULED_CROSS')
    lock = order['shared_lock']
    need(lock==context['lock'],'SIGNED_QUEUE_WRONG_SHARED_INODE')
    releases = [read(checked(e['verified_terminal_and_release'])) for e in entries]
    need(all(r['scope']==e['scope'] and r['issuer_chat']==ISSUER and r['disposition']=='NATIVE_COMPLETE_AND_RELEASED'
             for e,r in zip(entries,releases,strict=True)),'SIGNED_QUEUE_REQUIRES_REAL_TERMINALS')
    last = read(checked(context['previous_daily']))
    previous = read(checked(last['completion_evidence']))
    lease = read(checked(previous['acquisition']))
    e,r = entries[0],releases[0]
    need((e['pid'],e['identity'])==(last['pid'],last['identity']) and r['completion_evidence']==last['completion_evidence']
         and r['native_terminals']==last['native_terminals'] and previous['status']=='PASS_PAIR'
         and previous['shared_fd_closed'] and previous['drain']['all_other_openers_gone']
         and not previous['drain']['other_openers'] and lease['lock']==lock['path']
         and all(lease[k]==lock[k] for k in ('device','inode')) and lease['pid']==e['pid']
         and identity(e['pid'])!=tuple(e['identity']) and e['pid'] not in openers,'LAST_REAL_PAIR_RELEASE_MISMATCH')
    f0,f1,f = fiscal(entries[1],releases[1],context,lock,identity,openers)
    start = timestamp(order['start_at'])
    need(timestamp(previous['drain']['at'])<=f0<=f1<=start,'FISCAL_PREDECESSOR_TIME_ORDER')
    optional = None
    if len(entries)==3:
        c0,c1,optional = cross(entries[2],releases[2],context,lock,identity,openers)
        need(f1<=c0<=c1<=start,'CROSS_PREDECESSOR_TIME_ORDER')
    else:
        # A real newly scheduled Cross run must be represented in the signed order.
        for marker in Path(context['cross_root']).glob('wave*/NATIVE_RESULT.json'):
            candidate = read(marker)
            if candidate.get('task')==active_cross:
                source = read(checked(candidate['acquisition']))
                need(timestamp(source['at'])<f1,'OBSERVED_CROSS_MUST_BE_IN_SIGNED_SEQUENCE')
    return {'prior_daily':last['completion_evidence'],'fiscal':f,'cross':optional,'scopes':names,'lock':lock}
