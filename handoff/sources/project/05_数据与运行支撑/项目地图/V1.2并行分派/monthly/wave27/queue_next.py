"""Validate actual authorities, original waits and chronology on the shared inode."""
from datetime import datetime
import json
from pathlib import Path

from pair_binding import CROSS_SCOPE, FISCAL_KEYS, FISCAL_SCOPE, ISSUER, PRIOR, checked, need, pin, read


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
         and who['lock']==lock and e['pid'] in who['observed_openers'] and who['scope']==launch['scope']==frozen['scope']==proof['scope']==FISCAL_SCOPE
         and launch['status']=='ACTUAL_FISCAL_NATIVE_LAUNCH'
         and launch['argv'][3:]==[admission['code']['path'],'run',stage['sha256'],launch['order']['path']]
         and launch['order']==admission['predecessors']['controller_order_receipt']
         and admission['predecessors']['cross26_terminal']==context['cross_terminal']
         and admission['predecessors']['cross26_parent_wait']==context['cross_parent_wait']
         and checked(launch['order'])==d/'CONTROLLER_ORDER.json'
         and frozen['shared_lock']==proof['shared_lock']==lock and proof['staged']==admission['staged']==stage
         and admission['code']==frozen['implementation'] and
         (admission['lock_device'],admission['lock_inode'])==(lock['device'],lock['inode'])
         and proof['verification_published_under_shared_flock'] is True
         and proof['status']=='PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK'
         and (proof['keys'],proof['prespecified_samples'],proof['prespecified_differences'])==(FISCAL_KEYS,5832,0),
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
    formal = fiscal_post(r,d,proof,context,lock,timestamp(wait['at']))
    return began,end,{'scope':FISCAL_SCOPE,'parent_wait':r['parent_wait'],'lock_release':r['lock_release'],
                      'completion':r['completion_evidence'],'native_terminals':r['native_terminals'],
                      'formal_receipt':formal}


def fiscal_post(r, root, proof, context, lock, parent_end):
    ref = r.get('formal_receipt')
    need(ref and Path(ref['path']).is_relative_to(root)
         and Path(ref['path']).name=='FORMAL_ACCEPTANCE.json','FISCAL_ORIGINAL_FORMAL_RECEIPT_REQUIRED')
    receipt = read(checked(ref))
    terminal_ref = receipt['actual_native_terminal']
    need(Path(terminal_ref['path']).is_relative_to(root),'FISCAL_POST_ORIGINAL_TERMINAL_DIRECTORY')
    terminal = read(checked(terminal_ref))
    need(receipt['status']=='PASS_FISCAL_201810_201811_OFFICIAL'
         and receipt['scope']==receipt['task']==terminal['scope']==FISCAL_SCOPE
         and (receipt['keys_this_pair'],receipt['samples_this_pair'],receipt['official_months'],
              receipt['official_keys'],receipt['repeat_added'])==(FISCAL_KEYS,5832,108,41535018,0)
         and terminal['production_verification']==r['completion_evidence']
         and terminal['parent_actual_wait']==r['parent_wait'] and terminal['parent_exit_code']==0
         and terminal['actual_admission']==r['admission'] and terminal['published_under_same_inode']==lock
         and terminal['native']==proof['native'] and parent_end<=timestamp(terminal['at'])<=timestamp(receipt['at']),
         'FISCAL_FORMAL_AND_NATIVE_BINDING_MISMATCH')
    review = dict(receipt['original_journal_review'])
    need(Path(review['path']).is_relative_to(root),'FISCAL_ORIGINAL_JOURNAL_REVIEW_DIRECTORY')
    checked(review)
    index_ref = receipt['formal_index']
    need(index_ref['path']==context['fiscal_formal_index'],'FISCAL_FORMAL_INDEX_PATH')
    index = read(checked(index_ref))
    submitted = index['pairs'].get(FISCAL_SCOPE,{})
    periods = ['201810','201811']
    need(set(submitted.get('months',{}))==set(periods)
         and submitted['structure_keys']==FISCAL_KEYS and submitted['prespecified_numeric_cases']==5832
         and submitted['recovery']['verification']==r['completion_evidence'],'FISCAL_SCOPE_NOT_IN_OFFICIAL_INDEX')
    events = []
    for line in Path(context['fiscal_events']).read_text().splitlines():
        if FISCAL_SCOPE not in line or 'AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1' not in line:
            continue
        event = json.loads(line)
        if event.get('task_id')==FISCAL_SCOPE and event.get('event')=='AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1':
            events.append(event)
    need(len(events)==1,'FISCAL_EXACTLY_ONE_OFFICIAL_ACCEPT_EVENT_REQUIRED')
    event = events[0]
    need(event['periods']==periods and event['added_keys']==FISCAL_KEYS and event['accepted_keys']==41535018
         and event['prespecified_numeric_cases']==5832
         and event['standalone_recovery']['verification']==r['completion_evidence']
         and parent_end<=timestamp(event['at'])<=timestamp(receipt['at']),'FISCAL_OFFICIAL_EVENT_BINDING')
    return ref


def cross(e,r,context,lock,identity,openers):
    audit = read(checked(context['cross_terminal']))
    attempt = read(checked(audit['original_attempt']))
    audit_wait = audit['original_parent_wait']
    native = {k:[v['wait']] for k,v in audit['phase_exits'].items()}
    need(audit['status']=='PASS_EXACT_CROSS26_NATIVE_ZERO_AND_SAME_INODE_RELEASE'
         and audit['scope']==attempt['scope']==e['scope']==CROSS_SCOPE
         and audit['for_fiscal_scope']==attempt['target_fiscal_scope']==FISCAL_SCOPE
         and audit['lock']==attempt['lock']==lock and attempt['board_identity']==e['identity']
         and audit['parent_pid']==attempt['parent_pid']==e['pid'] and audit['original_parent_exit']==0
         and r['completion_evidence']==audit['original_result']
         and r['parent_wait']==audit_wait==context['cross_parent_wait']
         and r['lock_release']==context['cross_terminal'] and r['native_terminals']==native,
         'EXACT_CROSS_TERMINAL_AND_FISCAL_HANDOFF')
    result = read(checked(audit['original_result']))
    work = Path(audit['original_result']['path']).parent
    take = exact(result['acquisition'],work/'LOCK_ACQUIRED.json','CROSS_ACTUAL_ACQUISITION')
    leaving = exact(audit['original_leaving'],work/'LEAVING_LOCK.json','CROSS_ACTUAL_LEAVING_LOCK')
    need(result['task']==take['task']==CROSS_SCOPE and result['status']=='NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED'
         and type(result['formal_writes']) is int and result['formal_writes']==0 and result['native_terminals']==native
         and (take['pid'],take['identity'])==(e['pid'],e['identity']) and leaving['pid']==e['pid']
         and result['leaving']==audit['original_leaving'] and leaving['acquisition']==result['acquisition']
         and all(take[k]==leaving[k]==result['lock_after'][k]==lock[k] for k in ('device','inode'))
         and result['lock_after']['path']==lock['path'] and result['lock_after']['observed_open_pids']==[],
         'CROSS_NATIVE_AND_SHARED_LEASE')
    tracked = {e['pid']}
    for role in ('compute','check'):
        row = audit['phase_exits'][role]
        wait = exact(one(r,role),work/'native'/CROSS_SCOPE/f'{role}.exit.json','CROSS_ORIGINAL_PHASE '+role)
        started = exact(row['launch'],work/'native'/CROSS_SCOPE/f'{role}.launch.json','CROSS_ORIGINAL_PHASE_LAUNCH')
        need(wait['source']=='OWN_SUBPROCESS_WAIT' and wait['native_exit']==row['native_exit']==0
             and wait['reason'] is None and wait['pid']==row['pid']==started['pid'],'CROSS_NATIVE_PHASE_EXIT '+role)
        tracked.add(wait['pid'])
    need(tracked==set(audit['prior_users_no_longer_hold_inode']) and tracked.isdisjoint(openers)
         and identity(e['pid'])!=tuple(e['identity']),'CROSS_ORIGINAL_HOLDERS_REMAIN')
    job = Path(audit_wait['path']).parent
    need(job==work/'moderator_064_072_launch','CROSS_ORIGINAL_PARENT_OWNER')
    launch = exact(r['parent_launch'],job/'LAUNCH.json','CROSS_ORIGINAL_PARENT_LAUNCH')
    need(launch['pid']==e['pid'] and launch['slot']==take['slot']
         and timestamp(launch['at'])<=timestamp(take['at'])<=timestamp(leaving['at']),
         'CROSS_ORIGINAL_PARENT_PID_OR_ORDER')
    wait = parent_wait(r,e,job,timestamp(leaving['at']))
    return timestamp(take['at']),timestamp(wait['at']),{
        'scope':CROSS_SCOPE,'parent_wait':audit_wait,'lock_release':context['cross_terminal'],
        'completion':audit['original_result'],'native_terminals':native}


def validate(order,context,identity,openers):
    entries = order['predecessors']
    names = [x['scope'] for x in entries]
    need(names==[PRIOR,CROSS_SCOPE,FISCAL_SCOPE],'REQUIRE_PREVIOUS_PAIR_THEN_CROSS_THEN_FISCAL')
    lock = order['shared_lock']
    need(lock==context['lock'],'SIGNED_QUEUE_WRONG_SHARED_INODE')
    releases = [read(checked(e['verified_terminal_and_release'])) for e in entries]
    need(all(r['scope']==e['scope'] and r['issuer_chat']==ISSUER and r['disposition']=='NATIVE_COMPLETE_AND_RELEASED'
             for e,r in zip(entries,releases,strict=True)),'SIGNED_QUEUE_REQUIRES_REAL_TERMINALS')
    last = read(checked(context['previous_daily']))
    previous = read(checked(last['completion_evidence']))
    lease = read(checked(previous['acquisition']))
    e,r = entries[0],releases[0]
    need((e['pid'],e['identity'])==(last['pid'],last['identity'])
         and r['completion_evidence']==last['completion_evidence'] and r['native_terminals']==last['native_terminals']
         and r['parent_wait']==last['pair_parent_wait'] and r['lock_release']==last['same_inode_release']
         and previous['status']=='PASS_PAIR' and previous['shared_fd_closed']
         and previous['drain']['all_other_openers_gone'] and not previous['drain']['other_openers']
         and lease['lock']==lock['path'] and all(lease[k]==lock[k] for k in ('device','inode'))
         and lease['pid']==e['pid'],'LAST_REAL_PAIR_RELEASE_MISMATCH')
    parent = parent_wait(r,e,Path(last['pair_parent_wait']['path']).parent,timestamp(previous['drain']['at']))
    prior_end = close(r,e,lock,identity,openers,Path(last['same_inode_release']['path']).parent,parent,[])
    c0,c1,c = cross(entries[1],releases[1],context,lock,identity,openers)
    f0,f1,f = fiscal(entries[2],releases[2],context,lock,identity,openers)
    start = timestamp(order['start_at'])
    posted = timestamp(read(checked(f['formal_receipt']))['at'])
    need(prior_end<=c0<=c1<=f0<=f1<=start and f0<=posted<=start,'ACTUAL_PREDECESSOR_TIME_ORDER')
    return {'prior_daily':last['completion_evidence'],'fiscal':f,'cross':c,'scopes':names,'lock':lock}
