"""Verify the finished prior pair and the separate four-day STD5 scheduling predecessor."""
from datetime import datetime
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PRIOR = MONTHLY/'wave23/controller_runs/mp43_dp54_20261208_1515'
STD = LANES/'technical/wave9/std5_native_release_candidate_v2'
DAY_PREDECESSOR = 'other39-daily6.54.2023'
STD_SCOPE = 'price265_std5_v2_2010_03_192707_slice'
ISSUER = 'REF_REDACTED'
DATES = ('2010-12-02','2010-12-03','2010-12-06','2010-12-07')
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK,checked,load,need,observed_openers,pin,read


def daily_module(ref):
    path = checked(ref)
    sys.path.insert(0,str(path.parent))
    try:
        return load('_original_daily55_launch',path)
    finally:
        sys.path.remove(str(path.parent))


def time(stamp):
    return datetime.fromisoformat(stamp)


def facts(lock,identify,openers):
    old_result = pin(PRIOR/'RESULT.json')
    old = read(old_result['path'])
    parent = read(PRIOR/'REQUEST.json')
    acquired = read(checked(old['acquisition']))
    need(old['status']=='PASS_PAIR' and old['shared_fd_closed'] and not old['explicit_unlock']
         and old['drain']['all_other_openers_gone'] and not old['drain']['other_openers']
         and acquired['pid']==parent['pid']==26026 and identify(26026)!=tuple(parent['identity'])
         and (acquired['lock'],acquired['device'],acquired['inode'])==(lock['path'],lock['device'],lock['inode'])
         and lock['path']==str(REAL_LOCK),'PRIOR_PAIR_ORIGINAL_RELEASE_OR_IDENTITY')
    participants = {parent['pid']}
    waits = {}
    for role in ('daily','month'):
        q = PRIOR/f'{role}.exit.json'
        e = read(q)
        launched = read(checked(e['launch']))
        need(e==old['waits'][role] and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0
             and e['pid']==launched['pid'] and launched['parent']==parent['pid'] and e['interruption'] is None
             and time(e['at'])<=time(old['drain']['at']),'PRIOR_PAIR_SIBLING_WAIT '+role)
        participants.add(e['pid']); waits[role] = pin(q)
    bridge = read(STD/'MODERATOR_PREDECESSOR_RELEASE.json')
    std_wait = read(STD/'MODERATOR_LIVE_WAIT.json')
    launch_path = checked(std_wait['launch'])
    need(launch_path==STD/'MODERATOR_LIVE_LAUNCH.json','STD5_ORIGINAL_LAUNCH_REQUIRED')
    launched = read(launch_path)
    slot = read(checked(launched['slot']))
    need(launched['slot']==pin(STD/'COORDINATOR_SLOT.json') and slot['issuer_chat']==ISSUER
         and slot['decision']=='RUN_PRICE265_STD5_V2_NATIVE_SLICE' and slot['task']==STD_SCOPE
         and slot['lock']==lock and slot['predecessor_release']==pin(STD/'MODERATOR_PREDECESSOR_RELEASE.json')
         and checked(slot['release'])==STD/'RELEASE.json' and checked(slot['request'])==STD/'REQUEST.json',
         'STD5_EXACT_SIGNED_FOUR_DAY_SLOT_AND_VERSION')
    need(bridge['status']=='BOTH_PRIOR_NATIVE_TASKS_COMPLETE_AND_SAME_LEASE_ACQUIRED'
         and bridge['original_pair_result']==old_result and bridge['original_pair_request']==pin(PRIOR/'REQUEST.json')
         and bridge['previous_parent']=={'pid':parent['pid'],'identity':parent['identity']}
         and waits==bridge['previous_child_waits'] and bridge['lock']==lock
         and bridge['current_owner']==launched['lease_owner'] and launched['lock_inode']==lock['inode']
         and time(old['drain']['at'])<=time(bridge['at'])<=time(launched['at']), 'STD5_ACQUISITION_DID_NOT_FOLLOW_PRIOR_PAIR_RELEASE')
    need(std_wait['source']=='OWN_SUBPROCESS_WAIT' and std_wait['exit_code']==0 and not std_wait['post_close_lock_openers']
         and time(std_wait['lease_closed_at'])>=time(std_wait['at'])>=time(launched['at']),
         'STD5_POSITIVE_ORIGINAL_LEASE_CLOSE_REQUIRED')
    participants.update([launched['native_launcher_pid'],launched['lease_owner']])
    paths = STD/'state/attempts'/STD_SCOPE
    native = {}
    compute_identity = None
    for phase in ('compute','check'):
        folder = paths/f'{phase}-001'
        path = folder/'exit.json'
        e = read(path)
        for n in ('worker_launched','worker_completed','adapter_launched'):
            need(checked(e['proofs'][n])==folder/f'{n}.json','STD5_CANONICAL_NATIVE_PROOF')
        a,b,d = (read(e['proofs'][n]['path']) for n in ('worker_launched','worker_completed','adapter_launched'))
        need(e['phase']==phase and e['mode']=='fresh' and e['reason'] is None and not e['reconciled_orphan']
             and e['native_exit']==e['supervisor_exit']==b['native_exit']==0
             and e['supervisor_pid']==a['pid']==b['pid']==d['pid'] and e['pid']==d['adapter_pid']==b['adapter_pid']
             and all(a[k]==b[k]==d[k] for k in ('claim_token','start_identity','argv_sha256'))
             and a['production_lease']==b['production_lease']==d['production_lease']==({k:lock[k] for k in ('device','inode')}|{'fd':3}),
             'STD5_REAL_COMPUTE_OR_B_TERMINAL_FD '+phase)
        native[phase] = [pin(path)]
        participants.update([e['pid'],e['supervisor_pid']])
        if phase=='compute':
            compute_identity = (a['pid'],[a['pgid'],a['start_identity']])
    need(not participants.intersection(openers),'PREDECESSOR_STILL_HAS_OPEN_LEASE_DESCRIPTOR')
    verification = read(STD/'MODERATOR_FRESH_SLICE_READBACK.json')
    receipt = read(checked(verification['native_check']))
    need(Path(verification['native_check']['path'])==paths/'check-001/receipt.json'
         and checked(verification['fresh_scope'])==STD/'outputs/native_slice/READY.json'
         and verification['native_wait']==pin(STD/'MODERATOR_LIVE_WAIT.json')
         and verification['status']=='PASS_FRESH_NATIVE_SLICE_EXACTLY_THREE_EXPECTED_CHANGES'
         and verification['total_structure']==1264 and verification['unchanged_factor_values']==1261
         and verification['full_year_revalidated'] is False and verification['formal_keys_added']==0
         and tuple(d["key"][0] for d in verification['observed_std_samples'])==DATES
         and receipt['task_id']==STD_SCOPE and receipt['complete'] and receipt['status']=='passed'
         and tuple(receipt['scope']['days'])==DATES and receipt['observed']['versions']['release']==slot['release']['sha256']
         and receipt['observed']['counts']=={'structure':{'mode':'full','checked':1264,'expected':1264,'differences':0},
                'numeric':{'mode':'prespecified_sample','checked':4,'expected':4,'differences':0}},'STD5_FOUR_DAY_ONLY_COVERAGE')
    return {'prior_pair':old_result,'prior_request':pin(PRIOR/'REQUEST.json'),'prior_child_waits':waits,
            'prior_owner':{'pid':parent['pid'],'identity':parent['identity']},'actual_next_acquisition':pin(STD/'MODERATOR_PREDECESSOR_RELEASE.json'),
            'slice_scope':STD_SCOPE,'slice_identity':{'pid':compute_identity[0],'identity':compute_identity[1]},
            'slice_release':slot['release'],'slice_wait_and_close':pin(STD/'MODERATOR_LIVE_WAIT.json'),'slice_native_waits':native,
            'slice_result':pin(STD/'MODERATOR_FRESH_SLICE_READBACK.json'),'slice_dates':list(DATES),'year_revalidated':False,'formal_credit':0}


def validate_live(order,identify):
    prior = facts(order['shared_lock'],identify,observed_openers(REAL_LOCK))
    left = order['predecessors']
    need([x['scope'] for x in left]==[DAY_PREDECESSOR,STD_SCOPE],'REQUIRE_PRIOR_PAIR_THEN_STD5_FOUR_DAY_SLICE_ONLY')
    a,b = left
    for entry in left:
        resolved = read(checked(entry['verified_terminal_and_release']))
        need(resolved['issuer_chat']==ISSUER and resolved['scope']==entry['scope']
             and resolved['disposition']=='NATIVE_COMPLETE_AND_RELEASED','SIGNED_PREDECESSOR_RELEASE_REQUIRED')
        if entry is a:
            need(a['pid']==prior['prior_owner']['pid'] and a['identity']==prior['prior_owner']['identity']
                 and resolved['completion_evidence']==prior['prior_pair']
                 and resolved['actual_next_acquisition']==prior['actual_next_acquisition'], 'SIGNED_ORIGINAL_PAIR_RELEASE_CHANGED')
        else:
            need(b['pid']==prior['slice_identity']['pid'] and b['identity']==prior['slice_identity']['identity']
                 and resolved['completion_evidence']==prior['slice_result'] and resolved['native_terminals']==prior['slice_native_waits']
                 and resolved['slice_wait_and_close']==prior['slice_wait_and_close'] and resolved['slice_release']==prior['slice_release']
                 and resolved['year_revalidated'] is False and resolved['formal_credit']==0,'SIGNED_STD5_RELEASE_OR_FOUR_DAY_SCOPE_CHANGED')
    return prior
