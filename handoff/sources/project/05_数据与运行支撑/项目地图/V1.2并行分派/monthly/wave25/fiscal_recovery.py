"""Exact, read-only acceptance of the actual June/July parent publication failure."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

from pair_binding import FISCAL_SCOPE, checked, need, pin, read

PARENT_PID = 93356
PERIODS = ['201806','201807']
KEYS, SAMPLES = 765450, 5832
EXPECTED_MONTHS, EXPECTED_KEYS = 104, 39990834
TECH_EVENT = 'PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1'
SECURITY_YEAR = 'SHARADAR:192707/2010'
INDEX = '自动财报162阶段验收索引_v1.json'
EVENTS = '验收记录.jsonl'
PROGRESS = '阶段进度百分比_当前.json'

FILES = {
    'recovered':'observer/RECOVERED_VERIFICATION.json',
    'final':'observer/FINAL_VERIFICATION.json',
    'failure':'observer/PARENT_PUBLICATION_FAILURE_READBACK.json',
    'terminal':'observer/TERMINAL_OBSERVATION.json',
    'start':'observer/OBSERVED_START.json',
    'parent_wait':'moderator_native_handoff_1557/WAIT.json',
    'launch':'moderator_native_handoff_1557/LAUNCH.json',
    'lock_release':'moderator_fiscal_custody_1606/ACTUAL_FAILED_PARENT_SAME_LOCK_RELEASE.json',
    'identity':'moderator_fiscal_custody_1606/LIVE_PARENT_IDENTITY.json',
    'adoption':'adoption/ADOPTION_BINDING.json',
    'review':'adoption/INDEPENDENT_REVIEW.json',
}


def bound_sources(root):
    sources = {name:pin(root/path) for name,path in FILES.items()}
    failure = read(checked(sources['failure']))
    closing = failure['response']['closing_files']
    official_dir = Path(closing[INDEX]['path']).parent
    need(all(Path(closing[name]['path'])==official_dir/name for name in (INDEX,EVENTS,PROGRESS)),
         'FISCAL_EXPECTED_OFFICIAL_LEDGER_PATHS')
    return {'evidence':sources,'formal_receipt':str(root/'adoption/FORMAL_ACCEPTANCE.json'),
            'official_ledger':str(official_dir)}


def loaded(contract):
    root = Path(contract['fiscal_home'])
    route = contract.get('fiscal_recovery')
    need(route and set(route['evidence'])==set(FILES),'FISCAL_EXACT_RECOVERY_NOT_BOUND')
    refs = route['evidence']
    data = {}
    for k,name in FILES.items():
        need(Path(refs[k]['path'])==root/name,'FISCAL_RECOVERY_OUTSIDE_ORIGINAL_PATH '+k)
        data[k] = read(checked(refs[k]))
    return root,route,refs,data


def t(value):
    result = datetime.fromisoformat(value)
    need(result.tzinfo is not None,'FISCAL_RECOVERY_TIME_MISSING_ZONE')
    return result


def prefix(ref, ledger):
    path = Path(ref['path'])
    need(path==ledger/EVENTS and path.resolve()==path,'FISCAL_RECOVERY_UNEXPECTED_EVENT_LEDGER')
    with path.open('rb') as source:
        raw = source.read(ref['bytes'])
    need(len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'],'FISCAL_RECOVERY_EVENT_PREFIX_DRIFT')
    return raw


def publication_drift(data, refs, ledger, admission, closing):
    failure, report = data['failure'],data['failure']['response']
    probe, parent = data['lock_release'],data['parent_wait']
    before,after = admission['readback'],closing
    start,end = report['admission_files'],report['closing_files']
    projection = probe['ledger_projection']
    need(failure['status']=='ORIGINAL_PUBLICATION_FAILED_EXACT_UNRELATED_TECHNICAL_APPEND'
         and failure['scope']==FISCAL_SCOPE and failure['outer_wait']==refs['parent_wait']
         and failure['outer_native_exit']==1 and failure['stages_native_exit']=={'compute':0,'check':0}
         and not failure['original_verification_exists'] and failure['terminal']==refs['terminal']
         and report['all_other_original_baseline_fields_equal']
         and start==before['fiscal_transaction_files'] and end==after['fiscal_transaction_files']
         and {k:v for k,v in before.items() if k!='fiscal_transaction_files'}
         =={k:v for k,v in after.items() if k!='fiscal_transaction_files'}
         and start[INDEX]==end[INDEX]==report['unchanged_fiscal_index']
         and report['preserved_event_prefix']==start[EVENTS] and projection['exact_prior_log_prefix']
         and projection['append_events']==1 and projection['append_event']==TECH_EVENT
         and projection['append_security_year']==SECURITY_YEAR and projection['exact_admission_progress_bytes_reconstructed']
         and projection['fiscal_index_byte_identical'] and
         (projection['unchanged_fiscal_months'],projection['unchanged_fiscal_keys'])==(102,39225384),
         'FISCAL_EXACT_PUBLICATION_FAILURE_AND_BASELINE_DRIFT')
    old,new = prefix(start[EVENTS],ledger),prefix(end[EVENTS],ledger)
    need(old.endswith(b'\n') and new.startswith(old),'FISCAL_EXACT_ORIGINAL_EVENT_PREFIX')
    appended = [json.loads(line) for line in new[len(old):].splitlines()]
    need(appended==[report['proved_unrelated_prefix_delta']],'FISCAL_EXACT_SINGLE_APPEND_REQUIRED')
    event, = appended
    need(event['event']==TECH_EVENT and event['family']=='PRICE265' and event['security_year']==SECURITY_YEAR
         and event['bucket_year_keys_delta']==event['structure_keys_delta']==0 and event['effects'] is False
         and t(admission['at'])<=t(event['at'])<t(parent['at']),'FISCAL_ONLY_ALLOWED_TECH_EVENT')
    checked(projection['technical_formal'])


def verify_evidence(entry, release, contract, lock, identity, openers, admission):
    root,route,ref,data = loaded(contract)
    final,proof,parent = (data[k] for k in ('final','recovered','parent_wait'))
    in_slot = release.get('recovery') or {}
    need(in_slot.get('final_verification')==ref['final'] and in_slot.get('publication_failure')==ref['failure']
         and release.get('completion_evidence')==ref['recovered']
         and release.get('parent_wait')==ref['parent_wait'] and release.get('lock_release')==ref['lock_release'],
         'FISCAL_RECOVERY_MUST_BIND_ACTUAL_THREE_EVIDENCE_ROUTES')
    need(final['scope']==proof['scope']==proof['task_id']==FISCAL_SCOPE
         and final['status']=='PASS_READONLY_RECOVERY_AFTER_NATIVE_PARENT_PUBLICATION_FAILURE'
         and proof['status']=='PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK'
         and proof['post_exit_readonly_route']=='SCOPE_PRESERVING_READBACK_AFTER_PARENT_PUBLICATION_FAILURE'
         and proof['verification_published_under_shared_flock'] is False and proof['formal_posted'] is False
         and final['production_verification']==ref['recovered']
         and final['parent_publication_failure']==proof['parent_publication_failure']==ref['failure']
         and final['parent_wait']==proof['actual_parent_exit']==ref['parent_wait']
         and final['native']==proof['native'] and final['terminal_observation']==ref['terminal']
         and final['actual_admission']==release['admission']
         and final['this_attempt_released_shared_lock']
         and not any(final['authority'][key] for key in ('recompute_started','check_process_started','shared_lock_acquired','formal_posted'))
         and proof['shared_lock']==final['lock']==lock and proof['keys']==final['keys']==KEYS
         and proof['prespecified_samples']==SAMPLES and proof['prespecified_differences']==final['prespecified_differences']==0
         and final['parquet_files']==len(proof['payload_pins'])==896
         and final['committed_buckets']==dict.fromkeys(PERIODS,64)
         and (root/'VERIFICATION.json').exists() is False,'FISCAL_RECOVERY_EXACT_NATIVE_OUTPUT_EVIDENCE')
    live,launch,start,terminal,probe = (data[k] for k in ('identity','launch','start','terminal','lock_release'))
    phase_pids = {r['pid'] for r in proof['native'].values()}
    need(parent['source']=='ACTUAL_PARENT_WAIT' and type(parent['native_exit']) is int and parent['native_exit']==1
         and final['parent_native_exit']==1 and parent['pid']==entry['pid']==final['parent_identity']['pid']==PARENT_PID
         and live['pid']==launch['pid']==PARENT_PID and live['launch']==ref['launch']
         and live['identity']==entry['identity']==final['parent_identity']['identity']
         and live['observed_by']=='ORIGINAL_INSTALLED_NATIVE_PROCESS_IDENTITY'
         and start['parent']==final['parent_identity'] and start['lock']==lock
         and start['controller_native_launch']==ref['launch'] and start['independent_parent_custody']==ref['identity']
         and PARENT_PID in start['observed_lock_openers'] and terminal['start']==ref['start']
         and terminal['scope']==FISCAL_SCOPE and not terminal['parent_alive'] and not terminal['success']
         and failure_trace(parent,root,contract['fiscal_staging'],admission,launch,final),
         'FISCAL_EXACT_REJECTED_PARENT_IDENTITY_AND_EXIT_1')
    need(probe['status']=='NATIVE_FAILURE_RETREATED_SAME_LOCK_CONFIRMED'
         and probe['source']=='EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE'
         and probe['native_parent_wait']==ref['parent_wait'] and probe['parent_identity']==ref['identity']
         and probe['parent_exit_preserved']==1 and probe['validated_result']==ref['final']
         and {k:probe[k] for k in lock}==lock and probe['acquired'] is True and probe['closed'] is True
         and t(parent['at'])<=t(probe['acquired_at'])<=t(probe['closed_at'])
         and identity(PARENT_PID)!=tuple(entry['identity'])
         and not ({PARENT_PID}|phase_pids).intersection(openers),'FISCAL_ACTUAL_SAME_INODE_FAILURE_RELEASE_REQUIRED')
    closing_ref = final['final_live_readback']
    need(Path(closing_ref['path'])==root/'run-001/final_live_readback.json'
         and data['failure']['closing_readback']==closing_ref,'FISCAL_EXACT_FINAL_RUNNER_SNAPSHOT')
    publication_drift(data,ref,Path(route['official_ledger']),admission,read(checked(closing_ref)))
    return proof,t(parent['at']),t(probe['closed_at']),ref,data


def failure_trace(parent, root, stage, admission, launch, final):
    folder = root/'moderator_native_handoff_1557'
    stdout,stderr = checked(parent['stdout']),checked(parent['stderr'])
    traceback = stderr.read_text()
    order = admission['predecessors']['controller_order_receipt']
    command = launch['argv']
    return (stdout==folder/'native.stdout' and stderr==folder/'native.stderr'
            and launch['status']=='ACTUAL_FISCAL_NATIVE_LAUNCH'
            and command[3:]==[admission['code']['path'],'run',stage['sha256'],order['path']]
            and checked(order)==root/'CONTROLLER_ORDER.json' and launch['order']==order==final['actual_controller_order']
            and t(launch['at'])<=t(admission['at'])<=t(parent['at'])
            and traceback.rstrip().endswith('AssertionError')
            and 'assert final == admission["readback"]' in traceback)


def official_acceptance(route, release, refs, data):
    formal_ref = release['recovery'].get('formal_receipt')
    want = Path(route['formal_receipt'])
    need(want.is_file() and formal_ref and Path(formal_ref['path'])==want,'FISCAL_OFFICIAL_ADOPTION_RECEIPT_REQUIRED')
    formal = read(checked(formal_ref))
    adoption,review = data['adoption'],data['review']
    official = Path(route['official_ledger'])
    need(formal['status']=='PASS_FISCAL_201806_201807_OFFICIAL' and formal['task']==FISCAL_SCOPE
         and FISCAL_SCOPE in formal['added'] and formal['repeat_added']==0
         and (formal['keys_this_pair'],formal['samples_this_pair'])==(KEYS,SAMPLES)
         and (formal['official_months'],formal['official_keys'])==(EXPECTED_MONTHS,EXPECTED_KEYS)
         and formal['original_journal_review']==refs['review'] and review['binding']==refs['adoption']
         and review['status']=='PASS_ORIGINAL_JOURNAL_PRIVATE_INTERRUPTION_RECOVERY_AND_REBASE'
         and adoption['task_id']==FISCAL_SCOPE and adoption['scope']==PERIODS
         and adoption['verification']==refs['recovered'] and adoption['terminal']==refs['final']
         and adoption['parent_wait']==refs['parent_wait'] and adoption['parent_publication_failure']==refs['failure']
         and checked(formal['formal_index'])==official/INDEX,'FISCAL_ACTUAL_OFFICIAL_TRANSACTION_BINDING')
    index = read(official/INDEX)
    progress = read(official/PROGRESS)['FISCAL162_formal_axis_current']
    rows = [event for line in (official/EVENTS).read_bytes().splitlines()
            if (event:=json.loads(line)).get('task_id')==FISCAL_SCOPE
            and event.get('event')=='AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1']
    need(len(rows)==1 and FISCAL_SCOPE in index['pairs'],'FISCAL_ACTUAL_OFFICIAL_EVENT_AND_INDEX_REQUIRED')
    event, = rows
    indexed = index['pairs'][FISCAL_SCOPE]
    recovery = indexed['recovery']
    need(indexed['task_id']==FISCAL_SCOPE and indexed['structure_keys']==event['added_keys']==KEYS
         and indexed['prespecified_numeric_cases']==event['prespecified_numeric_cases']==SAMPLES
         and event['periods']==PERIODS and event['standalone_recovery']==recovery
         and indexed['identity']==adoption['task_identity']==data['recovered']['task_identity']
         and recovery['verification']==refs['recovered'] and recovery['adoption_binding']==refs['adoption']
         and set(PERIODS)<=set(progress['accepted_periods']) and progress['accepted_keys']>=EXPECTED_KEYS
         and t(event['at'])<=t(formal['at']),'FISCAL_OFFICIAL_EVENT_DIFFERS_FROM_RECOVERED_NATIVE_RESULT')
    return formal_ref,t(formal['at'])
