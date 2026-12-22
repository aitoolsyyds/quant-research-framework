"""Exact old prefix, true native A/B, outer wait and the original released inode."""
from datetime import datetime
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
OWNER = HERE.with_name('retained_29_2012_managed_candidate')
AUDIT = OWNER/'controller_after_wave28_001'
BOARD = OWNER/'batch-after-wave28-001'
GRANT = OWNER/'CONTROLLER_GRANT_AFTER_WAVE28_001.json'
LANES = OWNER.parents[1]
FISCAL = LANES/'fiscal/wave28_next_frozen_candidate/adoption_candidate'
RELEASE_SHA = 'a491721278b65dfd3714330d8b357f6ab9206e703952a1e673aa6f6b4d1e03a6'
SCOPE, KEYS, SAMPLES = 'month61.29.2012', 23424, 1464
CONTRACT = 'MONTH61_RETAINED_A92_PREFIX_AND_TRUE_MULTI_OWNER_B_V1'
STRUCTURE = {'retained': 3660, 'recovered': 19764, 'total': KEYS}
NUMERIC = {'retained': 610, 'recovered': 854, 'total': SAMPLES}
FULL_SHA = 'c1089d49d77269fd7d77b7f011bc0cccac503cfd9ab2688b23030adf6bf808b3'
SAMPLE_SHA = '77f726ce8f982e4f3857246c078ea45209d5621ad7ec360617d629683bc5920d'

sys.path.insert(0, str(OWNER))
import basis as B
import managed as M

R, pin, need = B.R, B.pin, B.need
Pending = M.Pending


def exact(ref, path=None):
    actual = B.verify(ref)
    need(path is None or actual == path, 'EXACT_ORIGINAL_EVIDENCE_OWNER:' + str(path))
    return R.checked(ref)


def at(value):
    stamp = datetime.fromisoformat(value)
    need(stamp.utcoffset() is not None, 'TIMESTAMP_OFFSET_REQUIRED')
    return stamp


def zero(value):
    return type(value) is int and value == 0


def managed_release():
    ref = pin(OWNER/'RELEASE.json')
    release = exact(ref)
    need(ref['sha256'] == RELEASE_SHA and release['scope'] == SCOPE and release['ordered_blocks'] == list(B.TAGS)
         and all(B.verify(record) == OWNER/name for name, record in release['runtime_sources'].items()),
         'MOVED_RUNTIME_ORIGINAL_RELEASE')
    return ref


def phase(label, record, action):
    wait = exact(record, AUDIT/(label + '.WAIT.json'))
    launch = exact(wait['launch'], AUDIT/(label + '.LAUNCH.json'))
    text = exact(wait['stdout'], AUDIT/(label + '.stdout'))
    B.verify(wait['stderr'])
    need(Path(wait['stderr']['path']) == AUDIT/(label + '.stderr')
         and wait['source'] == 'ACTUAL_OWNER_SUBPROCESS_WAIT' and zero(wait['exit'])
         and type(wait['pid']) is int and launch['pid'] == wait['pid']
         and launch['argv'][1:6] == ['-I','-B','-u',str(OWNER/'managed.py'),action]
         and at(launch['at']) <= at(wait['at']), 'REAL_MONTH29_OUTER_CHILD_WAIT:' + label)
    return wait, launch, text


def boundary():
    release = managed_release()
    result_path = AUDIT/'RESULT.json'
    if not result_path.is_file():
        need(not (AUDIT/'FAILURE.json').is_file(), 'ACTUAL_OUTER_FAILURE_PRESERVE:' + str(AUDIT/'FAILURE.json'))
        raise Pending('WAIT_ACTUAL_MONTH29_A_B_OUTER_RESULT_AND_CLOSED_INODE:' + str(result_path))
    result_ref = pin(result_path)
    result = exact(result_ref)
    start_ref = pin(AUDIT/'START.json')
    start = exact(start_ref)
    outer, launch, observed = phase('02-original-monthly-resume', result['actual_parent_wait'], 'resume')
    reader, _, independent = phase('03-original-monthly-readback', result['original_readback'], 'readback')
    preflight_ref = pin(AUDIT/'01-current-preflight.WAIT.json')
    _, _, preflight = phase('01-current-preflight', preflight_ref, 'preflight')
    native = exact(result['native'], BOARD/'RECOVERY_CANDIDATE.json')
    closed = exact(result['same_inode_release'], AUDIT/'SAME_INODE_RELEASE.json')
    acquired = exact(closed['acquisition'], AUDIT/'ORIGINAL_ACQUISITION.json')
    fiscal = exact(result['fiscal_formal'], FISCAL/'FINAL_READBACK.json')
    watched = exact(pin(FISCAL/'controller_actual_formal_watch_001/RESULT.json'))
    fiscal_release = exact(acquired['previous_same_inode_release'])
    grant_ref = pin(GRANT)
    grant = exact(grant_ref)
    st = B.LOCK.stat()
    inode = {'path':str(B.LOCK),'device':st.st_dev,'inode':st.st_ino}
    argv = launch['argv']
    need(len(argv) == 14 and argv[6:13] == ['--board',BOARD.name,'--grant',str(GRANT),
              '--grant-sha256',grant_ref['sha256'],'--lock-fd'] and int(argv[13]) >= 3,
         'EXACT_ORIGINAL_OUTER_RESUME_ARGUMENTS')
    need(result['status'] == 'MONTH29_2012_ACTUAL_RECOVERED_CANDIDATE_READ_BACK' and zero(result['formal_credit'])
         and native == observed == independent and native == M.receipt(BOARD)
         and native['status'] == 'MONTH29_2012_ALL_TARGETS_CANDIDATE_ONLY' and native['scope'] == SCOPE
         and native['structural_keys'] == STRUCTURE and native['original_fixed_B_samples'] == NUMERIC
         and native['formal_written'] is False and native['official_B_receipt'] is False
         and native['owner_count'] == 13 and zero(native['formal_credit'])
         and start['scope'] == acquired['scope'] == grant['scope'] == SCOPE
         and start['release'] == grant['release'] == release and start['pid'] == acquired['pid']
         and acquired['source'] == 'ACTUAL_COORDINATOR_PRODUCTION_LOCK_ACQUISITION'
         and acquired['board'] == grant['board'] == str(BOARD)
         and acquired['fiscal_formal'] == result['fiscal_formal'] == watched['final']
         and watched['status'] == 'WAVE28_ACTUAL_FORMAL132_RECEIPT_READ_BACK' and watched['totals'] == [132,50920974]
         and fiscal['status'] == 'WAVE28_FISCAL132_READBACK'
         and fiscal['same_inode_release'] == acquired['previous_same_inode_release']
         and fiscal_release['source'] == closed['source'] == 'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE'
         and fiscal_release['acquired'] is fiscal_release['closed'] is closed['closed'] is closed['acquired'] is True
         and all(fiscal_release[k] == v for k,v in inode.items())
         and closed['actual_parent_wait'] == result['actual_parent_wait']
         and closed['lock'] == acquired['lock'] == grant['lock'] == inode
         and grant['actual_coordinator_acquisition'] == closed['acquisition']
         and grant['allow_formal_write'] is False and grant['allow_candidate_B'] is True
         and grant['issuer_chat'] == B.ISSUER and grant['blocks'] == list(B.TAGS)
         and at(start['at']) <= at(acquired['at']) <= at(launch['at']) <= at(outer['at']) <= at(closed['at'])
         <= at(reader['at']) <= at(result['at']), 'EXACT_ORIGINAL_PARENT_RELEASE_AND_READBACK_CUSTODY')
    need(preflight['prefix'] == grant['prefix'] == pin(B.REPORT) and preflight['old_A_actual_exit'] == native['old_real_terminal'],
         'REAL_ADMISSION_OLD_PREFIX_CHANGED')
    return result_ref, result, native, grant_ref, inode


def verify_products(native, grant_ref, prefix):
    old = exact(native['old_real_terminal'])
    need((old['native_exit'], old['supervisor_exit'], old['reason']) == (-15,143,'WORKER_GROUP_RSS_CAP')
         and native['old_real_terminal'] == prefix['ownership']['real_original_A_exit'], 'RETAINED_REAL_FAILED_A_MUST_STAY_FAILED')
    retained = prefix['case']['parts']
    needle = prefix['original_frozen_B']
    sample_map = R.doc(B.SAMPLE_MAP)['parts']
    b_wait = exact(native['actual_B_wait'])
    b_launch = exact(b_wait['launch'])
    b_intent = exact(b_launch['intent'])
    comparison = exact(native['actual_B_report'])
    val = comparison['whole_year']
    need(b_intent['grant'] == grant_ref and b_wait['result'] == native['actual_B_report']
         and comparison['old_real_terminal'] == native['old_real_terminal']
         and comparison['status'] == 'ORIGINAL_B_29_2012_WHOLE_YEAR_PASSED_MULTI_OWNER_CANDIDATE_ONLY'
         and comparison['old_single_owner_refusal'].startswith('FULL_COMMITTED_PART_SET')
         and comparison['official_B_receipt'] is comparison['old_terminals_altered'] is False
         and comparison['structure'] == STRUCTURE and comparison['fixed_samples'] == NUMERIC
         and comparison['tolerance'] == prefix['prefix_B']['tolerance']
         and val['full_keys'] == KEYS and val['numerical_keys'] == SAMPLES
         and val['expected_sample_states'] == val['actual_sample_states'] == needle['states']
         and not val['structural_differences'] and not val['independent_sample_differences']
         and len(val['part_receipts']) == 14 and zero(comparison['formal_credit']), 'EXACT_ACTUAL_MULTI_OWNER_B_PASS_ONLY')
    receipts = {row['part']: row for row in val['part_receipts']}
    owners = comparison['exact_owner_by_part']
    need(set(receipts) == set(owners) == set(retained) | set(B.TAGS) and len(set(x['owner'] for x in owners.values())) == 13
         and set(native['actual_A']) == set(B.TAGS) and comparison['new_A_actual_waits'] ==
            {tag: proof['wait'] for tag,proof in native['actual_A'].items()}, 'EXACT14_BLOCK_OWNERSHIP_NO_DUPLICATION')
    commit_refs = dict(retained)
    for tag, phase in native['actual_A'].items():
        wait = exact(phase['wait'])
        started = exact(wait['launch'])
        intent = exact(started['intent'])
        a = exact(phase['result'])
        need(intent['grant'] == grant_ref and wait['result'] == phase['result'] and a['tag'] == tag
             and a['raw_quote_opens'] == 0 and a['new_keys'] == sample_map[tag]['keys']
             and a['source_plan'] == prefix['case']['plan']
             and a['old_calculation_identity'] == prefix['original_output_calculation_identity']
             and a['input_groups'] == len(prefix['missing_parts'][tag]['windows']), 'EXACT_EACH_TRUE_NEW_A_RECEIPT:' + tag)
        commit_refs[tag] = a['commit']
    seen = set()
    b_reads = {v['path']:v for v in comparison['read_events']}
    need(len(b_reads) == len(comparison['read_events']) and all(r['opens'] == 1 for r in b_reads.values()),
         'EXACT_ORIGINAL_B_ONE_READ_BUDGET')
    for tag, ref in commit_refs.items():
        root = Path(owners[tag]['owner'])
        if tag in retained:
            need(root == B.Original.OUT and owners[tag]['category'] == 'retained', 'EXACT_ORIGINAL_TWO_PREFIX_OWNERS')
        else:
            need(root.is_relative_to(BOARD/tag) and root.name == 'new_output' and owners[tag]['category'] == 'recovered',
                 'EXACT_REAL_BLOCK_OWNER:' + tag)
        commit = exact(ref, root/'baseline'/tag/'commit.json')
        need(commit['part'] == tag and commit['identity'] == prefix['original_output_calculation_identity']
             and commit['keys'] == receipts[tag]['keys'] == owners[tag]['keys'] == sample_map[tag]['keys']
             and commit['key_sha256'] == sample_map[tag]['expected_key_sha256']
             and receipts[tag]['plain_sha256'] == commit['plain_sha256'] and receipts[tag]['states'] == commit['states']
             and owners[tag]['fixed_sample_keys'] == sample_map[tag]['B_sample_keys'], 'EXACT_PART_KEY_HASH_AND_FIXED_ORACLE:' + tag)
        need(b_reads[ref['path']] == ref | {'opens':1,'role':'control'}, 'ACTUAL_B_COMMIT_READ_PIN')
        for item in [*commit['files'].values(), *commit['coordinate_pins']]:
            path = Path(item['path'])
            need(path.is_relative_to(root) and path.resolve() == path and path.stat().st_size == item['bytes']
                 and b_reads[item['path']] == item | {'opens':1,'role':'current_payload'}, 'ACTUAL_B_PHYSICAL_READ_PIN:' + tag)
            seen.add(item['path'])
    return {'commits': commit_refs, 'verified_physical_table_and_sidecar_count': len(seen),
            'old_single_owner_refusal': comparison['old_single_owner_refusal'], 'actual_B_states':val['all_states']}


def evidence():
    source, boundary_data, native, grant, inode = boundary()
    prefix = B.report()
    products = verify_products(native, grant, prefix)
    return {'contract':CONTRACT, 'scope':SCOPE, 'native_custody':source, 'actual_parent_wait':boundary_data['actual_parent_wait'],
            'same_inode_release':boundary_data['same_inode_release'], 'inode':inode,
            'original_readback':boundary_data['original_readback'], 'fiscal_formal':boundary_data['fiscal_formal'],
            'old_A_retained_prefix':pin(B.REPORT), 'old_A_real_failed_terminal':native['old_real_terminal'],
            'native_recovered_A':{tag:v['wait'] for tag,v in native['actual_A'].items()},
            'native_multi_owner_B':native['actual_B_wait'], 'original_B_comparison':native['actual_B_report'],
            'frozen_original_B_expected_ready':prefix['original_B_ready'], 'full_key_sha256':FULL_SHA,
            'sample_key_sha256':SAMPLE_SHA, 'structure':STRUCTURE,'numeric':NUMERIC,'products':products,
            'formal_write':False}
