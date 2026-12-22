"""Exact2024 owner wait -> original private V6 fullcheck; no post or final ROOT adoption."""
from pathlib import Path
from types import FunctionType
import importlib.util, json, sys, os, fcntl, time
H = Path(__file__).absolute().parent
G = H.parent
OWNER = G / 'cross26_2024_segmented_candidate_v1'
sys.path.insert(0, str(OWNER))
import binding as B
s = importlib.util.spec_from_file_location('_existing2024_runner', OWNER / 'runner.py')
R = importlib.util.module_from_spec(s)
s.loader.exec_module(R)
sys.path.insert(0, str(G.parent / '本地自动流水线_2026-12-03/scheduler_v2'))
from processes import process_identity
pin, doc, need, checked = (B.pin, B.doc, B.need, B.checked)

def verify_release():
    for r in doc(pin(H / 'RELEASE.json'))['pins']:
        checked(r)
    B.verify_release()

def owner_contract(b, started, selection, q, observed):
    need(started['pid'] == b['owner']['pid'] and started['identity'] == b['owner']['identity'] and (started['selection'] == b['selection']), 'ACTUAL_NEW_CONTINUATION_OWNER')
    need(b['candidate_release'] == pin(OWNER / 'RELEASE.json') and selection['candidate_release'] == b['candidate_release'] and (selection['scope'] == q['scope'] == B.SCOPE) and (selection['scope_queue'] == b['scope_queue'] == pin(OWNER / 'plans/QUEUE.json')), 'EXACT_CONTINUATION_RELEASE_SELECTION_QUEUE')
    need(selection['allowed_segments'] == [j['id'] for j in q['jobs']] and len(q['jobs']) == 16, 'FULL16_SELECTION')
    need(set(started) == {'pid', 'identity', 'selection', 'runtime_argv', 'recovery_program', 'prior_first_segment'}, 'ACTUAL_SIX_FIELD_START_SCHEMA')
    need(started['recovery_program'] == b['recovery_program'] and started['prior_first_segment'] == b['first_completed'] and (started['runtime_argv'] == b['actual_runtime_argv']), 'ACTUAL_CONTINUATION_SOURCE_FIRST_SEGMENT_AND_ARGV')
    argv = started['runtime_argv']
    cwd = Path(b['actual_cwd'])
    need(cwd == G.parents[1] and argv[0] == b['runtime_argv0'] and (argv[1:3] == ['-B', '-u']) and ((cwd / argv[3]).resolve() == Path(b['recovery_program']['path'])) and (argv[4] == q['scope'].split('.')[-1]) and (argv[5] == str(OWNER / 'ROOT_FULL_SELECTION_REF.json')) and (len(argv) == 6), 'EXACT_RELATIVE_SCRIPT_CWD_AND_FULL_SELECTION_ARGV')
    need(observed['status'] == 'ACTUAL_PROCESS_PS_CWD_IDENTITY_OBSERVATION_NOT_NATIVE_LAUNCH_RECEIPT' and observed['identity'] == b['owner']['identity'] and (observed['cwd'] == str(cwd)), 'OBSERVED_ACTUAL_OWNER_NOT_FAKE_ROOT_LAUNCH')
    need(doc(pin(OWNER / 'ROOT_FULL_SELECTION_REF.json')) == b['selection'] and Path(b['started']['path']).parent.parent == OWNER / 'attempts', 'EXACT_ATTEMPT_AND_ROOT_REF')
    adoption = doc(b['first_adoption'])
    need(adoption['status'] == 'ROOT_FIRST_SEGMENT_RECHECK_ADOPTED_NOT_FULL_SCOPE' and adoption['year'] == argv[4], 'ROOT_ADOPTED_FIRST_RECHECK')
    first = doc(b['first_completed'])
    need(adoption['checked'] == b['first_checked'] and doc(b['first_checked'])['validated_group'] == first['validated_group'], 'ROOT_ADOPTION_EXACT_RECHECK_GROUP')
    B.validated_job(q, q['jobs'][0], first['validated_group'])
    R.selection(selection)

def preflight():
    verify_release()
    b = doc(pin(H / 'OWNER_BINDING.json'))
    started = doc(b['started'])
    selection = doc(b['selection'])
    q = doc(b['scope_queue'])
    owner_contract(b, started, selection, q, doc(b['root_dispatch']))
    return (b, started, selection, q)

def full_terminal(terminal, q, groups):
    need(terminal['scope'] == B.SCOPE and terminal['validated_groups'] == groups and (terminal['whole_scope_collected'] is False) and (terminal['monolithic_compute_success_claimed'] is False) and (terminal['formal_credit'] == 0), 'ACTUAL_FULL16_TERMINAL_NO_MONOLITHIC_ZERO')

def run():
    b, started, selection, q = preflight()
    attempt = Path(b['started']['path']).parent
    with (H / 'handoff.lock').open('x') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        B.C.save(H / 'WAITING.json', dict(pid=os.getpid(), identity=process_identity(os.getpid()), binding=pin(H / 'OWNER_BINDING.json'), owner_native_zero_not_claimed=True))
        while True:
            actual = process_identity(88895)
            if actual is None:
                break
            need(list(actual) == b['owner']['identity'], 'OWNER_PID_REUSED')
            time.sleep(15)
        need(not (attempt / 'FAILED.json').exists(), 'OWNER_FAILURE_PRESERVED')
        groups = []
        offsets = []
        keys = 0
        cases = 0
        files = []
        for job in q['jobs']:
            item = doc(pin(Path(job['directory']) / 'COMPLETED.json'))['validated_group']
            proof = B.validated_job(q, job, item)
            groups.append(item)
            offsets += proof['offsets']
            keys += proof['keys']
            cases += doc(proof['partial_check'])['independent_samples']
            files += proof['pairs']
            native = OWNER / 'native' / (q['scope'] + '.segment.' + job['id'])
            need(Path(proof['launch']['path']) == native / 'compute.launch.json' and Path(proof['exit']['path']) == native / 'compute.exit.json' and (doc(proof['segment_execution_binding'])['segment_plan'] == job['plan']), 'EXACT_ORIGINAL2024_JOB_OWNER_AND_PLAN')
        full_terminal(doc(pin(attempt / 'TERMINAL.json')), q, groups)
        need(sorted(offsets) == q['full_offsets'] and len(offsets) == len(set(offsets)) and (keys == q['keys'] == 257842) and (cases == q['sample_count'] == 312), 'FULL_OFFSET_KEY_GOLD_UNION')
        B.E.full_scope_output_budget(doc(q['request']), files)
        for r in files:
            checked(r)
        dispatchref = B.full_collect_plan(b['scope_queue'], H / 'fullcheck_plan')
        dispatch = doc(dispatchref)
        task = q['scope'] + '.composite.fullcheck'
        need(not (H / 'native' / task).exists(), 'NO_FULLCHECK_RETRY')
        supfn = B.C.supervisor_factory
        supfn = FunctionType(supfn.__code__, supfn.__globals__ | dict(H=H), supfn.__name__, supfn.__defaults__, supfn.__closure__)
        sup = supfn(G / 'fiscal_partial_recovery/supervise.py')
        sup.EXACT_ARGV = dispatch['argv']
        for k in ['OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS', 'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS', 'ARROW_NUM_THREADS']:
            os.environ[k] = '2'
        sup.phase(task, 'check')
        native = H / 'native' / task
        e = doc(pin(native / 'check.exit.json'))
        l = doc(pin(native / 'check.launch.json'))
        collection = pin(Path(dispatch['argv'][-1]) / 'COMPOSITE_COLLECTION.json')
        result = doc(collection)
        check = doc(result['full_check'])
        need(e['native_exit'] == 0 and e['source'] == 'OWN_SUBPROCESS_WAIT' and (e['reason'] is None) and (e['pid'] == l['pid'] == result['metadata_merge_pid']) and (e['identity'] == l['identity']) and (l['argv'] == dispatch['argv']) and (l['rss_cap'] == 1 << 30) and (e['peak_sampled_rss'] <= 1 << 30) and (check['full_keys'] == keys) and (check['independent_samples'] == cases) and (check['complete'] is True) and (check['differences'] == 0), 'ACTUAL_PRIVATE2024_FULLCHECK_NATIVE_ZERO')
        B.C.save(H / 'TERMINAL.json', dict(status='ORIGINAL2024_PRIVATE_FULLCHECK_NATIVE0_WAIT_ROOT_NO_POST', collection=collection, collect_dispatch=dispatchref, collect_plan=dispatch['collect_plan'], collect_launch=pin(native / 'check.launch.json'), collect_exit=pin(native / 'check.exit.json'), candidate_release=pin(OWNER / 'RELEASE.json'), root_final_adoption_written=False, formal_posted=False, formal_credit=0))
if __name__ == '__main__':
    need(sys.argv[1:] in [['preflight'], ['run']], 'EXPLICIT_PREFLIGHT_OR_RUN_ONLY')
    if sys.argv[1] == 'preflight':
        _, _, _, q = preflight()
        print(json.dumps(dict(status='EXACT2024_OWNER_FULL16_HANDOFF_STATIC_READY_NOT_COLLECTED', keys=q['keys'], samples=q['sample_count'], owner=88895, formal_credit=0)))
    else:
        run()
