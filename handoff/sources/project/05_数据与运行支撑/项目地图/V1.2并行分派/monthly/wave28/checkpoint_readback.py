"""Verify retained output with the original A92 guard without starting a producer."""
from ast import parse
from collections import Counter
from hashlib import sha256
from pathlib import Path
import json
import resource
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, HIST, checked, guard, load, need, pin, read, seal

V71_NAME = 'A_月度61无损存储校准_v71'
MEMBERS = {
    'codec.py':'27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1',
    'pilot_v1/format_contract.json':'1fda692c86ed72441966f09637c9e0f7bed0001bad634ba4918e7b0252031d64',
}


def scope_document(path):
    return read(path),pin(path)


def verify_scope(record, destination, allowed, binary_reads):
    sid = record['scope']
    output = Path(record['historical_root'])
    old = HIST/'month61_remaining_native'
    need(output==old/'runs'/sid,'ONLY_LISTED_RETAINED_OUTPUT')
    node, node_ref = scope_document(old/(sid+'.native_plan.json'))
    policy = read(checked(node['execution_scope']))
    inventory = read(checked(policy['inventory']))
    bucket,year = map(int,sid.split('.')[1:])
    row, = [z for z in inventory['rows'] if (z['bucket'],z['year'])==(bucket,year)]
    chooser = policy['annual'][sid]
    expected = read(checked(chooser['expected_ready']))['years'][str(year)]
    scope,scope_ref = scope_document(output/'scope.json')
    binding,bind_ref = scope_document(output/'compute_binding.json')
    plan_ref, = record['plans']
    plan = read(checked(plan_ref))
    need(scope['task_id']==sid and scope['task_identity']==node['identity']
         and scope['axis']==row['full_key_sha256']==plan['exact_scope']['canonical_keys_sha256']
         and scope['prepared']==binding['prepared_manifest'] and scope['adoption']==binding['adoption']==node['execution_scope']
         and scope['expectation']==chooser['expected_ready']==binding['expected_ready'] and binding['plan']==plan_ref
         and scope['effects'] is False and binding['effects'] is False
         and row['overlay_keys']==0 and row['keys']==expected['full_keys']==record['full_expected_keys']
         and row['source_expectation_keys']==expected['sample_keys']==1464,'ORIGINAL_YEAR_AND_EXPECTATION_PROVENANCE')
    manifest = read(checked(binding['prepared_manifest']))
    complete = read(checked(manifest['input_complete']))
    index_ref, = [v for v in complete['controls'] if Path(v['path']).name=='native_index.json']
    index = read(checked(index_ref))

    launcher = checked(policy['code']['launcher'])
    v71 = launcher.parent.parent/V71_NAME
    for name, digest in MEMBERS.items():
        need(pin(v71/name)['sha256']==digest,'FROZEN_CODEC_OR_GEOMETRY_DRIFT')
    codec = load('_frozen_checkpoint_codec',v71/'codec.py')
    geo = read(v71/'pilot_v1/format_contract.json')
    src = launcher.read_text()
    fn, = [f for f in parse(src).body if getattr(f,'name',None)=='prepared_namespace']
    environment = {'need':need,'OVERLAY_IDS':{641563,641950}}
    import ast
    exec(compile(ast.Module(body=[fn],type_ignores=[]),str(launcher),'exec'),environment)
    ns = environment['prepared_namespace'](plan['exact_scope'],index,geo)
    need(not ns['overlay_ids'],'BASE_ONLY_PREFIX')
    guard_path = launcher.with_name('commit_guard.py')
    guard_ref = pin(guard_path)
    runtime_ref = pin(launcher.with_name('runtime_config.json'))
    native = load('_frozen_a92_checkpoint_commit_guard',guard_path)
    declared = read(checked(runtime_ref))['peak_process_rss_cap_bytes']
    expected_parts = {f'{label}_{v["sequence"]:02d}':(label,v)
                      for label,group in plan['phase_keys'].items() for v in group['microbatches']}
    parts = record['matched_parts']
    need(list(sorted(parts))==list(sorted(expected_parts))[:len(parts)]
         and set(record['missing_parts'])==set(expected_parts)-parts.keys(),'NOT_AN_ORDERED_COMMITTED_PREFIX')
    commits = {part:read(checked(wrapper['commit'])) for part,wrapper in parts.items()}
    ids = {v['identity'] for v in commits.values()}
    need(len(ids)==1 and {v['commit_verifier_sha256'] for v in commits.values()}=={guard_ref['sha256']}
         and {v['checkpoint_launcher_sha256'] for v in commits.values()}=={policy['code']['launcher']['sha256']}
         and {v['checkpoint_runtime_config_sha256'] for v in commits.values()}=={runtime_ref['sha256']},
         'CHECKPOINT_CALCULATION_OR_VERSION_DRIFT')
    exact_payloads = {}
    for tag, commit in commits.items():
        for ref in [*commit['files'].values(),*commit['coordinate_pins']]:
            p = Path(ref['path'])
            need(p.is_relative_to(output) and p.resolve()==p
                 and (p.is_relative_to(output/'baseline'/tag) or p.parent==output/'native_coordinates'),
                 'CHECKPOINT_FILE_OUTSIDE_EXACT_SCOPE')
            need(exact_payloads.setdefault(str(p),ref)==ref,'CHECKPOINT_FILE_REFERENCE_CONFLICT')
    allowed.update(exact_payloads)
    initial = len(binary_reads)
    tester = native.CommitVerifier(codec,geo,guard_ref['sha256'],policy['code']['launcher']['sha256'],
        runtime_ref['sha256'],'REAL',next(iter(ids)),lambda:resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        declared,ns['overlay_ids'])
    states = Counter()
    for tag in sorted(parts):
        label,node_part = expected_parts[tag]
        result = tester.verify(output/'baseline'/tag,label,node_part)
        need(result==commits[tag] and result['keys']==parts[tag]['keys'],'NATIVE_COMMIT_RESULT_DRIFT')
        states.update(result['states'])
    need(set(tester.paths)==set(binary_reads[initial:])==set(exact_payloads) and len(tester.paths)==len(binary_reads)-initial,
         'ORIGINAL_VERIFIER_OUTSIDE_EXPECTED_BODIES')
    passed = sum(states.values())
    need(passed==record['matched_structural_keys'],'EXACT_REUSE_COUNT')

    stamp, stamp_ref = scope_document(output/'producer_attempts/001/started.json')
    old_state = old/'native_state/attempts'/sid
    cp = load('_frozen_month61_prior_attempt_guard',checked(policy['code']['checkpoint']))
    need(stamp['scope']==scope_ref and stamp['task_identity']==scope['task_identity'],'PRIOR_NATIVE_SCOPE_STAMP')
    evidence = cp.prior_native({'directory':old_state/'compute-002'},stamp)
    native_exit = old_state/'compute-001/exit.json'
    real_terminal = read(native_exit) if native_exit.is_file() else None
    proc = subprocess.run(['ps','-ww','-p',f"{stamp['group']},{stamp['pid']}",'-o','pid=,ppid=,stat=,command='],
                          capture_output=True,text=True)
    gc = read(HIST/'month61_gc_execution_v1/nodes'/f'{sid}.json')
    need((gc['mode'],gc['attempt'],gc['retained_keys'])==('fresh',1,0),'CHECKPOINT_ROUTE_ALREADY_CHANGED')
    copy = destination/(sid+'-isolated-copy')
    copy.mkdir()
    (copy/'scope.json').write_bytes((output/'scope.json').read_bytes())
    isolated = dict(scope,task_identity=sha256((str(copy)+sid).encode()).hexdigest())
    try:
        cp.init(copy,isolated,{'identity':isolated['task_identity'],'task':sid,'mode':'checkpoint','index':2})
    except ValueError as error:
        need(str(error)=='CHECKPOINT_SCOPE_VERSION_OR_INPUT_DRIFT','WRONG_NATIVE_COPY_REFUSAL '+str(error))
        refusal = str(error)
    else:
        raise AssertionError('ORIGINAL_SCOPE_PIN_ACCEPTED_AN_UNRELATED_COPY')
    need([p.name for p in copy.iterdir()]==['scope.json'] and pin(output/'scope.json')==scope_ref,'ORIGINAL_SCOPE_CHANGED')
    remaining = {tag:expected_parts[tag][1]['keys'] for tag in record['missing_parts']}
    need(passed+sum(remaining.values())==row['keys'],'INCOMPLETE_PREFIX_COUNT_DRIFT')
    return {'scope':sid,'status':'ORIGINAL_A92_PREFIX_FULL_WIRE_VERIFIED',
        'full_frozen_keys':row['keys'],'original_committed_prefix_keys':passed,'remaining_keys':sum(remaining.values()),
        'parts':{k:v['commit'] for k,v in parts.items()},'remaining_parts':remaining,'state_counts':dict(states),
        'source_readset':row['source_readset'],'frozen_expected_ready':chooser['expected_ready'],'scope_ref':scope_ref,
        'plan':plan_ref,'compute_binding':bind_ref,'prep_index':index_ref,'old_node':node_ref,
        'original_checkpoint_guard':policy['code']['checkpoint'],'original_commit_verifier':guard_ref,
        'original_producer_rss_cap':declared,'wire_verified_files':list(exact_payloads.values()),
        'wire_body_read_bytes':tester.owned_bytes,'native_attempt_stamp':stamp_ref,
        'original_attempt_proof':evidence,'original_native_exit':pin(native_exit) if real_terminal else None,
        'original_native_exit_code':real_terminal['native_exit'] if real_terminal else None,
        'original_native_exit_reason':real_terminal['reason'] if real_terminal else None,
        'process_readback':proc.stdout.splitlines(),'original_route':{'mode':'fresh','attempt':1,'retained_keys':0},
        'tested_native_copy_refusal':refusal,'isolated_copy_controls':pin(copy/'scope.json'),
        'independent_B_completion':False,'formal_credit_delta':0,'real_checkpoint_resume_supported_by_current_launcher':False}


def main():
    label, = sys.argv[1:]
    root = (HERE/label).resolve()
    need(root.parent==HERE,'NEW_ISOLATED_CHECKPOINT_EVIDENCE_FOLDER')
    allowed, binary_reads = {},[]
    sys.addaudithook(guard(allowed,binary_reads))
    root.mkdir()
    archive_ref = pin(HERE/'WHOLE_HORIZON_RETAINED_SCAN.json')
    archive = read(checked(archive_ref))
    targets = {'month61.36.2014','month61.41.2012'}
    rows = [r for r in archive['other_retained_partial_controls'] if r['scope'] in targets]
    need({r['scope'] for r in rows}==targets,'CURRENT_RETAINED_RANGES_CHANGED')
    checks = [verify_scope(r,root,allowed,binary_reads) for r in rows]
    ref = seal(root/'CHECKPOINT_READBACK.json',{'status':'PASS_READ_ONLY_ORIGINAL_WIRE_AND_COPY_REFUSAL',
        'actual_scope_register':archive_ref,'checkpoint_cases':checks,'production_started':False,
        'production_lock_opened':False,'any_historical_path_written':False,'raw_market_payload_opened':False})
    print(json.dumps(ref,ensure_ascii=False))


if __name__=='__main__':
    main()
