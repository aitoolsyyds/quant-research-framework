"""One original A92 microbatch, with no writes to a retained owner."""
import json
from pathlib import Path
import shutil

import basis as B

R, need = B.R, B.need


def compute(board, attempt, tag):
    B.audit('A')
    item = B.report()
    originals, parts = B.resolved(item)
    _, controls, _, _, _, policy, selected, _, plan, prepared, provenance = originals
    old_identity = item['original_output_calculation_identity']
    block = item['missing_parts'][tag]
    owners = set(block['native_ids'])
    node = parts[tag]
    out = attempt / 'new_output'
    release = dict(prepared_manifest=prepared, batch_plan=item['case']['plan'],
                   independent_input_acceptance_sha256=selected['input_acceptance']['sha256'],
                   independent_expectations_sha256=selected['expected_ready']['sha256'])
    wave_ref = policy['code']['wave']
    wave = controls.module('_recovery_29_original_wave', Path(wave_ref['path']), wave_ref)
    _, adapter, _ = wave.components()
    _, runner = adapter.common()
    need(runner.LAUNCHER_SHA == policy['code']['launcher']['sha256']
         and runner.RUNTIME_SHA == policy['code']['runtime']['sha256']
         and runner.AXIS_CODE_SHA == policy['code']['axis']['sha256']
         and runner.VERIFIER_SHA == policy['code']['guard']['sha256']
         and runner.RSS_CAP == R.CAP == 2 << 30 and runner.OWNED_OUTPUT_CAP == 64 << 20,
         'A92_PINNED_NATIVE_EXECUTION_VERSIONS_AND_CAP')
    need(shutil.disk_usage(attempt).free >= runner.CAP['disk'] + runner.OWNED_OUTPUT_CAP,
         'ORIGINAL_COMPUTE_DISK_RESERVE')
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)
    caps = runner.native_endpoints(plan['exact_scope'])
    windows = {(r['path'], r['cache_rg']): r['sha256'] for r in block['windows']}
    need(len(windows) == len(block['windows']) and len(owners) == len(node['native_ids'])
         and all(caps[r['native']] == r['last_day_cap'] and r['native'] in owners for r in block['windows']),
         'ORIGINAL_EXACT_BLOCK_READ_WINDOWS')
    R.ALLOW_BODY.update(Path(p) for p, _ in windows)
    R.ALLOW_BODY.update(Path(ref['path']) for ref in provenance['calendar_and_ff_reference_pins'].values())
    template = B.Original.load(B.Original.SOURCE54/'compute.py', '_recovery_29_original_dispatch_builder')
    R.HERE = B.HERE
    template.TAGS = (tag,)
    dispatch, dispatch_ref = template.candidate_dispatch(runner, policy['code']['launcher'], old_identity, attempt)
    gc_code = R.checked(provenance['runtime_code_release'])
    life_ref, = [ref for ref in gc_code['pins'] if Path(ref['path']).name == 'lifecycle.py']
    lifecycle = controls.module('_recovery_29_original_lifecycle', Path(life_ref['path']), life_ref)
    events = []
    life = lifecycle.install(runner, events)

    def persist(path, raw):
        need(path.is_relative_to(out) and len(raw) + 4096 <= runner.local_room(out), 'EXACT_BLOCK_OUTPUT_CAP')
        return runner.publish(path, raw)

    runner.persist = persist
    dispatch.__globals__['persist'] = persist
    inputs = runner.Inputs()
    inputs.register({runner.A73 / 'prepare_bucket.py': runner.PREPARE_SHA})
    prepared_paths, progress = set(), {'stage': 'bind_one_missing_block'}
    with runner.exclusive(out):
        trace, totals = runner.observe_io(inputs, out, True, prepared_paths)
        with runner.ExitStack() as stack, runner.record_run_failure(out, 'baseline', True, trace, progress, inputs, totals):
            _, config, policy_blob, _, _, schema = runner.frozen_context(inputs)
            engine = runner.calculation_engine(inputs, 'REAL')
            need(set(engine.catalog) == set(plan['exact_scope']['source_ids']), 'SAME_FROZEN_FORMULA_CATALOG')
            cache, sessions, refs, geo, ns, parent = runner.real_packet(
                inputs, release, plan['exact_scope'], config, policy_blob, schema, engine, prepared_paths)
            stack.callback(runner.close_cache, cache)
            progress['cache'] = cache
            cached_native = cache.native

            def native(owner, cap):
                need(owner in owners and cap == caps[owner], 'ONLY_MISSING_BLOCK_NATIVE_WINDOW')
                return cached_native(owner, cap)

            cache.native = native
            note = dispatch(out, 'baseline', inputs, engine, plan, cache, sessions, refs, geo, ns, parent, progress)
    observed = {(r['path'], r['cache_rg']): r['logical_hash'] for r in note['owned_native_events']}
    need(observed == windows and len(observed) == len(note['owned_native_events'])
         and note['original_quote_opens'] == 0 and note['identity'] == old_identity
         and note['counts']['new_keys'] == block['keys'] and note['counts'].get('skipped_existing_keys', 0) == 0
         and note['counts']['engine_native_calls'] == len(owners) == len(events)
         and all(e['completed'] for e in events) and note['peak_rss_bytes'] < R.CAP
         and {p.name for p in (out/'baseline').iterdir()} == {tag}, 'ACTUAL_NATIVE_BLOCK_WINDOW_OR_KEY_CONTRACT')
    commit = R.pin(out/'baseline'/tag/'commit.json')
    physical = R.checked(commit)
    need(physical['keys'] == block['keys'] and physical['key_sha256'] == block['expected_key_sha256']
         and physical['identity'] == old_identity, 'ORIGINAL_BLOCK_COMMIT_FINGERPRINT')
    result = {'status': 'ORIGINAL_A92_MISSING_BLOCK_COMPUTED_CANDIDATE_ONLY', 'scope': B.Original.SCOPE, 'tag': tag,
              'pid': note['pid'], 'source_plan': item['case']['plan'], 'prepared_manifest': prepared,
              'old_calculation_identity': old_identity, 'commit': commit, 'dispatch': dispatch_ref,
              'input_groups': len(observed), 'native_count': len(owners), 'states': physical['states'],
              'invocation': R.pin(out/f'invocation_baseline_{note["pid"]}.json'),
              'lifecycle': life, 'lifecycle_events': events, 'new_keys': block['keys'],
              'raw_quote_opens': 0, 'formal_credit': 0, 'licensed_group_roles': list(R.READ_BODY),
              'original_control_bytes': totals['control']}
    R.record(attempt/'RESULT.json', result)
    print(json.dumps({'tag': tag, 'new_keys': result['new_keys'], 'candidate_credit': 0}))
