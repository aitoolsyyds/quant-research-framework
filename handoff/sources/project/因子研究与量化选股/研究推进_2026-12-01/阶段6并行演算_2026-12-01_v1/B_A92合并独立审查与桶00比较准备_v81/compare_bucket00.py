"""Bucket 00 version and input bindings for the frozen annual comparison."""
import ast
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

H = Path(__file__).resolve().parent
N = H.parent
CTL = N.parents[1] / '中控/新中控接手_2026-12-01'
A84 = N / 'A_MONTH61预检与全价量缓存接入_v84'
A86 = N / 'A_MONTH61输入状态守卫与批次调度_v86'
A89 = N / 'A_MONTH61空历史单位修复_v89'
A92 = N / 'A_MONTH61通用富缓存与空历史修复_v92'
A93 = N / 'A_MONTH61桶00三年实际核算_v93'
B76 = N / 'B_A87逐年独立比较准备_v76'
B80 = N / 'B_桶00三年独立预期_v80'
D75 = N / 'D_其余63桶价量共享缓存准备_v74/bucket_00_input_v1'
YEARS = (2010, 2015, 2025)
READY_SHA = 'dd723da610255d145bbe22e7d37373351e534938bb3f756f5bae3e07600649f8'
INPUT_SHA = '9531705a85f35e27226cf7b2945627713b28a9c2d174c736a9518bf7c69bfdec'
A92_MAN = 'b66e1b4c357034adbff0b8682d250e944748f03451f6149e47bb6255bb4c0887'
B80_MAN = '214a9754231358a92abe1dbf31ae7d53bdecd4cf0242130611a4b3c98a2ba1c0'
B76_MAN = '4d09f9ee4b0638c03dd68b281447cba82d11eaf068803cdcdb88f70adc3e9ad4'
RELEASE_INDEX = 'd4427b8b25c8895542ec00690d26b6623b96d584b4575933fbdb56cde9319173'


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def read(path, hs):
    data = path.read_bytes()
    need(digest(data) == hs, f'FROZEN_PIN:{path}')
    return data


def patched(env, path, body, functions):
    """Change only the reviewed bucket discriminator, oracle counts and receipt label."""
    tree = ast.parse(body)
    for name, constants in functions.items():
        node, = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == name]
        for before, after in constants.items():
            hits = [n for n in ast.walk(node) if isinstance(n, ast.Constant) and type(n.value) is type(before) and n.value == before]
            expected = 2 if before == "PASS_A87_RELEASED_ANNUAL_RESULTS" else 1
            need(len(hits) == expected, f"UNCHANGED_FROZEN_PATCH_SITE:{name}:{before}")
            for hit in hits:
                hit.value = after
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec'), env)


def load_annual():
    manifest = read(B76/'delivery_manifest.json', B76_MAN)
    p = B76/'annual_compare.py'
    ref, = [f for f in json.loads(manifest)['files'] if f['relative_path'] == p.name]
    data = read(p, ref['sha256'])
    need(len(data) == ref['bytes'], 'B76_SOURCE_BYTES')
    v = ModuleType('_b81_b76_annual'); v.__file__ = str(p)
    exec(compile(data, str(p), 'exec'), vars(v))
    patched(vars(v), p, data, {
        'check_product': {8: 0},
        'load_expectations': {45450: 51281, 20008: 4392},
        'compare_released': {'B75_expected_ready_sha256': 'B80_expected_ready_sha256',
                              'PASS_A87_RELEASED_ANNUAL_RESULTS': 'PASS_A93_BUCKET00_ANNUAL_RESULTS'},
    })
    v.YEARS, v.B75, v.B75_READY = YEARS, B80, READY_SHA
    original = v.load_b72

    def bootstrap():
        x, ax, count = original()
        p = Path(x.__file__)
        source = (v.B72/'delivery_manifest.json').read_bytes()
        need(digest(source) == v.B72_MANIFEST, 'B72_REUSE_MANIFEST_PIN')
        ref = v.listed(json.loads(source), v.B72)[p.name]
        data = read(p, ref['sha256'])
        need(len(data) == ref['bytes'], 'B72_AUDIT_SOURCE_BYTES')
        patched(vars(x), p, data, {'audit_batch': {8: 0}})
        x.prepared_geometry = lambda c: geometry(x, c)
        return x, ax, count + len(source) + len(data)

    old_product = v.approved_product

    def approved_product(c, item, record, summary, year):
        root = A93/f'year_{year}'
        need(item['manifest']['path'] == str(root/'delivery_manifest.json') and
             item['production_result']['path'] == str(root/'production_result.json'), 'ONLY_EXACT_A93_YEAR_ENVELOPE')
        product, bound = old_product(c, item, record, summary, year)
        need(product['bucket'] == 0, 'A93_BUCKET00_ONLY')
        return product, bound

    v.load_b72 = bootstrap
    v.source_controls = lambda c, ax: source_controls(v, c, ax)
    v.approved_product = approved_product
    return v, len(data) + len(manifest)


def metadata(c):
    manifest = c.json(D75/'INPUT_DATA_MANIFEST.json', INPUT_SHA)
    complete = c.json(D75/'INPUT_COMPLETE.json', manifest['input_complete'])
    ref, = [p for p in complete['controls'] if Path(p['path']).name == 'native_index.json']
    idx = c.json(D75/'native_index.json', ref)
    need(manifest['bucket'] == complete['bucket'] == 0 and
         manifest['run_id'] == complete['run_id'] == idx['run_id'] and
         manifest['schema'] == 'A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1' and
         complete['native_coverage_unresolved'] == idx['native_coverage_unresolved'] == [] and
         manifest['status'] == complete['status'] == 'D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA' and
         idx['blocking_input_issues'] is False and
         all(type(idx[k]) is int and idx[k] == 0 for k in ('base_clock_inconsistency_rows', 'duplicate_native_date_rows')),
         'EXACT_D75_BUCKET00_CLEAN_METADATA')
    return manifest, complete, idx


def geometry(x, c):
    g, _ = x.canonical_geometry(c)
    _, _, idx = metadata(c)
    groups = idx['source_carriers']
    need(set(groups) == {f'1:{i}' for i in range(12)}, 'D75_TWELVE_BASE_CARRIERS_ONLY')
    ranges = [[groups[f'1:{i}'][k] for k in ('start', 'rows')] for i in range(12)]
    need(ranges[0][0] == 0 and all(n > 0 for _, n in ranges) and
         all(a+n == b for (a,n), (b,_) in zip(ranges, ranges[1:])), 'D75_CONTIGUOUS_BASE_CARRIER_AXIS')
    g['carrier_ranges'] = {'1': ranges, '2': [[0,1]]}
    return g


def source_controls(v, c, ax):
    a84 = v.listed(c.json(A84/'delivery_manifest.json', v.A84_MANIFEST), A84)
    a92 = v.listed(c.json(A92/'delivery_manifest.json', A92_MAN), A92)
    for name in ('batch_axis.py', 'commit_guard.py', 'runtime_config.json', 'thinrunner.py'):
        c.get(A92/name, a92[name])
    release_index = c.json(CTL/'A93桶00三年实际演算放行索引_v1.json', RELEASE_INDEX)
    need(release_index['status'] == 'THREE_BUCKET00_FORMAL_YEARS_RELEASED' and
         release_index['expected_ready_sha256'] == READY_SHA and release_index['labels_ic_effects'] is False and
         [r['year'] for r in release_index['readsets']] == list(YEARS), 'EXACT_A93_PRODUCTION_INDEX_METADATA_ONLY')
    b80 = v.listed(c.json(B80/'delivery_manifest.json', B80_MAN), B80)
    ready = c.json(B80/'EXPECTED_READY.json', READY_SHA)
    refs = v.listed(ready, B80)
    need(ready['bucket'] == 0 and ready['status'] == 'B80_EXPECTED_READY_BEFORE_BUCKET00_PRODUCTION' and
         ready['D75_manifest_sha256'] == INPUT_SHA and ready['production_output_opens'] == 0 and
         ready['independent_oracle_no_replacement'] is True and all(b80[n] == p for n, p in refs.items()),
         'EXACT_UNCHANGED_B80_ORACLE')
    selection = c.json(B80/'prespecified_scope.json', refs['prespecified_scope.json'])
    _, complete, idx = metadata(c)
    units = {}
    for name, hs in (('supply_a89.py', 'd7ca7c5972b3a8fa95a07a76232c006be14ecb91878dceb1c4fe158eb26258dc'),
                     ('scoped_a89.py', 'fc4bf46ccd65c524e96ece742b66bf0f1576505af63f18ec1404a520d7080464')):
        path = A89/name
        body = c.get(path, hs)
        units[name] = dict(path=str(path), bytes=len(body), sha256=hs)
    builds = dict(commit_schema_version='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
                  commit_verifier_sha256=a92['commit_guard.py']['sha256'], checkpoint_launcher_sha256=a92['thinrunner.py']['sha256'],
                  checkpoint_runtime_config_sha256=a92['runtime_config.json']['sha256'])
    summaries = {}; records = {}
    for rr in release_index['readsets']:
        year = rr['year']; y = str(year)
        release_path = CTL/f'A93桶00_{year}正式演算放行_v1.json'
        need(rr['path'] == str(release_path), 'EXACT_A93_PRODUCTION_RELEASE_PATH')
        r = c.json(release_path, rr['sha256'])
        release_ref = dict(path=str(release_path), bytes=release_path.stat().st_size, sha256=rr['sha256'])
        plan_path = A84/f'bucket00_{year}_plan.json'
        plan_ref = r['batch_plan']
        need(plan_ref['path'] == str(plan_path) and all(plan_ref[k] == a84[plan_path.name][k] for k in ('bytes','sha256')),
             'EXACT_A84_BUCKET00_PLAN')
        plan = c.json(plan_path, plan_ref); scope = plan['exact_scope']
        need(r['status'] == 'A93_BUCKET00_REAL_MONTH61_VALUES_RELEASED' and r['year'] == scope['year'] == year and
             r['bucket'] == scope['bucket'] == 0 and r['run_path'] == str(A92/f'run_bucket00_{year}_a92') and
             r['prepared_manifest']['path'] == str(D75/'INPUT_DATA_MANIFEST.json') and r['prepared_manifest']['sha256'] == INPUT_SHA and
             r['released_phases'] == ['baseline'] and r.get('unavailable_ordinary_overlay_ids', []) == [] and
             r['real_factor_execution_released'] is True and r['stop_before_efficacy'] is True and r['efficacy_started'] is False and
             r['empty_history_unit_members'] == units and r['independent_expectations_sha256'] == READY_SHA and
             r['independent_expectations_path'] == str(B80/'EXPECTED_READY.json') and
             r['launcher_sha256'] == builds['checkpoint_launcher_sha256'] and r['verifier_sha256'] == builds['commit_verifier_sha256'] and
             r['runtime_config_sha256'] == builds['checkpoint_runtime_config_sha256'] and
             r['checkpoint_schema_version'] == builds['commit_schema_version'] and r['batch_axis_code_sha256'] == a92['batch_axis.py']['sha256'],
             'A93_YEAR_A92_D75_B80_BINDING')
        b, s = ready['years'][y], selection['years'][y]
        need(scope['source_ids'] == selection['sources'], 'FROZEN_61_SOURCES')
        rows = ax.key_array(scope['membership'], scope['source_ids']); full = set(rows)
        sample = set(map(tuple, s['sample']))
        need(len(rows) == len(full) == r['expected_keys'] == rr['keys'] == b['full_keys'] == s['full_keys'] and
             digest(canonical(rows)) == r['batch_key_sha256'] == scope['canonical_keys_sha256'] == b['full_key_sha256'] == s['full_key_sha256'] and
             len(sample) == len(s['sample']) == b['sample_keys'] == r['independent_numeric_samples'] == 1464 and sample <= full and
             digest(canonical(sorted(sample))) == b['sample_key_sha256'] == s['sample_key_sha256'] and sum(b['states'].values()) == 1464,
             'EXACT_SCOPE_AND_B80_SAMPLE')
        universe = set(scope['native_ids'])
        need(universe == {n for ns in scope['membership'].values() for n in ns} and not universe & {641563,641950} and
             not universe & set(complete['natives_without_observations']) and all(str(n) in idx['observations'] for n in universe),
             'NO_UNAVAILABLE_OVERLAY_OR_ABSENT_NATIVE_IN_BUCKET00')
        need(set(s['monthly_axis']) == set(scope['scheduled_clocks']), 'PRESPECIFIED_ALL_MONTHS')
        seen = set(); parts = 0
        for phase in plan['phase_keys'].values():
            for node in phase['microbatches']:
                keys = {k for k in full if k[0] in phase['periods'] and k[1] in node['native_ids']}
                need(seen.isdisjoint(keys) and len(keys) == node['keys'] <= 2048 and
                     digest(canonical(sorted(keys))) == node['expected_canonical_key_sha256'], 'EXACT_SUBPART_SCOPE')
                seen.update(keys); parts += 1
        need(seen == full, 'ANNUAL_PART_UNION')
        for month,t in scope['scheduled_clocks'].items():
            a = s['monthly_axis'][month]
            need((t['observation_endpoint'],t['signal_available_at'],t['qualification_model_clock'],t['observation_ready_at']) ==
                 tuple(a[k] for k in ('observation_endpoint','score_at','qualification_model_at','baseline_B53_at')) and
                 datetime.fromisoformat(t['signal_available_at']) == datetime.fromisoformat(t['observation_ready_at']) + timedelta(seconds=1),
                 'UNCHANGED_B80_MONTH_CLOCK')
            for native in scope['membership'][month]:
                w = idx['observations'][str(native)]['windows']
                need(any(g['day_start'] <= t['observation_endpoint'] for g in w), 'HISTORICAL_PREPARED_WINDOW_EXISTS')
        summaries[year] = dict(full_keys=len(full), sample_keys=len(sample), full_sha=b['full_key_sha256'], sample_sha=b['sample_key_sha256'],
                               plan_sha=plan_ref['sha256'], release_sha=release_ref['sha256'], parts=parts)
        records[year] = dict(plan=plan, release=r, release_ref=release_ref, profile=dict(sample=sample, full_sha=b['full_key_sha256'],
                             axes=s['monthly_axis'], membership=scope['membership'], sample_states=b['states']))
    need(sum(s['full_keys'] for s in summaries.values()) == ready['full_structure_keys'] == 88328 and
         sum(s['sample_keys'] for s in summaries.values()) == ready['independent_samples'] == 4392, 'EXACT_BUCKET00_TOTALS')
    return refs, builds, summaries, records


def cli():
    need(len(sys.argv) == 5 and sys.argv[1] == '--compare', 'EXACT_CONTROLLER_RESULT_READSET_REQUIRED')
    path, hs, output = Path(sys.argv[2]), sys.argv[3], Path(sys.argv[4])
    need(path.resolve() == path and path.parent == CTL and output.resolve() == output and output.parent == N,
         'CONTROLLER_READSET_AND_NEW_SIBLING_OUTPUT')
    v, _ = load_annual()
    return v.compare_released(path, hs, output)


if __name__ == '__main__':
    raise SystemExit(cli())
