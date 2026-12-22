"""Two real accepted TECH265 outputs, an isolated pack and the original C140 restore."""
from argparse import Namespace
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
EXPANDED = HERE.parent/'frame_repack_expanded_candidate'
TECH = HERE.parents[1]
AXES = ('2012-195372', '2025-641563')
PINS = {
    EXPANDED/'freeze.py': 'a79be67fafb432ebf24ff96fa4c73ba931716105ae5d58d17ed995924c618b79',
    EXPANDED/'measure.py': 'b08ac7afb2c9410e7b51b9fc684f2d85f79d0de1820c9be9f78f92c7d05981d0',
    EXPANDED/'run_serial.py': '5007b3d4fe541b5b82560de00e6f9576753d215dcdec6a517381c20c87f7457c',
    EXPANDED/'cross_root_restore_candidate/restore_bundle.py': '74c622168f03a6dbb8b823bf3a3a221925829efe174f830f92324fc18381ee8c',
}
for path, digest in PINS.items():
    if path != path.resolve() or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError('SEALED_REUSE_CODE_DRIFT:' + str(path))

sys.path.insert(0, str(EXPANDED))
import freeze
import measure
import run_serial

need, pin, read, write = freeze.need, freeze.pin, freeze.original_json, run_serial.write


def checked(ref):
    return read(Path(ref['path']), ref)[1]


def freeze_2025(progress):
    # The old experiment excluded this permanent ID because 2024 was already packed.
    # Keep the original validation and make that exclusion a security-year check.
    path = EXPANDED/'freeze.py'
    source = path.read_text()
    old = 'native not in {122988, 123820, 641563}'
    need(source.count(old) == 1, 'EXACT_PRIOR_EXCLUSION_REBIND_SITE')
    ns = vars(freeze).copy()
    exec(compile(source.replace(old, '(year, native) != ("2024", 641563) and native not in {122988, 123820}'),
                 str(path), 'exec'), ns)
    return ns['scope']('2025', 641563, 'latest accepted and not previously archived for this year', progress)


def freeze_2012(progress, snapshot):
    stats = freeze.STATS
    tools = {'cold_195372.py': '9ed80776bd6c0dda5f7bd6ffd9f6a22ba189fda0ea669201e6f5f6e9f7c1adb4',
             'legacy_b_only.py': '1bea40249fa861007f895f59b0d27181b3e58e9ae36c81e0c8be57271723811b'}
    need(all(pin(stats/name)['sha256'] == digest for name, digest in tools.items()), 'RETAINED_SCOPE_VERIFIER_SOURCE_DRIFT')
    sys.path.insert(0, str(stats))
    import cold_195372

    native, year = 195372, '2012'
    current = progress['cold_recovery_195372']
    final_ref = current['final']
    final = checked(final_ref)
    attempt = Path(final_ref['path']).parents[1]
    matches = [r for r in snapshot['records'] if (r['native'], r['year']) == (native, year)]
    selected = {(native, year): matches}
    validated, _ = cold_195372.apply_195372(selected, snapshot['unresolved'], attempt)
    need(validated and all(validated[k] == current[k] for k in ('keys','samples','final','retained_prefix','formal_credit')),
         'ORIGINAL_195372_PARENT_A_B_PREFIX_RELEASE_DRIFT')
    row, = matches
    root = Path(row['output'])
    need(root.is_relative_to(freeze.GOAL) and root.resolve() == root and root.name == str(native)
         and row['complete_checked'] and row['checked_keys'] == 79000, 'RETAINED_REAL_195372_SCOPE')
    ready_ref, ready = read(root/'READY.json', row['ready'])
    scope_ref, binding = read(root/'SCOPE.json')
    child, = ready['natives']
    leaf = checked(child)
    need(ready['keys'] == leaf['keys'] == 79000 and ready['states'] == leaf['states']
         and sum(ready['states'].values()) == 79000 and leaf['binding'] == ready['binding'] == binding
         and binding['mode'] == 'prepared_real' and binding['format'] == 'NATIVE_SHARED_COMPACT_V1'
         and binding['scope'] == [native], 'EXACT_ACCEPTED_C140_ORIGINAL_OUTPUT_ONLY')
    files = {ref['path']: ref for ref in (ready_ref, scope_ref, child)}
    dates = []
    for actual in leaf['blocks']:
        block = checked(actual)
        path = Path(actual['path'])
        need(path.parent.parent == root/str(native) and path.name == 'COMMIT.json'
             and block['native'] == native and block['binding'] == binding and len(block['tables']) == 7
             and block['keys'] == 316 * len(block['dates']), 'EXACT_RETAINED_SCOPE_ORIGINAL_C140_COMMIT')
        files[actual['path']] = actual
        for ref in (*block['tables'].values(), block['window']):
            source = Path(ref['path'])
            need(source.resolve() == source and source.suffix == '.parquet' and
                 (source.parent == path.parent or source == root/str(native)/'coordinate_window.parquet')
                 and files.setdefault(ref['path'], ref) == ref, 'OWNED_ACCEPTED_OUTPUT_PARQUET_ONLY')
        dates.extend(block['dates'])
    catalogue, manifest = read(freeze.GOAL/'technical_full_history_scope_v1/2012.json')
    job, = (x for x in manifest['jobs'] if x['native'] == native)
    need(len(dates) == len(set(dates)) == job['observations'] == 250 and len(leaf['blocks']) == 63
         and freeze.sha(json.dumps(sorted(dates), separators=(',',':')).encode()) == job['observation_dates_sha256'],
         'EXACT_RETAINED_SCOPE_FROZEN_DATES')
    label = f'{year}-{native}'
    members = {}
    for name, ref in files.items():
        path = Path(name)
        stat = freeze.stamp(path)
        need(path.is_relative_to(root) and stat[2] == ref['bytes'], 'SOURCE_STAT_SIZE_OR_PATH_DRIFT')
        members[f'{label}/{path.relative_to(root).as_posix()}'] = ref | {'stamp': stat}
    a, b = final['native_original_AB']
    return {'year': year, 'native': native, 'label': label, 'days': len(dates), 'keys': 79000,
            'blocks': len(leaf['blocks']), 'states': leaf['states'], 'frozen_catalogue': catalogue,
            'original_root': str(root), 'members': members, 'a': [a], 'b': b | {'samples': 0},
            'approved_inputs': [final_ref, final['same_inode_release'], final['actual_195372_parent'],
                                current['retained_prefix']['attestation'], current['retained_prefix']['witness_wait']]}


def capture():
    inventory, progress = read(freeze.PROGRESS)
    snap, snapshot = read(Path(progress['snapshot']))
    baseline_ref, baseline = read(freeze.BASELINE)
    need(baseline_ref['sha256'] == freeze.BASELINE_SHA and progress['acceptance_passed']['security_years'] >= 149,
         'CURRENT_AT_LEAST_149_ORIGINAL_STRUCTURE_AND_EXACT_STORAGE_BASELINE')
    samples = [freeze_2012(progress, snapshot), freeze_2025(progress)]
    need(all(s['days'] == 250 and s['keys'] == 79000 and s['blocks'] == 63 and len(s['members']) == 508
             for s in samples) and [s['b']['samples'] for s in samples] == [0,4]
         and pin(freeze.PROGRESS) == inventory, 'EXACT_ACCEPTED_SELECTED_SCOPES_CHANGED')
    years = Counter(row['year'] for row in progress['computed_rows'])
    latest = timepoint(progress['denominator']['keys'] - progress['calculation_complete']['keys'])
    return {'status': 'TWO_CURRENT_EXACT_OUTPUT_OWNERS_ONLY', 'source_permissions': 'Internal storage QA on actual accepted output members only.',
            'inventory': inventory, 'immutable_original_snapshot': snap, 'census_years': dict(years),
            'existing_2025_other_owner_previously_archived': 641950, 'middle_2014_2023_complete':
            sum(v for y,v in years.items() if 2014 <= int(y) <= 2023), 'scopes': samples,
            'baseline': baseline_ref, 'budget_original': baseline['available_bytes_per_remaining_key_at_execution_floor'],
            'current_capacity_metadata_before': latest}


def timepoint(remaining):
    fs = os.statvfs(HERE)
    free = fs.f_bavail * fs.f_frsize
    return {'at': datetime.now(timezone.utc).isoformat(), 'unallocated_bytes': free, 'remaining_inventory_keys': remaining,
            'reserve_bytes': 8 << 30, 'budget_bytes_per_remaining_key': (free - (8 << 30)) / remaining}


def load_selection(home, expected):
    ref, selection = read(home/'SELECTION.json')
    need(ref['sha256'] == expected and [scope['label'] for scope in selection['scopes']] == list(AXES), 'EXACT_FROZEN_SELECTION')
    measure.SELECTION = Path(ref['path'])
    measure.SELECTION_SHA = expected
    return ref, selection


def child(home, label, mode, expected):
    selected, selection = load_selection(home, expected)
    run = home/label
    if mode == 'pack':
        return measure.experiment(run, label)
    sys.path.insert(0, str(EXPANDED/'cross_root_restore_candidate'))
    import restore_bundle as reader
    report_ref, report = read(run/'pack.stdout.json')
    launch_ref, launch = read(run/'pack.LAUNCH.json')
    wait_ref, wait = read(run/'pack.WAIT.json')
    need(wait['exit_code'] == 0 and wait['pid'] == launch['pid'] and launch['selection'] == selected
         and report['selection_sha256'] == expected and report['scope'] == label, 'REAL_PACK_RECEIPT_REQUIRED')
    scope, = [s for s in selection['scopes'] if s['label'] == label]
    manifest = {'format': 'TECH265-PACK-V1',
                'scopes': [{k: scope[k] for k in ('label','keys','year','native','blocks','original_root')}],
                'members': {k: {'original': v['path'], 'sha256': v['sha256'], 'bytes': v['bytes']}
                            for k,v in scope['members'].items()}}
    anchors = [selected, report_ref, launch_ref, wait_ref, *scope.get('approved_inputs',[])]
    for phase in [*scope['a'],scope['b']]:
        done, started = (checked(phase[k]) for k in ('wait','launch'))
        need(done['source'] == 'OWN_SUBPROCESS_WAIT' and done['native_exit'] == 0 and done['pid'] == started['pid'],
             'ORIGINAL_A_AND_B_ACTUAL_WAITS_REQUIRED')
        anchors.extend((phase['wait'],phase['launch']))
    archive = run/'frame.zst'
    ref = report['results']['frame']['archive']
    need(pin(archive) == ref, 'EXACT_FRAME_ARCHIVE')

    def preflight(bundle, override, digest):
        need(bundle == label and override is None and digest == ref['sha256'], 'EXACT_NEW_CANDIDATE_ARCHIVE_REQUIRED')
        return archive, ref, report, manifest, anchors

    reader.preflight = preflight
    reader.JOBS = run/'cold-jobs'
    reader.JOBS.mkdir()
    reader.restore(Namespace(bundle=label, intake=None, destination=str(reader.JOBS/'readback'),
                             expect_sha256=ref['sha256'], expected_device=reader.JOBS.stat().st_dev))


def launch(home, label, mode, inspect):
    run = home/label
    command = [sys.executable, '-I', '-B', str(Path(__file__)), 'child', str(home), label, mode, inspect['sha256']]
    stdout, stderr = (run/f'{mode}.{ext}' for ext in ('stdout.json','stderr'))
    start = time.monotonic()
    peak, reason = 0, None
    with stdout.open('xb') as out, stderr.open('xb') as err, subprocess.Popen(
          command, cwd=HERE, stdout=out, stderr=err, start_new_session=True,
          env=os.environ | run_serial.ENV | {'TMPDIR':str(run)}) as proc:
        launched = run/f'{mode}.LAUNCH.json'
        write(launched, {'pid':proc.pid, 'argv':command, 'selection':inspect})
        while proc.poll() is None:
            peak = max(peak,run_serial.group(proc.pid))
            if peak > run_serial.RSS_LIMIT or time.monotonic()-start > run_serial.WALL_SECONDS:
                reason = 'PRIVATE_RESOURCE_CEILING'
                os.killpg(proc.pid,signal.SIGTERM)
                break
            time.sleep(.35)
        try:
            code = proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid,signal.SIGKILL)
            code = proc.wait(timeout=8)
    wait = run/f'{mode}.WAIT.json'
    write(wait, {'pid':proc.pid, 'source':'PRIVATE_ACTUAL_PARENT_WAIT', 'exit_code':code, 'reason':reason,
                 'stdout':pin(stdout), 'stderr':pin(stderr), 'launch':pin(launched),
                 'peak_observed_group_rss_bytes':peak, 'elapsed_seconds':time.monotonic()-start})
    need(code == 0 and reason is None, f'{label}/{mode} original tool returned {code}: {stderr}')
    return pin(wait)


def allocation(paths):
    unique = {}
    for p in paths:
        st = p.stat()
        unique.setdefault((st.st_dev, st.st_ino), st)
    return {'files': len(unique), 'logical_bytes': sum(x.st_size for x in unique.values()),
            'allocated_bytes': sum(x.st_blocks*512 for x in unique.values())}


def parent(home):
    home.mkdir()
    selected = capture()
    plan = home/'SELECTION.json'
    write(plan, selected)
    ref = pin(plan)
    rows = []
    for item in selected['scopes']:
        label = item['label']
        run = home/label
        run.mkdir()
        w_pack = launch(home,label,'pack',ref)
        w_cold = launch(home,label,'cold',ref)
        received, packed = read(run/'pack.stdout.json')
        original, restored = read(run/'cold-jobs/readback/COMPLETE.json')
        need(packed['source_members'] == restored['sha_verified_files_before_after_c140'] == 508
             and packed['keys'] == restored['keys'] == item['keys'] and
             restored['c140_actual']['original_absolute_path_rejection'] == 'COMPACT_MEMBER_PATH', 'EXACT_FULL_RESTORE_COUNT')
        data_root = Path(restored['content_root'])
        fresh = allocation(p for p in data_root.rglob('*') if p.is_file())
        need(fresh['files'] == 508 and fresh['logical_bytes'] == packed['source_logical_bytes'], 'RESTORED_PHYSICAL_ALLOCATION')
        rows.append({'label': label, 'keys': item['keys'], 'original_numeric_samples': item['b']['samples'],
                     'packed': received, 'original_C140_readback': original, 'pack_wait':w_pack,'restore_wait':w_cold,
                     'source': {'logical_bytes':packed['source_logical_bytes'],
                               'allocated_bytes':packed['source_attributed_allocated_bytes']},
                     'restored_source': fresh, 'archived_bytes': {mode: {k:v[k] for k in ('archive','logical_bytes','allocated_bytes','allocated_bytes_per_key')}
                                         for mode,v in packed['results'].items()}})
    per_layout = {mode: allocation(Path(row['archived_bytes'][mode]['archive']['path']) for row in rows)
                  for mode in ('whole_file','frame')}
    keys = sum(row['keys'] for row in rows)
    current = timepoint(selected['current_capacity_metadata_before']['remaining_inventory_keys'])
    for group in per_layout.values():
        group['allocated_bytes_per_key'] = group['allocated_bytes']/keys
        group['current_shortfall_bytes_for_this_batch'] = max(0, round(group['allocated_bytes']-keys*current['budget_bytes_per_remaining_key']))
    result = {'status':'TWO_ACCEPTED_SECURITY_YEARS_ORIGINAL_C140_AFTER_LOSSLESS_ARCHIVE', 'selection':ref,
              'keys':keys, 'members':1016, 'rows':rows, 'aggregate_separable_two_archives':per_layout,
              'old_budget_bytes_per_key':selected['budget_original'], 'current_capacity_after':current,
              'current_capacity_before':selected['current_capacity_metadata_before'],
              'allocation_scope':'APFS st_blocks with device/inode dedup, independent security-year archives, no APFS extent-sharing credit.',
              'originals_left_in_place': True,'original_quote_or_D74_body_opens':0,'production_lock_opened':False,
              'formal_credit':0,'whole_history_fit_verified':False}
    write(home/'RESULT.json', result)
    print(json.dumps(pin(home/'RESULT.json'), ensure_ascii=False))


if __name__ == '__main__':
    if sys.argv[1] == 'child':
        _, _, home, axis, mode, expected = sys.argv
        home = Path(home)
        need(home.parent == HERE and home.resolve() == home and axis in AXES and mode in ('pack','cold'), 'EXACT_PRIVATE_PATH')
        child(home, axis, mode, expected)
    else:
        mode, name = sys.argv[1:]
        need(mode == 'run' and re.fullmatch(r'measure_[a-zA-Z0-9_]+',name), 'NEW_PRIVATE_MEASUREMENT_NAME')
        parent(HERE/name)
