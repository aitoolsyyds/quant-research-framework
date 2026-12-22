"""Exact archived scopes and binary I/O limits for the detached 29/2012 recovery."""
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
import subprocess

HERE = Path(__file__).resolve().parent
SOURCE = HERE.with_name('next_retained_checkpoint_candidate')
REPORT = SOURCE / 'ACTUAL_CHECKPOINT_READBACK.json'
SAMPLE_MAP = SOURCE / 'MISSING_BLOCK_B_SAMPLE_MAP.json'
SAMPLE_MAP_SHA = '5e8f9c45aa1eb064102089452432210d2ebf17ae5668ebfe74fdf88368e53ea9'
REPORT_SHA = 'd3d8a7fa60e7ccfe30bf18b27c71a75311be8e3972ed06bad57a905471ef896e'
ISSUER = 'REF_REDACTED'
LOCK = HERE.parents[1] / 'v12-heavy.lock'

sys.path.insert(0, str(SOURCE))
import readback as Original

R, need = Original.R, Original.need
R.HERE = HERE
TAGS = ('H1_03', 'H1_04', 'H1_05', 'H1_06', 'H1_07', 'H2_01', 'H2_02', 'H2_03',
        'H2_04', 'H2_05', 'H2_06', 'H2_07')


def pin(path):
    data = path.read_bytes()
    return {'path': str(path), 'sha256': sha256(data).hexdigest(), 'bytes': len(data)}


def verify(ref):
    path = Path(ref['path'])
    need(path == path.resolve() and pin(path) == ref, 'OWNED_ARTIFACT_DRIFT:' + str(path))
    return path


def report():
    ref = pin(REPORT)
    need(ref['sha256'] == REPORT_SHA, 'SEALED_ORIGINAL_PREFIX_DRIFT')
    item = R.checked(ref)
    need(item['scope'] == Original.SCOPE and tuple(item['missing_parts']) == TAGS
         and tuple(item['case']['parts']) == ('H1_01', 'H1_02')
         and item['original_full_B_first_attempt_refusal'].startswith('FINAL_ADAPTER_ATTEMPT_NOT_SUCCESSFUL')
         and item['prefix_B']['sample_keys_compared'] == 610 and not item['prefix_B']['sample_differences'],
         'EXACT_ORIGINAL_PREFIX_AND_NEGATIVE_TERMINAL_REQUIRED')
    sample_ref = pin(SAMPLE_MAP)
    need(sample_ref['sha256'] == SAMPLE_MAP_SHA, 'FROZEN_B_PER_PART_SAMPLE_PIN_DRIFT')
    sample_map = R.checked(sample_ref)
    need(sample_map['scope'] == Original.SCOPE
         and (sample_map['retained_sample_count'], sample_map['missing_sample_count'],
              sample_map['all_frozen_sample_count']) == (610, 854, 1464), 'ORIGINAL_B_SAMPLE_AXIS_TOTALS')
    return item


def resolved(item):
    originals, expected = Original.annual_inputs(item['case'])
    parts = {f"{half}_{part['sequence']:02d}": part
             for half, group in originals[8]['phase_keys'].items() for part in group['microbatches']}
    need(set(parts) == set(item['missing_parts']) | set(item['case']['parts'])
         and (expected['full_keys'], expected['sample_keys']) == (23424, 1464), 'ORIGINAL_YEAR_AXIS_DRIFT')
    for tag, frozen in item['missing_parts'].items():
        node = parts[tag]
        need((node['native_ids'], node['keys'], node['expected_canonical_key_sha256']) ==
             (frozen['native_ids'], frozen['keys'], frozen['expected_key_sha256']), 'FROZEN_MICROBATCH_DRIFT:' + tag)
    return originals, parts


def custody(item):
    saved_path = sys.path[:]
    sys.path.insert(0, str(Original.GC))
    try:
        gc = Original.load(Original.GC / 'run.py', '_remaining_29_12_original_GC')
        node, _ = gc.job(Original.SCOPE)
        live = Original.ownership(gc, node)
    finally:
        sys.path[:] = saved_path
    for key in ('genuine_bucket_terminal', 'real_original_A_exit', 'original_gc_failure', 'original_gc_refusal'):
        need(live[key] == item['ownership'][key], 'OLD_A_CUSTODY_DRIFT:' + key)
    need(live['currently_paused_other_scopes_not_used'] == item['ownership']['currently_paused_other_scopes_not_used'],
         'PAUSED_ROUTES_DRIFT_REVIEW_REQUIRED')
    events = [json.loads(line) for line in (Original.CONTROL / Original.BOOKS[1]).read_bytes().splitlines()]
    need(not any(Original.SCOPE == e.get('task_id') or Original.SCOPE in e.get('slots', ()) for e in events),
         'EXACT_SCOPE_ALREADY_FORMAL')
    return live


def prepare():
    item = report()
    originals, parts = resolved(item)
    live = custody(item)
    for ref in item['case']['parts'].values():
        verify(ref)
    full = {f"{half}_{part['sequence']:02d}": (half, group['periods'], part)
            for half, group in originals[8]['phase_keys'].items() for part in group['microbatches']}
    runner, missing = Original.approved_next_blocks(originals, full, item['case']['parts'])
    need(missing == item['missing_parts'] and runner.RSS_CAP == 2 << 30, 'FROZEN_ALL_WINDOW_METADATA_DRIFT')
    try:
        st = LOCK.stat()
        observed = {'path': str(LOCK), 'device': st.st_dev, 'inode': st.st_ino}
    except FileNotFoundError:
        observed = None
    return {'status': 'EXACT_12_MISSING_BLOCKS_AND_ORIGINAL_B_PRESERVED', 'scope': Original.SCOPE,
            'prefix': pin(REPORT), 'old_A_actual_exit': live['real_original_A_exit'],
            'paused_scopes': live['currently_paused_other_scopes_not_used'], 'expected_lock': observed,
            'blocks': {tag: {'keys': row['keys'], 'row_group_references': len(row['windows'])} for tag, row in missing.items()},
            'structure': {'retained': 3660, 'new': 19764, 'total': 23424},
            'fixed_original_B': {'retained': 610, 'new': 854, 'total': 1464},
            'candidate_credit': 0, 'production_started': False, 'production_lock_opened': False}


def member(dirpath, name):
    path = dirpath / name
    need(path == path.resolve() and path.is_relative_to(HERE) and path.parent == dirpath,
         'EXACT_CANDIDATE_PATH_REQUIRED:' + name)
    return path


def now():
    return datetime.now(timezone.utc)


def grant(path, digest, fd, board):
    ref = pin(path)
    need(path == path.resolve() and path.parent == HERE and ref['sha256'] == digest,
         'ORIGINAL_COORDINATOR_EXACT_GRANT_REQUIRED')
    data = R.checked(ref)
    start, expire = (datetime.fromisoformat(data[k]) for k in ('not_before', 'expires_at'))
    release_ref = pin(HERE/'RELEASE.json')
    release = R.checked(release_ref)
    need(set(release['runtime_sources']) == {'basis.py', 'managed.py', 'compute.py', 'compare.py'}
         and all(verify(ref) == HERE/name for name, ref in release['runtime_sources'].items()),
         'SEALED_CANDIDATE_RUNTIME_SET_CHANGED')
    st, canonical = os.fstat(fd), LOCK.stat()
    lock = {'path': str(LOCK), 'device': st.st_dev, 'inode': st.st_ino}
    need(os.environ.get('CODEX_THREAD_ID') == data['issuer_chat'] == ISSUER
         and data['status'] == 'COORDINATOR_SCOPE_GRANT_MONTH29_2012_RECOVERY'
         and data['scope'] == Original.SCOPE and data['board'] == str(board)
         and data['prefix'] == pin(REPORT) and data['blocks'] == list(TAGS)
         and data['release'] == release_ref and data['allow_candidate_B'] is True
         and data['formal_credit'] == 0 and data['allow_formal_write'] is False
         and data['lock'] == lock and (st.st_dev, st.st_ino) == (canonical.st_dev, canonical.st_ino)
         and start.utcoffset() is not None and expire.utcoffset() is not None and start <= now() < expire,
         'MISSING_PRESENT_COORDINATOR_SCOPE_OR_INHERITED_PRODUCTION_INODE')
    descriptor = subprocess.run(['/usr/sbin/lsof', '-nP', '-a', '-p', str(os.getpid()), '-Fpf', str(LOCK)],
                                check=False, capture_output=True, text=True, timeout=5)
    need(descriptor.returncode == 0 and not descriptor.stderr.strip()
         and f'f{fd}' in descriptor.stdout.splitlines(), 'INHERITED_COORDINATOR_DESCRIPTOR_NOT_OBSERVED')
    acquisition = data['actual_coordinator_acquisition']
    acquisition_path = verify(acquisition)
    need(acquisition_path.is_relative_to(HERE.parents[1]), 'EXACT_PROJECT_COORDINATOR_ACQUISITION_PROVENANCE')
    acquired = R.checked(acquisition)
    need(acquired['source'] == 'ACTUAL_COORDINATOR_PRODUCTION_LOCK_ACQUISITION'
         and acquired['lock'] == lock and acquired['scope'] == Original.SCOPE
         and acquired['board'] == str(board) and type(acquired['pid']) is int,
         'ACTUAL_ORIGINAL_COORDINATOR_LEASE_ATTESTATION_REQUIRED')
    return ref, lock


def audit(profile):
    R.CAP = {'A': 2 << 30, 'B': 1 << 30, 'metadata': 1 << 30}[profile]
    def restriction(event, args):
        if event.startswith('socket.') or event == 'sqlite3.connect':
            raise PermissionError('NO_EXTERNAL_SERVICES')
        if event == 'open' and not isinstance(args[0], int):
            p = Path(os.fsdecode(args[0])).resolve()
            need(p.suffix != '.lock' or p.is_relative_to(HERE), 'NO_PRODUCTION_LOCK_OPEN')
            if p.is_relative_to(HERE) and p.suffix == '.parquet':
                R.ALLOW_BODY.add(p)
        R.audit(event, args)
    sys.addaudithook(restriction)
