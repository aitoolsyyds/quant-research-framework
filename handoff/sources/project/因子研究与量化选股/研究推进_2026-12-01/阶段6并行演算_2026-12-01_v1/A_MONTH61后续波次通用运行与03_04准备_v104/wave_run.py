"""Run one explicitly released MONTH61 wave with the frozen A92 engine."""
from argparse import ArgumentParser, Namespace
from collections import Counter
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time
import traceback

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
CTL = HERE.parents[2] / '中控/新中控接手_2026-12-01'
A102 = NUM / 'A_MONTH61桶01与02实际执行包装准备_v102/production_wrapper.py'
A102_SHA = '08d547c4632d787e78f1520aa82396eeec2de2071a232aa6e2874147370af440'
UNITS = NUM / 'A_MONTH61桶00余13年计划与事前抽样_v94/source_unit_contract.json'
UNITS_SHA = '47723dd3614a00bb98b4eb0d927209d0dfed6229cfedde386b4e898f9f5734bb'
REFERENCE_ROLES = NUM / 'A_B53首批61独立验收_v65/prepare_expected.py'
REFERENCE_ROLES_SHA = 'b17190d355c0a0c32631b3fe93cd64147abdcb42aada226481b90835c1366408'
A92_SHA = '4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5'
PRODUCED = 'PRODUCED_AWAITING_INDEPENDENT_COMPARISON'
PARTIAL = 'FAILED_OR_PARTIAL_NATIVE_RUN_RETAINED'
CONTRACT = 'A104_EXACT_MONTH61_WAVE_V1'
LIMITS = dict(max_parallel_processes=2, threads_per_process=2,
              rss_cap=2 * 2**30, year_output_cap=64 * 2**20,
              cache_encoded_and_decoded_cap=256 * 2**20, reserve_disk=8 * 2**30)


def require(condition, why):
    if not condition:
        raise ValueError(why)


def pin(path, raw=None):
    p = Path(path)
    b = p.read_bytes() if raw is None else raw
    return dict(path=str(p), bytes=len(b), sha256=sha256(b).hexdigest())


def path_of(ref):
    p = Path(ref['path'])
    require(p.is_absolute() and p.resolve() == p, ('NONCANONICAL_PATH', p))
    return p


def under(ref, root, name=None):
    p = path_of(ref)
    require(p.is_relative_to(root) and (name is None or p.name == name), ('PATH_OUTSIDE_SCOPE', p))
    return p


def read(path, expected):
    p = Path(path)
    raw = p.read_bytes()
    actual = pin(p, raw)
    require(actual['sha256'] == expected if type(expected) is str else actual == expected,
            ('CONTROL_PIN_MISMATCH', p))
    return raw


def doc(path, expected):
    return json.loads(read(path, expected))


def save(path, value):
    p = Path(path)
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode() + b'\n'
    with NamedTemporaryFile(dir=p.parent, prefix='.' + p.name + '.', delete=False) as handle:
        staged = Path(handle.name)
        try:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            os.link(staged, p)
        finally:
            staged.unlink()
    return pin(p, raw)


def read_ref(ref):
    return doc(path_of(ref), ref)


def components():
    old = ModuleType('_a104_a102_public')
    old.__file__ = str(A102)
    exec(compile(read(A102, A102_SHA), str(A102), 'exec'), vars(old))
    adapter, collector = old.components()
    return old, adapter, collector


@contextmanager
def planning_location(adapter):
    original = adapter.HERE
    adapter.HERE = HERE
    try:
        yield
    finally:
        adapter.HERE = original


def prepare(adapter, config, digest):
    # Only the output location changes. A101 resolves its existing A92/A97/CTL paths.
    with planning_location(adapter):
        adapter.prepared_plan(Namespace(config=config, config_sha256=digest))
    config = config.resolve()
    scope = doc(config, digest)
    folder = HERE / 'waves' / scope['wave_id']
    plan_path = folder / 'wave_plan.json'
    plan_ref = pin(plan_path)
    plan = read_ref(plan_ref)
    refs = [plan_ref, plan['config'], *(j['release_template']['batch_plan'] for j in plan['ordered_jobs'])]
    save(folder / 'plan_manifest.json', dict(status='A104_WAVE_PLANNED_METADATA_ONLY',
         plan=plan_ref, files=refs, jobs=len(plan['ordered_jobs']), keys=plan['expected_keys'],
         independent_samples=plan['oracle_sample_keys'], real_factor_execution_released=False, efficacy=False))


def source_contract():
    sources = doc(UNITS, UNITS_SHA)['sources']
    read(REFERENCE_ROLES, REFERENCE_ROLES_SHA)
    # A94 leaves reference-lane fields null, and A65 fixes their exact role labels.
    reference_ids = {'ami_126d', 'prc_highprc_252d', 'rmax1_21d', 'rmax5_21d', 'rmax5_rvol_21d'}
    require({sid for sid, c in sources.items() if c['input_role_units'] is None}
            == {f'JKP153:{name}' for name in reference_ids}, 'EXACT_REFERENCE_ROLE_SOURCES')
    for name in reference_ids:
        fields = {'stocks.closeadj': 'VENDOR_SPLIT_DISTRIBUTION_ADJUSTED_USD_INDEX',
                  'FF3_daily': 'FF3_BOOL_DATE_MASK_ONLY',
                  'FF3_monthly_RF': 'MONTHLY_RF_PERCENT_SAME_MONTH_DIV100_DIV21'}
        if name in {'prc_highprc_252d', 'ami_126d'}:
            fields['stocks.close'] = 'USD_PER_SNAPSHOT_SPLIT_SHARE'
        if name == 'ami_126d':
            fields['stocks.volume'] = 'SNAPSHOT_SPLIT_SHARES'
        sources[f'JKP153:{name}']['input_role_units'] = fields
    return sources


def validate_wave(index, digest):
    require(index.parent == CTL and index.resolve() == index, 'CONTROLLER_INDEX_PATH')
    index_raw = read(index, digest)
    value = json.loads(index_raw)
    require(value['status'] == 'A101_EXACT_WAVE_JOBS_RELEASED' and value['wave_contract'] == CONTRACT
            and value['max_parallel_processes'] == LIMITS['max_parallel_processes']
            and value['baseline_A92_unchanged'] is True and value['effect_authorized'] is False,
            'CONTROLLER_MONTH61_WAVE_SCOPE')
    archive = value['archive']
    require(type(archive) is str and re.fullmatch(r'[a-z0-9_]{3,40}', archive), 'ARCHIVE_LABEL')
    manifest_ref = value['A104_manifest']
    require(path_of(manifest_ref) == HERE / 'code_manifest.json', 'A104_MANIFEST_PATH')
    manifest = read_ref(manifest_ref)
    code_refs = {p['path']: p for p in manifest['files']}
    require(len(code_refs) == len(manifest['files'])
            and code_refs[str(Path(__file__).resolve())] == pin(Path(__file__).resolve()),
            'A104_RUNNING_WRAPPER_PIN')
    wave_ref = value['wave_plan']
    wp = under(wave_ref, HERE / 'waves', 'wave_plan.json')
    plan_manifest_ref = value['wave_plan_manifest']
    require(wp.parent.parent == HERE / 'waves'
            and path_of(plan_manifest_ref) == wp.with_name('plan_manifest.json'), 'EXACT_A104_PLAN_PATH')
    plan_manifest = read_ref(plan_manifest_ref)
    refs = {p['path']: p for p in plan_manifest['files']}
    require(len(refs) == len(plan_manifest['files']) and plan_manifest['plan'] == refs[str(wp)] == wave_ref
            and plan_manifest['status'] == 'A104_WAVE_PLANNED_METADATA_ONLY', 'FROZEN_PER_WAVE_MANIFEST')
    wave = read_ref(wave_ref)
    require(wave['status'] == 'A101_METADATA_ONLY_UNRELEASED'
            and wp.parent.name == wave['wave_id']
            and wave['config'] == value['wave_config'] == refs[wave['config']['path']]
            and wave['frozen_runner_sha256'] == A92_SHA
            and wave['prepared_body_opens'] == wave['factor_effect_calls'] == 0,
            'FROZEN_WAVE_PLAN')
    require(all(wave[key] == bound for key, bound in LIMITS.items() if key != 'max_parallel_processes')
            and wave['process_limit'] == LIMITS['max_parallel_processes'], 'WAVE_BUDGET_MISMATCH')
    require(plan_manifest['jobs'] == len(wave['ordered_jobs'])
            and plan_manifest['keys'] == wave['expected_keys']
            and plan_manifest['independent_samples'] == wave['oracle_sample_keys'], 'WAVE_MANIFEST_COUNTS')
    return pin(index, index_raw), value, wave, wp.parent, refs


def exact_jobs(value, wave, axes):
    jobs = {}
    for job in wave['ordered_jobs']:
        b, y = job['bucket'], job['year']
        key = (b, y)
        require(type(b) is type(y) is int and key not in jobs and key in axes
                and job['job_id'] == f'{b:02d}_{y}', 'DUPLICATE_OR_OUTSIDE_PLAN_YEAR')
        official = axes[key]
        require(job['route'] == 'D74_BASE_A92' and job['overlay_keys'] == official['overlay_keys'] == 0
                and not job['release_template'].get('unavailable_ordinary_overlay_ids'),
                ('ORDINARY_BASE_WAVE_EXCLUDES_OVERLAY', key))
        require((job['expected_keys'], job['expected_key_sha256']) ==
                (official['expected_keys'], official['expected_key_sha256']), ('FORMAL_KEY_AXIS', key))
        jobs[key] = job
    expected = {(b, y) for b in wave['buckets'] for y in wave['years']}
    selected = {(j['bucket'], j['year']) for j in value['releases']}
    require(expected and jobs.keys() == expected == selected
            and len(value['releases']) == len(selected), 'EXACT_COMPLETE_NO_DUPLICATE_WAVE')
    require(sum(j['expected_keys'] for j in jobs.values()) == value['keys'] == wave['expected_keys']
            and sum(j['oracle_anchor_count'] for j in jobs.values()) == value['samples'] == wave['oracle_sample_keys'],
            'WAVE_COUNTS')
    keys = {str(b) for b in wave['buckets']}
    require(all(set(value[name]) == keys for name in ('bucket_independent_expected_ready',
            'bucket_independent_input_acceptance', 'bucket_independent_oracle_release')),
            'EXACT_BUCKET_EXPECTATION_SET')
    return jobs


def expectation(ready_ref, input_ref, release_ref, source_ref, annual, contracts):
    b = annual[0]['bucket']
    path = under(ready_ref, NUM, 'EXPECTED_READY.json')
    home = path.parent
    require(home.name == f'bucket_{b:02d}' and path_of(release_ref).parent == CTL
            and path_of(input_ref) == home / 'verified_input_v1/input_receipt.json',
            'EXPECTATION_BUCKET_CONTROL_PATHS')
    ready, release = read_ref(ready_ref), read_ref(release_ref)
    scope_ref = ready['scope']
    require(path_of(scope_ref) == home / 'prespecified_scope.json'
            and release['status'] == 'RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'
            and release['scope'] == scope_ref and release['bucket'] == b
            and release['effects'] is release['original_source_opens'] is release['production_result_opens'] is False,
            'EXPECTED_RELEASE_SCOPE')
    years = {str(j['year']) for j in annual}
    count = sum(j['oracle_anchor_count'] for j in annual)
    require(ready['status'] == 'EXPECTED_READY' and ready['bucket'] == b
            and ready['release_sha256'] == release_ref['sha256'] and ready['effects'] is False
            and ready['original_source_opens'] == ready['production_result_opens'] == 0
            and ready['pending_overlay_years'] == [] and set(ready['years']) == years
            and ready['independent_samples'] == count, 'EXPECTED_READY_INCOMPLETE_OR_WRONG_SCOPE')
    scope = read_ref(scope_ref)
    manifest = annual[0]['release_template']['prepared_manifest']
    require(scope['status'] == 'A97_PREQUOTE_SCOPE_LOCKED' and scope['bucket'] == b
            and scope['source_readset'] == source_ref and scope['base_input_manifest'] == manifest
            and scope['independent_samples'] == count and set(scope['sources']) == set(contracts)
            and scope['full_structure_keys'] == sum(j['expected_keys'] for j in annual)
            and scope['labels_or_effects'] == 0 and set(scope['years']) == years,
            'SAMPLE_SCOPE_AND_PREPARED_SOURCE')
    for job in annual:
        year = str(job['year'])
        require(job['release_template']['prepared_manifest'] == manifest,
                ('ANNUAL_INPUT_DRIFT', year))
        axis = (job['expected_keys'], job['expected_key_sha256'],
                job['oracle_anchor_count'], job['oracle_anchor_sha256'])
        for record, sample_key in ((scope['years'][year], 'sample_key_sha256'),
                                   (ready['years'][year], 'sample_keys_sha256')):
            require((record['full_keys'], record['full_key_sha256'],
                     record['sample_keys'], record[sample_key]) == axis,
                    ('ANNUAL_EXPECTED_KEY_AXIS', b, year))
        require(sum(ready['years'][year]['states'].values()) == job['oracle_anchor_count'],
                ('ANNUAL_EXPECTED_STATE_COUNTS', b, year))

    files = {under(ref, home): ref for ref in ready['files']}
    require(len(files) == len(ready['files']), 'DUPLICATE_EXPECTATION_PIN')
    expected_bodies = [home / name for name in ('verified_input_v1/sample_prefix.parquet',
                       'expected_v1/expected_rows.jsonl.gz', 'expected_v1/dependency_nodes.jsonl.gz')]
    require(all(p in files and p.is_file() and p.stat().st_size == files[p]['bytes'] for p in expected_bodies),
            'EXPECTED_PAYLOAD_MEMBER_MISSING_OR_SIZE_DRIFT')
    back = home / 'expected_v1/readback_receipt.json'
    oracle_path = home / 'expected_v1/oracle_receipt.json'
    require(files[back] == ready['readback'] and files[path_of(input_ref)] == input_ref
            and files[path_of(scope_ref)] == scope_ref, 'READY_RECEIPT_MEMBERS')
    check, inputs, oracle = map(read_ref, (files[back], input_ref, files[oracle_path]))
    for receipt, status in ((check, 'PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'),
                            (inputs, 'PASS_INPUT_ONLY'), (oracle, 'INDEPENDENT_EXPECTATIONS_COMPUTED')):
        require(receipt['status'] == status and receipt['scope'] == scope_ref
                and receipt['release_sha256'] == release_ref['sha256'] and receipt['effects'] is False
                and receipt['original_source_opens'] == receipt['production_result_opens'] == 0,
                'INDEPENDENT_RECEIPT_MISMATCH')
    require(check['states_by_year'] == {y: ready['years'][y]['states'] for y in years},
            'READY_STATES_NOT_BOUND_TO_READBACK')
    require(check['keys'] == oracle['keys'] == count and inputs['D75_manifest_sha256'] == manifest['sha256']
            and inputs['full_schema_fields'] == 37 and oracle['fixed_tolerance'] == {'abs': 1e-12, 'rel': 1e-10},
            'FROZEN_SCHEMA_TOLERANCE_AND_SAMPLE_COUNT')
    require(set(oracle['source_contracts']) == set(contracts), 'ORACLE_SOURCE_IDS')
    for sid, contract in contracts.items():
        actual = oracle['source_contracts'][sid]
        names = dict(unit='output_unit', parameters='parameters', project_version='project_version',
                     source_version='source_version', input_fields='input_role_units')
        require(all(actual[key] == contract[field] for key, field in names.items()),
                ('ORACLE_SOURCE_CLOCK_UNIT_OR_VERSION_MISMATCH', sid))
    reference = scope['public_reference_pins']
    checkpoints = inputs['public_reference_checkpoints']
    require(set(checkpoints) == set(reference) and len(reference) == 3
            and sum(ref['bytes'] for ref in reference.values()) == 301548
            and all(files[home / 'verified_input_v1' / name] == ref
                    and (ref['sha256'], ref['bytes']) == (reference[name]['sha256'], reference[name]['bytes'])
                    for name, ref in checkpoints.items()), 'REFERENCE_CLOCK_PINS')
    return dict(expected_ready=ready_ref, input_acceptance=input_ref, readback=files[back],
                oracle_receipt=files[oracle_path], years=len(years), sample_keys=count)


def policy(value):
    choice = value.get('comparison')
    if choice is None:
        return None
    require(choice['mode'] == 'SERIAL_AFTER_COMPLETE_YEAR' and choice['max_parallel'] == 1
            and choice['efficacy'] is False, 'EXACT_LOCAL_SERIAL_COMPARISON_POLICY')
    entry = under(choice['comparator'], NUM)
    require(entry.suffix == '.py', 'COMPARATOR_CODE_PATH')
    read(entry, choice['comparator'])
    return choice


def verify_plan_controls(plan, job, contracts):
    scope = plan['exact_scope']
    require(scope['bucket'] == job['bucket'] and scope['year'] == job['year']
            and scope['keys'] == job['expected_keys']
            and scope['canonical_keys_sha256'] == job['expected_key_sha256']
            and set(scope['source_ids']) == set(contracts), 'ANNUAL_FORMAL_PLAN_IDENTITY')
    from datetime import datetime, timedelta
    for m, clock in scope['scheduled_clocks'].items():
        observed = datetime.fromisoformat(clock['observation_ready_at'])
        score = datetime.fromisoformat(clock['signal_available_at'])
        require(m.startswith(str(job['year'])) and observed.utcoffset() is not None
                and score == observed + timedelta(seconds=1)
                and score == datetime.fromisoformat(clock['qualification_model_clock']),
                ('A92_QUALIFICATION_CLOCK', job['job_id'], m))


def validate_controls(adapter, index, digest):
    root_pin, value, wave, plan_root, refs = validate_wave(index, digest)
    _, axes = adapter.frozen_schedule()
    planned = exact_jobs(value, wave, axes)
    contracts = source_contract()
    for job in planned.values():
        plan_ref = job['release_template']['batch_plan']
        pp = plan_root / f'bucket{job["job_id"]}_plan.json'
        require(path_of(plan_ref) == pp and refs[str(pp)] == plan_ref, 'FROZEN_ANNUAL_PLAN_PIN')
        verify_plan_controls(read_ref(plan_ref), job, contracts)
    adopted = {}
    for b in wave['buckets']:
        s = str(b)
        adopted[s] = expectation(value['bucket_independent_expected_ready'][s],
                     value['bucket_independent_input_acceptance'][s],
                     value['bucket_independent_oracle_release'][s], wave['oracle_metadata_by_bucket'][s],
                     [job for (bucket, _), job in planned.items() if bucket == b], contracts)
    return root_pin, value, wave, plan_root, adopted, policy(value)


def fresh_jobs(adapter, index, digest, plan_root, wave):
    with planning_location(adapter):
        root, jobs = adapter.read_releases(index, digest)
    require(root == plan_root and [j['year'] for j in jobs] ==
            [j['job_id'] for j in wave['ordered_jobs']], 'DISPATCH_REORDERED_OR_OUTSIDE_PLAN')
    # A101 also verifies the template fields, budgets, prepared manifest and no pre-existing run.
    return jobs


def locations(value, plan_root):
    return HERE / 'runs' / value['archive'], plan_root / value['archive']


def dispatch(adapter, index, digest, expected_binding):
    root_pin, value, wave, plan_root, _ = validate_wave(index, digest)
    out, stage = locations(value, plan_root)
    binding = doc(out / 'preflight.json', expected_binding)
    require(binding['index'] == root_pin and binding['archive'] == value['archive']
            and binding['phase_archive'] == str(stage), 'DISPATCH_BINDING_DRIFT')
    with adapter.owner():
        jobs = fresh_jobs(adapter, index, digest, plan_root, wave)
        require(jobs == binding['jobs'], 'DISPATCH_JOB_DRIFT')
        adapter.common()
        stage.mkdir()
        save(stage / 'execution_binding.json', binding)
        result = adapter.scheduler()(jobs, stage / 'native')
    return int(any(r['exit'] for r in result['results']))


def job_plan(wave):
    return {j['job_id']: j for j in wave['ordered_jobs']}


def held_receipt(path):
    try:
        return json.loads(path.read_bytes())
    except json.JSONDecodeError:
        # The frozen scheduler writes this receipt before handing over its PTY.
        return None


def annual_ticket(root_pin, comparator, job, planned, out, stage):
    label = job['year']
    folder = out / f'job_{label}'
    ready_path = folder / 'RESULT_READY.json'
    ready_bytes = ready_path.read_bytes()
    ready = json.loads(ready_bytes)
    require(ready['status'] == PRODUCED, 'TICKET_REQUIRES_COMPLETE_SUCCESSFUL_RESULT')
    result_ref, manifest_ref = ready['result'], ready['manifest']
    require(path_of(result_ref) == folder / 'production_result.json'
            and path_of(manifest_ref) == folder / 'delivery_manifest.json', 'TICKET_ANNUAL_OUTPUT_ROOT')
    product, manifest = read_ref(result_ref), read_ref(manifest_ref)
    require(product['status'] == manifest['status'] == PRODUCED
            and product['efficacy_started'] is product['independent_numerical_acceptance'] is False
            and manifest['raw_copies'] == 0 and len(product['batches']) == 1,
            'TICKET_CANNOT_CERTIFY_EFFECT_OR_NUMERICAL_ACCEPTANCE')
    batch = product['batches'][0]
    exit_path = stage / 'native' / f'exit_{label}.json'
    log_path = stage / 'native' / f'native_{label}.log'
    require(len(manifest['files']) == 3 and manifest['files'][0] == result_ref
            and path_of(manifest['files'][1]) == exit_path and path_of(manifest['files'][2]) == log_path,
            'TICKET_NATIVE_SIBLINGS')
    native = read_ref(manifest['files'][1])
    require(native['exit'] == batch['native_exit'] == 0 and native['argv'] == job['argv']
            and native['release'] == job['release'] and native['release_sha256'] == job['release_sha256']
            and batch['native_scheduler_receipt'] == manifest['files'][1]
            and (native['pid'], native['pty']) == (batch['pid'], batch['pty'])
            and batch['release']['path'] == job['release'] and batch['release']['sha256'] == job['release_sha256']
            and batch['job_id'] == native['year'] == label and batch['bucket'] == job['bucket']
            and batch['year'] == job['calendar_year'] and batch['exact_planned_keys'] is True
            and batch['actual_keys'] == batch['expected_keys'] == planned['expected_keys']
            and batch['key_sha256'] == planned['expected_key_sha256'], 'TICKET_EXIT_OR_KEY_IDENTITY')
    release = doc(job['release'], job['release_sha256'])
    require(product['independent_expectations_sha256'] == release['independent_expectations_sha256']
            and batch['prepared_input'] == release['prepared_manifest'] and batch['plan'] == release['batch_plan']
            and batch['run_path'] == release['run_path'], 'TICKET_MISMATCHED_EXPECTATION_OR_INPUT')
    run = Path(release['run_path'])
    plan = read_ref(batch['plan'])
    expected = {f'{phase}_{node["sequence"]:02d}': node for phase, segment in plan['phase_keys'].items()
                for node in segment['microbatches']}
    commits = {p['part']: p for p in batch['commits']}
    require(len(commits) == len(batch['commits']) == len(expected) and commits.keys() == expected.keys(),
            'TICKET_COMMIT_SET')
    outputs = {p['path']: p for p in batch['output_pins']}
    require(len(outputs) == len(batch['output_pins']) and all(
            path_of(ref).is_relative_to(run) for ref in outputs.values()), 'TICKET_OUTPUT_PIN_ROOT')
    for part, record in commits.items():
        require(path_of(record['commit']) == run / 'baseline' / part / 'commit.json'
                and record['key_sha256'] == expected[part]['expected_canonical_key_sha256']
                and record['keys'] == expected[part]['keys'], ('TICKET_COMMIT_SCOPE', part))
        commit = read_ref(record['commit'])
        require(commit['identity'] == batch['identity'] and commit['part'] == part
                and commit['result_origin'] == 'REAL'
                and commit['complete_wire_match'] is True and commit['keys'] == record['keys']
                and commit['key_sha256'] == record['key_sha256'], ('TICKET_COMMIT_IDENTITY', part))
        tables = {'facts', 'dictionaries', 'atoms', 'paths', 'derived', 'graphs', 'states'}
        require(set(commit['files']) == tables and all(
                path_of(ref) == run / 'baseline' / part / f'{table}.parquet'
                for table, ref in commit['files'].items()), ('TICKET_COMMIT_REQUIRED_TABLES', part))
        coords = [run / 'native_coordinates' / f'{n}.parquet' for n in expected[part]['native_ids']]
        require([path_of(ref) for ref in commit['coordinate_pins']] == coords,
                ('TICKET_COMMIT_COORDINATE_SCOPE', part))
        require(outputs.get(record['commit']['path']) == record['commit']
                and all(outputs.get(ref['path']) == ref for ref in
                        (*commit['files'].values(), *commit['coordinate_pins'])),
                ('TICKET_COMMIT_MEMBER_OUTSIDE_OWNED_OUTPUTS', part))
    return dict(status='A104_COMPARISON_TICKET_UNDER_EXACT_WAVE', production_release_index=root_pin,
        comparator=comparator['comparator'], max_parallel_comparators=1, efficacy=False,
        bucket=job['bucket'], independent_expected_ready_sha256=product['independent_expectations_sha256'],
        years=[dict(bucket=job['bucket'], year=job['calendar_year'], job_id=label, result_ready=pin(ready_path, ready_bytes),
                    manifest=manifest_ref, production_result=result_ref)],
        commits=[commits[part]['commit'] for part in sorted(commits)])


def collect_exits(old, collector, jobs, planned, out, stage, root_pin, comparator, helper=None):
    issues = {}
    if not (stage / 'native').is_dir():
        return issues
    for job in jobs:
        label = job['year']
        folder = out / f'job_{label}'
        issue = out / f'readback_issue_{label}.json'
        ticket = folder / 'comparison_ticket.json'
        if issue.exists():
            issues[label] = pin(issue)
            continue
        native = stage / 'native' / f'exit_{label}.json'
        ready_path = folder / 'RESULT_READY.json'
        if not native.is_file() or (ready_path.is_file() and (not comparator or ticket.is_file())):
            continue
        try:
            if not ready_path.is_file():
                require(not folder.exists(), 'PARTIAL_PUBLICATION_PRESERVED_NO_OVERWRITE')
                if helper is None:
                    helper = collector.support(stage)
                old.publish_annual(out, stage, job, planned[label], collector, helper)
            if comparator and ready_path.is_file() and held_receipt(ready_path)['status'] == PRODUCED:
                save(ticket, annual_ticket(root_pin, comparator, job, planned[label], out, stage))
        except (AssertionError, KeyError, TypeError, ValueError, OSError):
            issues[label] = save(issue, dict(job_id=label, traceback=traceback.format_exc(limit=12)))
            print(json.dumps(dict(job_id=label, readback_issue=issues[label]), ensure_ascii=False), flush=True)
    return issues


def finish(out, stage, jobs, issues):
    ready_files = {}
    states = Counter()
    keys = 0
    failures = []
    for job in jobs:
        label = job['year']
        ready_path = out / f'job_{label}' / 'RESULT_READY.json'
        if ready_path.is_file():
            result = read_ref(held_receipt(ready_path)['result'])['batches'][0]
            ready_files[label] = pin(ready_path)
            keys += result['actual_keys']
            states.update(result['states'])
            if result['native_exit']:
                failures.append(label)
    missing = sorted({j['year'] for j in jobs} - ready_files.keys())
    native_path = stage / 'native/scheduler_result.json'
    if not native_path.is_file():
        print(json.dumps(dict(status='WAIT_FOR_ORIGINAL_SCHEDULER_OR_RETAINED_FAILURE', ready=len(ready_files),
                              missing=missing, native_scheduler_result=False, keys=keys)), flush=True)
        return 1
    native = held_receipt(native_path)
    if native is None:
        return 1
    ok = not missing and not issues and not failures and len(native['results']) == len(jobs)
    status = PRODUCED if ok else PARTIAL
    target = out / 'production_summary.json'
    outer_path = out / 'outer_exit.json'
    outer = held_receipt(outer_path) if outer_path.is_file() else None
    summary = dict(status=status, actual_validated_keys=keys, states=dict(states),
                   annual=ready_files, failures=failures, missing_jobs=missing, issues=issues,
                   scheduler_result=pin(native_path), native_dispatch_exit=outer['native_exit'] if outer else None,
                   production_numeric_independent_acceptance=False, effect_calls=0)
    if not target.exists():
        save(target, summary)
    else:
        require(held_receipt(target) == summary, 'FROZEN_PRODUCTION_SUMMARY_DRIFT')
    done = out / 'RESULT_READY.json'
    if not done.exists():
        save(done, dict(result=pin(target)))
    print(json.dumps(dict(status=status, ready=len(ready_files), keys=keys, failures=failures,
                          missing=missing, issues=issues), ensure_ascii=False), flush=True)
    return int(not ok)


@contextmanager
def publication_owner(out):
    with (out / '.publication.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def run(old, adapter, collector, index, digest):
    root, value, wave, plan_root, ready, comparator = validate_controls(adapter, index, digest)
    jobs = fresh_jobs(adapter, index, digest, plan_root, wave)
    out, stage = locations(value, plan_root)
    require(not out.exists() and not stage.exists(), 'STARTED_WAVE_USE_COLLECT_NO_IMPLICIT_RETRY')
    require(shutil.disk_usage(HERE).free >= LIMITS['reserve_disk'] + 2 * LIMITS['year_output_cap'],
            'WAVE_DISK_RESERVE')
    out.parent.mkdir(exist_ok=True)
    out.mkdir()
    with publication_owner(out):
        frozen = save(out / 'preflight.json', dict(index=root, archive=value['archive'],
                      phase_archive=str(stage), jobs=jobs, expected_ready=ready, comparison=comparator,
                      prepared_body_opens_by_wrapper_before_dispatch=0, efficacy=False))
        command = [sys.executable, '-B', '-u', str(Path(__file__).resolve()), 'dispatch',
                   '--index', str(index), '--index-sha256', digest, '--binding-sha256', frozen['sha256']]
        child = subprocess.Popen(command, cwd=HERE)
        save(out / 'outer_start.json', dict(pid=child.pid, argv=command, phase_archive=str(stage), preflight=frozen))
        planned = job_plan(wave)
        helper = collector.support(stage)
        while child.poll() is None:
            collect_exits(old, collector, jobs, planned, out, stage, root, comparator, helper)
            time.sleep(3)
        code = child.wait()
        save(out / 'outer_exit.json', dict(pid=child.pid, native_exit=code, phase_archive=str(stage)))
        issues = collect_exits(old, collector, jobs, planned, out, stage, root, comparator, helper)
        return finish(out, stage, jobs, issues) or code


def recover_publication(old, adapter, collector, index, digest):
    root, value, wave, plan_root, _, comparator = validate_controls(adapter, index, digest)
    out, stage = locations(value, plan_root)
    # Reattach only to the exact owned run. No new A92 execution is authorized here.
    with publication_owner(out):
        start = held_receipt(out / 'outer_start.json')
        require(start is not None and start['phase_archive'] == str(stage)
                and path_of(start['preflight']) == out / 'preflight.json', 'NO_OWNED_WAVE_RUN')
        binding = read_ref(start['preflight'])
        require(doc(stage / 'execution_binding.json', start['preflight']['sha256']) == binding
                and binding['index'] == root and binding['comparison'] == comparator, 'RECOVERY_BINDING_DRIFT')
        jobs = binding['jobs']
        require([j['year'] for j in jobs] == [p['job_id'] for p in wave['ordered_jobs']],
                'RECOVERY_JOB_SCOPE_DRIFT')
        issues = collect_exits(old, collector, jobs, job_plan(wave), out, stage, root, comparator)
        return finish(out, stage, jobs, issues)


def main():
    require(sys.flags.optimize == 0, 'USE_NORMAL_PYTHON_FOR_FROZEN_ASSERT_CONTRACTS')
    parser = ArgumentParser()
    commands = parser.add_subparsers(dest='mode', required=True)
    p = commands.add_parser('prepare')
    p.add_argument('--config', type=Path, required=True)
    p.add_argument('--config-sha256', required=True)
    for mode in ('check', 'run', 'collect', 'dispatch'):
        p = commands.add_parser(mode)
        p.add_argument('--index', type=Path, required=True)
        p.add_argument('--index-sha256', required=True)
        if mode == 'dispatch':
            p.add_argument('--binding-sha256', required=True)
    args = parser.parse_args()
    old, adapter, collector = components()
    if args.mode == 'prepare':
        prepare(adapter, args.config, args.config_sha256)
        return 0
    index, digest = args.index, args.index_sha256
    if args.mode == 'dispatch':
        return dispatch(adapter, index, digest, args.binding_sha256)
    if args.mode == 'run':
        return run(old, adapter, collector, index, digest)
    if args.mode == 'collect':
        return recover_publication(old, adapter, collector, index, digest)
    _, value, wave, plan_root, ready, comparator = validate_controls(adapter, index, digest)
    jobs = fresh_jobs(adapter, index, digest, plan_root, wave)
    print(json.dumps(dict(archive=value['archive'], jobs=len(jobs), keys=wave['expected_keys'],
              independent_expected_ready=ready, comparison_policy=comparator, actual_formula_calls=0),
              ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
