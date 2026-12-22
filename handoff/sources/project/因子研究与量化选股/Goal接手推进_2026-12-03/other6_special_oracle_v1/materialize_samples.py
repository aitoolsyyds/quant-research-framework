"""Sample input projection via existing Frames; real payload reads require a parent release.

This file does not import or call production formula operators or kernels.
"""
from contextlib import ExitStack
from datetime import date, datetime, timedelta
from hashlib import sha256
from math import isfinite
from pathlib import Path
import argparse
import json
import os
import resource
import shutil
import sys

from oracle_adapter import FIELDS, aware, frozen_module, require

HERE = Path(__file__).resolve().parent
FROZEN_ORACLE_HOME = HERE


def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def document(ref):
    path = Path(ref['path'])
    raw = path.read_bytes()
    actual = dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())
    require(path.resolve() == path and actual == ref, 'INPUT_CONTROL_PIN')
    return json.loads(raw)


def scalar(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and not isfinite(value):
        return {'nonfinite_float': repr(value)}
    return value


def narrow_index(index, lower, upper, parts, expected_frames):
    observations = {}
    frames = []
    for native, info in index['observations'].items():
        selected = [w for w in info['windows'] if w['day_end'] >= lower and w['day_start'] <= upper]
        observations[native] = dict(info, windows=selected)
        frames.extend(selected)
    require(len(frames) == expected_frames and
            len({(w['path'], w['cache_row_group']) for w in frames}) == len(frames), 'EXACT_FRAME_METADATA_SCOPE')
    require({w['path'] for w in frames} == {p['path'] for p in parts}, 'EXACT_CONTAINER_METADATA_SCOPE')
    return dict(index, observations=observations)


def preflight():
    ready = json.loads((HERE/'READY.json').read_bytes())
    plan = document(ready['first_bucket_plan'])
    samples = document(ready['sample_plan'])
    require(ready['full_keys'] == plan['output_keys'] and samples['sample_count'] == 84 and
            len({tuple(r['key']) for r in samples['samples']}) == 84, 'EXACT_REVIEWED_SAMPLE_COORDINATES')
    for ref in ready['controls'] + ready['code']:
        document(ref) if Path(ref['path']).suffix == '.json' else require(pin(Path(ref['path'])) == ref, 'FROZEN_SOURCE_PIN')
    index = document(plan['native_index'])
    require(index['blocking_input_issues'] is False and not index['native_coverage_unresolved'] and
            not index['duplicate_native_date_rows'], 'PREPARED_INDEX_UNRESOLVED')
    narrowed = narrow_index(index, plan['scope']['calendar_start'], plan['scope']['last_session'],
                            plan['parts'], plan['exact_candidate_frame_count'])
    for ref in [plan['qual_npz'], *plan['parts']]:
        require(Path(ref['path']).stat().st_size == ref['bytes'], 'PREPARED_SIZE_DRIFT')
    return ready, plan, samples, narrowed


def materialize(release_ref, output):
    ready, plan, samples, index = preflight()
    release = document(release_ref)
    require(release['status'] == 'RELEASED_OTHER6_84_SAMPLE_PROJECTION' and
            release['stage'] == 'calculation_correctness_only' and release['efficacy_authorized'] is False and
            release['plan'] == ready['first_bucket_plan'] and release['samples'] == ready['sample_plan'],
            'PARENT_REVIEWED_PROJECTION_RELEASE_REQUIRED')
    for name in ('materialize_samples.py','oracle_adapter.py'):
        require(release['code'][name] == pin(FROZEN_ORACLE_HOME/name), 'RELEASED_LOCAL_CODE_PIN')
    require(output.resolve() == output and output.is_relative_to(HERE) and not output.exists(), 'NEW_OWNED_PROJECTION_OUTPUT')
    require(shutil.disk_usage(HERE).free >= 8*2**30 + 64*2**20, 'DISK_RESERVE')
    carrier = frozen_module(plan['code']['carrier'], '_other6_existing_frames_only')
    frame = frozen_module(plan['code']['frame'], '_other6_existing_frame_hash_only')
    cal_module = frozen_module(plan['code']['calendar'], '_other6_existing_public_calendar_only')
    calendar_ref = plan['calendar']
    calendar_path = Path(calendar_ref['path'])
    calendar_raw = calendar_path.read_bytes()
    require(dict(path=str(calendar_path),bytes=len(calendar_raw),sha256=sha256(calendar_raw).hexdigest()) == calendar_ref, 'PUBLIC_CALENDAR_PIN')
    calendar = cal_module.as_sessions(calendar_raw)
    calendar = [r for r in calendar if plan['scope']['calendar_start'] <= r['date'] <= plan['scope']['last_session']]
    dates = [r['date'] for r in calendar]
    require(dates == sorted(set(dates)), 'PUBLIC_CALENDAR_ORDER')
    qualification = document(plan['qual_index'])
    appointments = {r['observation_session']:r for r in qualification['appointments']}
    require(len(appointments) == len(qualification['appointments']) == plan['scope']['observations'], 'QUALIFICATION_APPOINTMENT_AXIS')
    target = document(ready['targets'])['targets']
    grouped = {}
    projected_samples = []
    for sample in samples['samples']:
        day, native, sid, component = sample['key']
        require(day in target[str(native)] and component == 'raw', 'SAMPLE_IS_DECLARED_ELIGIBLE_OUTPUT')
        position = dates.index(day)
        require(position >= sample['window_sessions'] - 1, 'SAMPLE_PREWARM')
        appointment = appointments[day]
        own_clock = calendar[position]['ready_at']
        require(aware(appointment['qualification_asof_at']) == aware(appointment['quote_ready_at']) == aware(own_clock)
                and aware(appointment['score_at']) == aware(own_clock)+timedelta(seconds=1)
                and appointment['actual_available_at'] is appointment['actual_published_at'] is None,
                'SAMPLE_QUALIFICATION_CLOCK')
        selected = grouped.setdefault(native, set())
        selected.update(dates[position-sample['window_sessions']+1:position+1])
        projected_samples.append(dict(sample, qualification_model_at=appointment['qualification_asof_at'],
                                      signal_available_at=appointment['score_at']))
    physical = {}
    columns = ['native_security_id','source_namespace_id','source_row_id','date','field_issue_mask',
               'assumed_available_at','published_at','available_at', *FIELDS,
               *[f+'_purpose_quality_ready' for f in FIELDS], *[f+'_domain_ready' for f in FIELDS]]
    with ExitStack() as stack:
        frames = carrier.Frames(plan, index, stack, frame, 64*2**20)
        for native, requested_dates in sorted(grouped.items()):
            seen = str(native) in index['observations']
            absent = native in index['natives_without_observations']
            require(seen != absent, 'UNKNOWN_OR_CONFLICTING_NATIVE_CENSUS')
            raw = frames.native(native, max(requested_dates))
            rows = {}
            ordinals = set()
            for row in raw:
                day = row['date'].isoformat()
                ordinal = row['source_row_id']
                require(type(ordinal) is int and ordinal >= 0 and ordinal not in ordinals and
                        row['native_security_id'] == native and row['source_namespace_id'] == (2 if native in {641563,641950} else 1) and
                        row['available_at'] is row['published_at'] is None and
                        ('origin' not in row or row['origin'] == 'REAL'), 'PHYSICAL_ROW_IDENTITY_OR_ACTUAL_CLOCK')
                ordinals.add(ordinal)
                if day in requested_dates:
                    require(day not in rows, 'DUPLICATE_PROJECTED_NATIVE_DATE')
                    rows[day] = {field:scalar(row[field]) for field in columns}
            physical[str(native)] = dict(native=native, covered=seen or absent, origin='REAL', rows=rows,
                input_manifest_sha256=plan['native_index']['sha256'],
                missing_dates=sorted(requested_dates-set(rows)), missing_witness='ACCEPTED_NATIVE_CENSUS',
                census=plan['census'], native_index=plan['native_index'])
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == 'darwin' else 1024)
            require(peak <= 2**30, 'PROJECTION_RSS_CAP')
        reads = frames.reads
        used_frames = len(frames.used)
    projection = dict(status='OTHER6_84_SAMPLE_PROJECTION_PRODUCED_AWAITING_NATIVE_REVIEW',
        stage='calculation_correctness_only', efficacy_authorized=False, origin='REAL',
        plan=ready['first_bucket_plan'], samples=ready['sample_plan'], release=release_ref,
        source_specs=ready['source_specs'], calendar=calendar, sample_rows=projected_samples,
        physical=physical, prepared_reads=reads, used_frame_count=used_frames,
        source_archives_opened=0, production_results_opened=False, formula_execution=False,
        qualification_mask_body_opens=0, pid=os.getpid(), effects=False)
    raw = (json.dumps(projection,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
    require(len(raw) <= 64*2**20, 'PROJECTION_OUTPUT_CAP')
    with output.open('xb') as stream:
        stream.write(raw)
    return pin(output)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('preflight','materialize'))
    parser.add_argument('--release', type=Path)
    parser.add_argument('--release-sha256')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.action == 'preflight':
        preflight()
        print(json.dumps(dict(status='METADATA_ONLY_PREFLIGHT', payload_opens=0, formula_execution=False)))
    else:
        require(args.release is not None and args.release_sha256 and args.output is not None, 'EXPLICIT_RELEASE_AND_OUTPUT_REQUIRED')
        ref = pin(args.release)
        require(ref['sha256'] == args.release_sha256, 'RELEASE_SHA')
        print(json.dumps(materialize(ref,args.output)))


if __name__ == '__main__': main()
