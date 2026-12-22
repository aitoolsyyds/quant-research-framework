"""D86 prepared History2 calculation. Future REAL entry requires the exact run release."""
import argparse
from collections import Counter
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import traceback
from types import ModuleType

import pyarrow as pa

from observed import calculate_observed

HERE = Path(__file__).resolve().parent
D83 = HERE.parent / 'D_History2四锚点生产接入_v83'
D84 = HERE.parent / 'D_History2四锚点32键实际试点_v84'
CTL = HERE.parents[2] / '中控/新中控接手_2026-12-01'
CONFIG = CTL / 'HISTORY2可观测参考子池版本_事前配置_v1.json'
CONTROL_READS = []


def control(path, expected=None):
    data = path.read_bytes()
    pin = dict(path=str(path), bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    CONTROL_READS.append(pin)
    if expected is not None and (pin != expected if isinstance(expected, dict) else pin['sha256'] != expected):
        raise ValueError('EXACT_CONTROL_PIN: ' + str(path))
    return pin, data


def controls():
    config_pin, config_raw = control(CONFIG, '3b437bd70a2797d6cec53d3797d4289e911b181d630846fd5245b6bcfedaf524')
    config = json.loads(config_raw)
    _, proposal = control(Path(config['proposal_source']), config['proposal_sha256'])
    if (json.loads(proposal) != config['proposal'] or config['actual_new_prepared_read_released'] is not False
            or config['label_ic_effect_authorized'] is not False or config['variant_key_required'] is not True):
        raise ValueError('EXACT_ADOPTED_PRECOMPUTATION_CONFIG')
    expected = 'abe711cdb4485d024cef48350e4c6cb332e921044acfc3dedd4cb52851da6934'
    baseline_pin, baseline_raw = control(D84 / 'delivery_manifest.json', expected)
    baseline = json.loads(baseline_raw)
    d83pin = baseline['source_producer']
    _, raw = control(Path(d83pin['path']), d83pin)
    producer = json.loads(raw)
    p = baseline['immutable_source_plan']
    _, raw = control(Path(p['path']), p)
    plan = json.loads(raw)
    prepared = plan['prepared_readset']
    _, raw = control(Path(prepared['path']), prepared)
    readset = json.loads(raw)
    paths = [readset['roster'], *readset['references'], *(f for v in readset['ordered_tape_parts'].values()
                                                       for f in v['tapes'].values())]
    if (len(plan['target_keys']) != 32 or len(readset['nodes']) != 69 or
            len(paths) != len({v['path'] for v in paths}) or len(paths) != 535 or
            sum(v['bytes'] for v in paths) != 39140529):
        raise ValueError('EXACT_32_TARGETS_69_NODES_AND_535_PREPARED_MEMBERS')
    versions_by_name = config['proposal']['scope']['version_names']
    versions = {'OSAP:2026.10:' + k: v for k, v in versions_by_name.items()}
    refs = {Path(x['path']).stem: dict(manifest=baseline_pin, anchor_part=x) for x in baseline['linked_parts']}
    if set(refs) != set(plan['anchors']):
        raise ValueError('STRICT_ANCHOR_REFERENCES')
    pins = dict(adopted_config=config_pin, strict_baseline=baseline_pin, D83_producer=d83pin,
                target_plan=p, prepared_readset=prepared)
    return pins, producer, plan, readset, paths, versions, refs


def legacy(producer, fixtures=False):
    to_load = [('make_plan', 'make_plan.py'), ('history2', 'history2.py'), ('run', 'run.py')]
    if fixtures:
        to_load.append(('test_history2', 'test_history2.py'))
    old = {name: sys.modules.get(name) for name, _ in to_load}
    loaded = {}
    try:
        for name, filename in to_load:
            pin = producer['members'][filename]
            path = D83 / filename
            _, raw = control(path, pin)
            mod = ModuleType(name)
            mod.__file__ = str(path)
            sys.modules[name] = loaded[name] = mod
            exec(compile(raw, str(path), 'exec'), mod.__dict__)
        return loaded
    finally:
        for name, prior in old.items():
            if prior is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = prior


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--release-sha256', required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    if args.release.resolve() != args.release or args.release.parent != CTL:
        parser.error('Expected the exact controller calculation release path')
    receipt_pin, raw = control(args.release, args.release_sha256)
    receipt = json.loads(raw)
    pins, producer, plan, readset, paths, versions, refs = controls()
    m, raw = control(HERE / 'delivery_manifest.json', receipt['D86_delivery_manifest_sha256'])
    manifest = json.loads(raw)
    runtime_control = {name: control(HERE / name, manifest['members'][name])[1]
                       for name in ('observed.py', 'run_observed.py', 'execution_plan.json')}
    frozen = json.loads(runtime_control['execution_plan.json'])
    caps = frozen['caps']
    if (receipt['status'] != 'D86_EXACT_OBSERVED_HISTORY2_REAL32_PREPARED_RELEASED' or
            receipt['pins'] != pins or frozen['pins'] != pins or receipt['caps'] != caps or
            receipt['prepared_objects'] != len(paths) or receipt['original_source_reads'] != 0 or
            receipt['expected_keys'] != 32 or receipt['output_variants'] != versions or
            receipt['label_effect_authorized'] is not False):
        raise ValueError('EXACT_OBSERVED_ONLY_CALCULATION_SCOPE')
    out = args.out
    if (out.resolve() != out or out.parent != HERE or out.exists() or out.is_symlink() or
            shutil.disk_usage(HERE).free < caps['disk_reserve_bytes'] + caps['output_bytes']):
        raise ValueError('EXCLUSIVE_OUTPUT_AND_RESERVE')
    pa.set_cpu_count(caps['threads'])
    pa.set_io_thread_count(caps['threads'])
    modules = legacy(producer)
    engine, original = modules['history2'], modules['run']
    service = original.load_service(plan)
    math = engine.history_components(plan['code'])
    # The reused parser and module loader each read their explicitly pinned code once.
    delegated = [plan['code'][k] for k in ('provider', 'prepared', 'orchestrator',
                                          'context', 'predictors', 'rd_policy')]
    bootstrap = sum(p['bytes'] for p in (*CONTROL_READS, *delegated))
    if not 0 < bootstrap < caps['control_bytes']:
        raise ValueError('BOOTSTRAP_CONTROL_CAP')
    out.mkdir()
    active, raw_audit, audit_anchor = None, None, None
    audit_records = 0

    def total_output():
        return sum(f.stat().st_size for f in out.iterdir() if f.is_file())

    def budget():
        if original.rss() > caps['rss_bytes'] or total_output() > caps['output_bytes']:
            raise ValueError('OBSERVED_OUTPUT_OR_RSS_CAP')

    def write(name, obj):
        data = original.payload(obj)
        if total_output() + len(data) > caps['output_bytes']:
            raise ValueError('OBSERVED_OUTPUT_CAP')
        pending = out / (name+'.pending')
        with pending.open('xb') as fp:
            fp.write(data)
        pending.rename(out/name)

    def audit(record):
        nonlocal active, raw_audit, audit_anchor, audit_records
        period = record['anchor']
        if active is None:
            pending = out / (period+'.reference.jsonl.gz.pending')
            raw_audit = pending.open('xb')
            active = gzip.GzipFile(filename='', mode='wb', fileobj=raw_audit, mtime=0)
            audit_anchor = period
        if period != audit_anchor:
            raise ValueError('AUDIT_ANCHOR_MISMATCH')
        active.write(original.payload(record))
        audit_records += 1
        boundary = record['kind'] == 'PRE_MATH_BOUNDARY'
        if boundary or audit_records % 256 == 0:
            active.flush()
            raw_audit.flush()
            if boundary:
                os.fsync(raw_audit.fileno())
            budget()

    def close_audit():
        nonlocal active, raw_audit
        if active is not None:
            try:
                active.close()
            finally:
                raw_audit.close()
                active, raw_audit = None, None

    def checkpoint(period, rows):
        close_audit()
        budget()
        write(period+'.json', original.pack_anchor(rows))
        pending = out / (period+'.reference.jsonl.gz.pending')
        if pending.exists():
            pending.rename(out/(period+'.reference.jsonl.gz'))
        print('D86_ANCHOR_COMMITTED', period, original.rss(), flush=True)

    with (out/'read_ledger.jsonl').open('x') as log:
        reader = service.BoundReader(dict(caps, control_bytes=caps['control_bytes']-bootstrap), log)
        service.event(log, dict(status='STARTED_D86_EXACT_PREPARED_ONCE', pid=os.getpid(), receipt=receipt_pin,
                                D86_manifest=m, expected_keys=32, control_bootstrap_bytes=bootstrap,
                                control_bootstrap_pins=CONTROL_READS+delegated))
        print('STARTED_D86_EXACT_PREPARED_ONCE', os.getpid(), flush=True)
        try:
            provider = service.collect(readset, reader, log)
            with localcontext() as dc:
                dc.prec = 80
                dc.rounding = ROUND_HALF_EVEN
                rows, costs = calculate_observed(engine, provider, plan, math, versions, refs, audit, checkpoint)
            write('results.json', dict(status='D86_CONDITIONAL_RAW_CALCULATION_PENDING_INDEPENDENT_QA',
                 keys=len(rows), variant_keys=versions, reference_accounts=costs,
                 value_states=dict(Counter(r['value_status'] for r in rows)),
                 strict_original_preserved=True, conditional_point_in_time=True,
                 strict_actual_publication_claim=False, full_nasdaq_reference_claim=False,
                 independent_alphas_added=0, prepared_reads=reader.total, prepared_objects=len(reader.seen),
                 control_bytes=bootstrap+reader.control, control_bootstrap_bytes=bootstrap,
                 provider_control_bytes=reader.control, peak_rss_bytes=original.rss(), original_source_reads=0,
                 label_effect_calls=0))
        except BaseException:
            close_audit()
            service.event(log, dict(status='D86_FAILED_RETAINED', prepared_reads=reader.total,
                                    attempts=len(reader.seen), traceback=traceback.format_exc(), auto_retry=False))
            raise


if __name__ == '__main__':
    main()
