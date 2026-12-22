"""Once-only STC supplement for the frozen 2010/44 validation sample."""
from collections import Counter, defaultdict
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import oracle
import plan
from stc_reference import series

PARENT = {
    'delivery_manifest.json': 'f33b31fba717247693b5acc99cb588fe080ed70e72b8995c25efe6fed8288431',
    'EXPECTED_READY.json': 'c2bdb46b6d5eab56e907fc81857de345d66442fa2d93a9be16b64e87d8d604dd',
    'PRESPECIFIED_READY.json': '27abc443583ac12e8f3f9f8e862356f2a091e8a94592b37da9b03c3f621e4a4b',
}
METHODS = {
    'A_STC有理目标与分支证书_v11_retry_v3/MATHEMATICAL_CERTIFICATE.md':
        '5fd3dc680e5cf123e586872e075353d9dc08891458532b74c7cd6f948b2ac95c',
    'A_STC有理目标与分支证书_v11/kernel.py':
        '7b83e5c11f92982619e1a9879d3d88a80f8fae896d3c469f133884dd572c5992',
    'A_STC证书边界修复_v22/interval_export.py':
        '682f875a6fcb8edce429a807ae7ca01fb350efd72f296bcf325a9a1b8ec291b5',
    'A_STC证书边界修复_v22/stc_export.py':
        '763e06cb3116708ea571205c98afa593520454ce620a70751918b93a4ea35833',
}
QUOTE_BYTES = 45_300_050
PROFILE = 'PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE'


def pinned(path, expected):
    contents, pin = plan.read(path)
    plan.need(pin['sha256'] == expected, 'SUPPLEMENT_PIN:' + path.name)
    return contents, pin


def order_and_compute(pre_spec, old, dates, clocks, frames, core):
    positions = {date: i for i, date in enumerate(dates)}
    requests = defaultdict(list)
    results = {}
    for coordinate in pre_spec['coordinates']:
        native, day, seed = (coordinate[k] for k in ('native', 'day', 'indexed_first_day'))
        key = day, f'SHARADAR:{native}', 'TALIB::STC', 'outReal'
        prior = old[key]
        cutoff = datetime.fromisoformat(pre_spec['appointments'][day]['score_at'])
        gate = oracle.derive(plan.STC, native, day, seed, dates, positions,
                             frames[native], clocks, cutoff, core)
        leaves = gate.pop('dependencies')
        plan.need(all(gate[k] == prior[k] for k in gate)
                  and plan.digest(leaves) == prior['ordered_dependency_sha256']
                  and len(leaves) == prior['dependency_count']
                  and cutoff.isoformat() == prior['signal_available_at']
                  and clocks[day].isoformat() == prior['qualification_asof_at'],
                  'EXACT_RECONSTRUCTION_OF_ORIGINAL_STC_BOUNDARY:' + str(key))
        record = {k: prior[k] for k in ('key', 'reason_labels', 'profile', 'signal_available_at',
                  'qualification_asof_at', 'actual_available_at', 'actual_published_at',
                  'ordered_dependency_sha256', 'dependency_count', 'seed_date',
                  'seed_boundary_is_ipo', 'prefix_bars', 'latest_input_available_at')}
        record['prior_state'] = prior['state']
        results[key] = record
        if gate['stc_numeric_pending']:
            plan.need(all(leaf[3] == 'FINITE' for leaf in leaves), 'ALL_REQUIRED_CLOSES_READY')
            requests[native].append((record, [leaf[0] for leaf in leaves]))
        else:
            record.update(state=gate['state'], expected=None, reason_code=gate['reason_code'])
    for native, endpoints in requests.items():
        longest = max((prefix for _, prefix in endpoints), key=len)
        for _, prefix in endpoints:
            plan.need(longest[:len(prefix)] == prefix, 'SAME_NATIVE_ORDERED_SEED_PREFIX')
        prices = [frames[native][day]['close'] for day in longest]
        derived = series(prices, {len(prefix)-1 for _, prefix in endpoints})
        for record, prefix in endpoints:
            record.update(derived[len(prefix)-1])
    return list(results.values())


def main():
    plan.need(not (HERE/'SUPPLEMENT_QUOTE_READ_STARTED.json').exists()
              and not (HERE/'STC_SUPPLEMENT_READY.json').exists(),
              'SECOND_READ_PERMITTED_ONCE_KEEP_FAILED_ATTEMPT')
    plan.need(shutil.disk_usage(HERE).free >= 8*2**30 + 64*plan.MIB, 'DISK_RESERVE_BEFORE_READ')
    parent = {name: pinned(HERE.parent/name, sha) for name, sha in PARENT.items()}
    orig = json.loads(parent['delivery_manifest.json'][0])
    pre_spec = json.loads(parent['PRESPECIFIED_READY.json'][0])
    expected = json.loads(parent['EXPECTED_READY.json'][0])
    plan.need(orig['expected'] == parent['EXPECTED_READY.json'][1]
              and orig['frozen_before_body'] == parent['PRESPECIFIED_READY.json'][1]
              and orig['quote_container_opens'] == 10 and len(expected['expected_rows']) == 42
              and expected['stc_independent_finite_value_count'] == 0, 'UNCHANGED_PARENT_EVIDENCE')
    old = {tuple(row['key']): row for row in expected['stc_boundary_and_certificate_only']}
    pre_keys = [[row['day'], f"SHARADAR:{row['native']}", plan.STC, 'outReal']
                for row in pre_spec['coordinates']]
    plan.need(len(old) == len(pre_keys) == 14 and set(map(tuple, pre_keys)) == set(old)
              and all(row['profile'] == PROFILE for row in old.values())
              and Counter(row['state'] for row in old.values()) ==
              {'PENDING_CERTIFICATE_NUMERIC_INDEPENDENT': 11, 'SOURCE_NULL': 3},
              'EXACT_ORIGINAL_14_STC_COORDINATES')
    methods = [pinned(plan.NUM/name, sha)[1] for name, sha in METHODS.items()]
    adoption, meta = plan.controls()
    plan.need(pre_spec['quote_parts'] == meta['parts'] and len(meta['parts']) == 10
              and sum(ref['bytes'] for ref in meta['parts']) == QUOTE_BYTES
              and adoption['method_profiles']['stc_explicit'] == PROFILE,
              'ADOPTED_PRICE_PROJECTION_and_STC_PROFILE')
    clocks = plan.calendar(meta)
    index = plan.document(meta['native_index'])
    frame = oracle.load_public(oracle.C89, oracle.C89_SHA, '_stc_supplement_c89_frame_hash')
    core = oracle.load_public(oracle.B129, oracle.B129_SHA, '_stc_supplement_b129_quote_gate')
    oracle.pa.set_cpu_count(2)
    oracle.pa.set_io_thread_count(2)
    plan.store(HERE/'SUPPLEMENT_QUOTE_READ_STARTED.json', {
        'pid': os.getpid(), 'sample_key_sha256': plan.digest(pre_keys), 'quote_parts': meta['parts'],
        'prior_parent_quotes_already_opened_once': 10, 'raw_source_reads': 0, 'effects': False})
    audited, ready = [], None
    try:
        frames, audited = oracle.read_selected(meta, pre_spec, index, clocks, frame)
        plan.need(sum(frame['decoded_bytes'] for frame in audited) <= 256*plan.MIB,
                  'SUPPLEMENT_ARROW_DECODE_CAP')
        results = order_and_compute(pre_spec, old, list(clocks), clocks, frames, core)
        plan.need([r['key'] for r in results] == pre_keys
                  and all(r['state'] == 'SOURCE_NULL' for r in results if r['prior_state'] == 'SOURCE_NULL')
                  and plan.peak_rss() < 1024*plan.MIB, 'EXACT_KEYS_MISSING_RETENTION_AND_RSS')
        counts = dict(Counter(row['state'] for row in results))
        ready = {
            'status': 'FROZEN_STC_SAMPLE_EXPECTED_AND_INDEPENDENT_CERTIFICATE', 'year': 2010, 'bucket': 44,
            'effect_tests': False, 'actual_producer_outputs_read': 0, 'parent_rows_unchanged': 42,
            'parent': {name: pin for name, (_, pin) in parent.items()}, 'method_code_and_spec_pins': methods,
            'sample_key_sha256': plan.digest(pre_keys), 'stc_profile': PROFILE,
            'prespecified_samples': 14, 'original_unresolved_numeric_candidates': 11,
            'counts': counts, 'expected_rows': results, 'actual_wire_checker': 'stc_reference.check_result_certificate',
            'math': {'ema_periods': [23,50], 'stochastic_windows': [10,10],
                     'smoothing': '1/2', 'first_output_ordinal': 67, 'fixed_certificate_bits': 256,
                     'independent_outward_decimal_fractional_places': 320, 'input_promotion': 'exact_from_binary64',
                     'left_boundary': 'first_proved_native_snapshot_observation_not_IPO', 'missing_prefix_reset': False},
        }
    finally:
        reads = [ref for ref in plan.LEDGER if ref['role'] == 'prepared_quote_part']
        ledger = plan.store(HERE/'read_ledger.json', {
            'pid': os.getpid(), 'events': plan.LEDGER, 'verified_frames': audited,
            'prior_parent_ledger': expected['read_ledger'],
            'reading_class': 'SECOND_SEPARATELY_ADOPTED_READ_OF_DERIVED_QUOTE_FILES',
            'new_quote_file_opens': len(reads), 'new_quote_bytes': sum(ref['bytes'] for ref in reads),
            'new_qualification_mask_opens': 0, 'raw_archive_opens': 0, 'production_result_opens': 0,
            'arrow_decoded_bytes': sum(frame['decoded_bytes'] for frame in audited),
            'peak_rss_bytes': plan.peak_rss(), 'arrow_cpu_threads': oracle.pa.cpu_count(),
            'arrow_io_threads': oracle.pa.io_thread_count(), 'effects': False})
    plan.need(len(reads) == 10 and [({k: ref[k] for k in ('path','bytes','sha256')}) for ref in reads]
              == meta['parts'] and all(ref['opens'] == 1 for ref in reads), 'EXACT_COMPLETED_SECOND_READ')
    ready['read_ledger'] = ledger
    pin = plan.store(HERE/'STC_SUPPLEMENT_READY.json', ready)
    print(json.dumps({'status': ready['status'], 'pid': os.getpid(), 'pin': pin, 'counts': ready['counts'],
                      'quote_bytes': QUOTE_BYTES, 'prior_quote_opens': 10, 'new_quote_opens': len(reads),
                      'verified_frames': len(audited), 'peak_rss_bytes': plan.peak_rss()},
                     ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
