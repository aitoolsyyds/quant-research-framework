"""Freeze receipts and a capacity scenario from verified metadata."""
from collections import Counter
from datetime import datetime, timezone
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import shutil

H = Path(__file__).resolve().parent
OUT = H / 'candidate_v1'
MIB = 1024 ** 2


def read(path):
    return json.loads(Path(path).read_bytes())


def write(path, value):
    data = (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + '\n').encode()
    path = Path(path)
    if path.exists():
        assert path.read_bytes() == data, f'D107_RECEIPT_CHANGED: {path}'
        return
    with path.open('xb') as output:
        output.write(data)


def pin(path):
    path = Path(path)
    data = path.read_bytes()
    return dict(path=str(path), bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def check_ledger(path, entries, terminal):
    started = []
    returned = []
    events = []
    with path.open() as stream:
        for raw in stream:
            row = json.loads(raw)
            event = row['event']
            events.append(event)
            if event in ('READ_STARTED', 'READ_RETURNED'):
                item = (row['path'], row['bytes'])
                if event == 'READ_STARTED':
                    started.append(item)
                else:
                    returned.append((*item, row['sha256']))
    expected = {(p['path'], p['bytes'], p['sha256']) for p in entries}
    assert len(expected) == len(entries) == len(returned) == len(started)
    assert expected == set(returned)
    assert {(p, n) for p, n, _ in returned} == set(started)
    assert events[0] == 'START' and events[-1] == 'COMPLETE'
    assert events.count(terminal) == 64 and 'FAILED' not in events
    return dict(files=len(expected), bytes=sum(n for _, n, _ in expected), committed_buckets=64,
                ledger=pin(path))


def main():
    plan = read(H/'input_plan.json')
    encoder = read(OUT/'encode_result.json')
    verifier = read(OUT/'verify_result.json')
    query = read(H/'sql_query_receipt.json')
    assert encoder['keys'] == verifier['keys'] == sum(query['full_states'].values()) == 419580
    assert encoder['source_count'] == query['projected_rows'] == 162
    assert verifier['mismatches'] == 0 and verifier['checked_all_fields']
    digest = encoder['typed_rows_sha256']
    assert digest == verifier['reference_typed_sha256'] == verifier['decoded_typed_sha256']
    runs = {}
    for step, receipt in [('encode', encoder), ('verify', verifier)]:
        run = read(H/(step + '_launch_receipt.json'))
        assert int((H/(step + '_native.exit')).read_text()) == 0
        assert run['pid'] == receipt['pid']
        runs[step] = dict(launch=run, terminal_evidence=pin(H/(step + '_terminal_receipt.json')),
                          actual_exit=0, result=pin(OUT/(step+'_result.json')),
                          peak_rss_bytes=receipt['peak_rss_bytes'], elapsed_seconds=receipt['elapsed_seconds'],
                          log=pin(H/(step + '_native.log')))
        assert receipt['actual_threads'] == [2, 2]
        assert receipt['peak_rss_bytes'] < plan['authority']['rss_cap_bytes']
        assert all(receipt[k] == 0 for k in ('prepared_709_body_reads', 'original_table_body_reads',
                                            'formula_calls', 'effects'))
    assert int((H/'query_native.exit').read_text()) == 0
    runs['query'] = dict(terminal_evidence=pin(H/'query_terminal_receipt.json'), actual_exit=0,
                         result=pin(H/'sql_query_receipt.json'), log=pin(H/'query_native.log'))
    bucket_commits = []
    new_pins = []
    by_type = Counter()
    dictionary_rows = Counter()
    for j, path_pin in enumerate(encoder['buckets']):
        path = OUT/'buckets'/f'bucket={j:02d}'/'commit.json'
        assert pin(path) == path_pin
        b = read(path)
        assert b['bucket'] == j and b['keys'] == plan['buckets'][j]['keys']
        for name, p in b['files'].items():
            path_data = path.parent/(name + '.parquet')
            assert str(path_data) == p['path'] and path_data.stat().st_size == p['bytes']
            new_pins.append(p)
            by_type[name] += p['bytes']
        dictionary_rows.update(b['dictionary_rows'])
        bucket_commits.append(b)
    assert len(new_pins) == verifier['new_table_files_read_once'] == 448
    assert sum(by_type.values()) == verifier['encoded_bytes_read']
    assert verifier['encoded_bytes_read'] + sum(p['bytes'] for p in encoder['buckets']) == encoder['payload_bytes']
    old = [i['input'] for b in plan['buckets'] for i in b['inputs']]
    runs['encode']['readback'] = check_ledger(OUT/'encode_ledger.jsonl', old, 'BUCKET_ENCODED')
    runs['verify']['readback'] = check_ledger(OUT/'verify_ledger.jsonl', old + new_pins, 'BUCKET_ROUNDTRIP')
    # The query receipt covers the facts tables only. The old and new SHA-bound passes are tracked separately.
    write(H/'execution_receipt.json', dict(status='D107_NATIVE_CALIBRATION_ZERO_MISMATCH',
            keys=encoder['keys'], canonical_typed_rows_sha256=digest, stages=runs,
            baseline_gzip_files_per_roundtrip_pass=len(old), baseline_gzip_bytes_per_pass=plan['input_bytes'],
            baseline_gzip_total_read_bytes=2*plan['input_bytes'], roundtrip_candidate_tables=len(new_pins),
            roundtrip_candidate_bytes=verifier['encoded_bytes_read'], date_scope='202012',
            raw_709_opens=0, original_tables=0, formulas=0, effects=0))
    write(H/'candidate_output_index.json', dict(status='D107_ROUNDTRIP_VERIFIED_COLUMNAR_CANDIDATE',
            phase='candidate only', keys=encoder['keys'], states=verifier['states'],
            bundle_bytes=encoder['payload_bytes'], parquet_bytes=sum(by_type.values()),
            bytes_by_type=by_type, dictionary_rows=dictionary_rows, bucket_commits=encoder['buckets'],
            files=new_pins, ordered_occurrence_slots=verifier['interned_path_occurrence_slots'],
            canonical_typed_rows_sha256=digest))

    historical_stat = H.parent/'D_财报162全历史计算与存储排程准备_v104'/'storage_stat_and_scenarios.json'
    d104 = read(historical_stat)
    count = d104['formula_full_keys']
    month_keys = encoder['keys']
    new_bytes = encoder['payload_bytes']
    orig_bytes = plan['input_bytes']
    density = Fraction(new_bytes, month_keys)
    incremental = math.ceil(density * (count-month_keys))
    temp = d104['temp_allowance_proposal_bytes']
    month_remaining = d104['MONTH61']['projected_remaining_data_bytes_upper_if_all_unaccepted_are_new']
    c100_remaining = d104['C100']['addl_run_bytes_linear']
    free = shutil.disk_usage(H).free
    reserve = plan['authority']['disk_reserve_bytes']
    competitor_forecast = month_remaining + c100_remaining
    headroom = free - reserve
    capacity = dict(status='D107_MEASURED_ONE_MONTH_DENSITY_LINEAR_FULL_HORIZON_SCENARIO',
        snapshot_utc=datetime.now(timezone.utc).isoformat(), d104_inputs=pin(historical_stat),
        calibration_keys=month_keys, full_2010_2025_keys=count, encoded_bundle_bytes=new_bytes,
        encoded_bundle_includes='448 Parquet files and 64 atomic commit receipts',
        complete_calibration_candidate_bytes=sum(p.stat().st_size for p in OUT.rglob('*') if p.is_file()),
        all_calibration_files_before_delivery_bytes=sum(p.stat().st_size for p in H.rglob('*') if p.is_file()),
        original_same_scope_gzip_payload_bytes=orig_bytes, original_bytes_per_key=orig_bytes/month_keys,
        observed_encoded_bytes_per_key=float(density), reduction_pct=100*(1-new_bytes/orig_bytes),
        encoded_full_horizon_linear_bytes=math.ceil(density*count),
        encoded_incremental_if_existing_202012_reused_bytes=incremental,
        physical_available_bytes=free, reserve_bytes=reserve, headroom_above_reserve_bytes=headroom,
        trial_temp_allowance_bytes=temp, margin_after_reserve_temp_and_fiscal_only_bytes=headroom-temp-incremental,
        d104_month61_remaining_scenario_bytes=month_remaining, d104_c100_remaining_scenario_bytes=c100_remaining,
        margin_after_reserve_temp_fiscal_and_competing_scenarios_bytes=headroom-temp-incremental-competitor_forecast,
        caveats=['202012 only. Different dependency density, version count and overlap can change compression.',
                 'Competing reservations are D104 scenarios, not current remaining-task measurements.',
                 'Current free space already reflects existing artifacts. Forecast never credits deletion of originals.',
                 'A 192-month production batch requires separate scope and capacity validation.'])
    write(H/'capacity_result.json',capacity)

    members={}
    for p in H.rglob('*'):
        if not p.is_file() or any(part == '__pycache__' for part in p.parts):
            continue
        name=str(p.relative_to(H))
        if name.startswith('candidate_v1/buckets/') or name in ('delivery_manifest.json','RESULT_READY.json'):
            continue
        members[name]=pin(p)
    write(H/'delivery_manifest.json',dict(status='D107_DELIVERY_FROZEN_PENDING_INDEPENDENT_READER',
        keys=encoder['keys'], sources=encoder['source_count'], canonical_typed_rows_sha256=digest,
        members=members, candidate_files=pin(H/'candidate_output_index.json'),
        execution_code_manifest=pin(H/'execution_code_manifest.json'),
        public_codec_ready=pin(H/'CODE_READY.json'), release=plan['release'],
        full_history_execution=False,effects=False))
    write(H/'RESULT_READY.json',dict(status='D107_202012_FULL_ROUNDTRIP_READY_FOR_INDEPENDENT_QA',
        delivery=pin(H/'delivery_manifest.json'), schema=pin(H/'schema.json'),
        index=pin(H/'candidate_output_index.json'), verify=pin(OUT/'verify_result.json'),
        capacity=pin(H/'capacity_result.json'), keys=encoder['keys'], canonical_typed_rows_sha256=digest))
    print('D107_DELIVERY',encoder['keys'],len(members),pin(H/'delivery_manifest.json')['sha256'],new_bytes,
          capacity['encoded_incremental_if_existing_202012_reused_bytes'],free,
          capacity['margin_after_reserve_temp_fiscal_and_competing_scenarios_bytes'])


if __name__ == '__main__':
    main()
