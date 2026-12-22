"""Explicit A REAL expected-grid metadata/row mapping, never a source-price reader."""
from datetime import date, datetime, timedelta
from pathlib import Path

OBSERVED_FIELDS = {
    'native_security_id', 'security_id', 'ticker', 'close', 'field_issue_mask',
    'bar_close_at', 'parquet_physical_ordinal', 'source_row_group',
    'source_row_offset', 'source_snapshot_id', 'source_file_id',
    'source_lastupdated_date', 'assumed_available_at', 'published_at',
    'available_at', 'availability_model_id', 'native_key_state',
    'purpose_field_quality_ready',
}
GRID_FIELDS = OBSERVED_FIELDS | {
    'session_date', 'calendar_bar_close_at', 'calendar_assumed_available_at',
    'origin', 'source_observation_present', 'available_by_signal', 'input_usable',
    'missing_or_invalid_reason', 'consecutive_usable_bars', 'finite_segment_id',
    'score_at', 'actual_published_at', 'actual_available_at',
}


def adapt_manifest(raw, policy, scope, fail):
    if raw.get('schema_version') == 'rsi-real-input.1':
        return raw
    fail(raw.get('status') == policy['accepted_input_manifest_status']
         and raw.get('origin') == 'REAL', 'A_REAL_READ_RESULT_REQUIRED')
    fail(raw.get('selected_ids') == [int(s.split(':')[1]) for s in policy['security_ids']],
         'A_FIXED_NATIVE_SELECTION_CHANGED')
    fail(raw.get('source_snapshot') == policy['snapshot_id']
         and raw.get('availability_model') == policy['availability_model_id']
         and raw.get('score_at') == policy['signal_available_at'],
         'A_SNAPSHOT_MODEL_SIGNAL_CHANGED')
    counts = raw.get('per_ID_counts', {})
    fail(set(counts) == {s.split(':')[1] for s in policy['security_ids']}
         and all(type(n) is int and 0 <= n <= policy['expected_sessions'] for n in counts.values()),
         'A_SOURCE_COUNTS')
    fail(raw.get('observed_rows') == sum(counts.values())
         and raw.get('grid_rows') == policy['expected_sessions'] * len(counts)
         and raw.get('RSI_values_computed') == 0, 'A_GRID_DENOMINATOR_OR_INPUT_NOT_RAW')
    for key in ['price_packet', 'observed_packet']:
        ref = raw.get(key, {})
        fail(set(ref) == {'path', 'bytes', 'sha256'}
             and Path(ref['path']).resolve().is_relative_to(Path(policy['input_root']).resolve()),
             'A_EXPLICIT_PACKET_BINDING')
    dataset = dict(raw['price_packet'], rows=raw['grid_rows'], columns=sorted(GRID_FIELDS))
    return {
        'schema_version': 'rsi-real-input.1', 'origin': 'REAL', 'scope': scope,
        'qualification_month': policy['score_period'],
        'selection_proof': {'security_ids': policy['security_ids'], 'rule': policy['selection_rule']},
        'expected_sessions_per_security': policy['expected_sessions'],
        'snapshot_id': raw['source_snapshot'],
        'rows_by_security': {s: policy['expected_sessions'] for s in policy['security_ids']},
        'source_rows_by_security': {'SHARADAR:' + s: n for s, n in counts.items()},
        'datasets': [dataset],
        'calendar': dict(policy['calendar_reference'], rows=policy['expected_sessions']),
        'input_layout': 'A_EXPECTED_GRID_REAL_V1',
        'observed_packet_provenance_only': raw['observed_packet'],
    }


def adapt_row(row, policy, fail):
    fail(set(row) == GRID_FIELDS and row['origin'] == 'REAL', 'A_GRID_POSITIVE_SCHEMA_OR_ORIGIN')
    present = row['source_observation_present']
    fail(type(present) is bool, 'A_GRID_PRESENCE_BOOL')
    d = row['session_date']
    if isinstance(d, datetime):
        fail(d.hour == d.minute == d.second == d.microsecond == 0
             and getattr(d, 'nanosecond', 0) == 0
             and (d.tzinfo is None or d.utcoffset() == timedelta(0)), 'A_SESSION_LABEL_NOT_MIDNIGHT')
        d = d.date()
    fail(type(d) is date, 'A_SESSION_LABEL_DATE_TYPE')
    fail(row['published_at'] is None and row['available_at'] is None
         and row['actual_published_at'] is None and row['actual_available_at'] is None,
         'ACTUAL_PUBLICATION_TIME_MUST_REMAIN_UNKNOWN')
    if present:
        fail(row['source_snapshot_id'] == policy['snapshot_id']
             and row['source_file_id'] == policy['source_file_id']
             and row['availability_model_id'] == policy['availability_model_id']
             and type(row['purpose_field_quality_ready']) is bool, 'A_SOURCE_SNAPSHOT_MODEL_QUALITY')
    else:
        fail(row['parquet_physical_ordinal'] is None and row['field_issue_mask'] is None,
             'A_ABSENT_SLOT_HAS_SOURCE_LOCATOR')
    return {
        'security_id': row['security_id'], 'permaticker': row['native_security_id'],
        'date': d, 'close': row['close'], 'field_issue_mask': row['field_issue_mask'],
        'source_row_id': row['parquet_physical_ordinal'],
        'snapshot_id': policy['snapshot_id'], 'bar_close_at': row['bar_close_at'],
        'assumed_available_at': row['assumed_available_at'], 'origin': 'REAL',
        'source_present': present, 'purpose_ready': row['purpose_field_quality_ready'] if present else False,
    }
