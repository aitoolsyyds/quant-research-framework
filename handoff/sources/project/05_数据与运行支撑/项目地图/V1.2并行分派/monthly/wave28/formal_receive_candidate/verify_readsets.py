"""Validate the captured A/B file opens against the original signed input sets."""
from collections import Counter
from pathlib import Path
import os
import sys

from readback import HERE, JOB, KEYS, OUT, RUN, STATE, SCOPE, audit, checked, need, pin, read, seal


def main():
    verified = read(checked(read(JOB/'RESULT.json')['business']['month']['result']))
    year_ref = verified['year_readset']
    year = read(checked(year_ref))
    a_refs = year['prepared_payloads']
    references = year['public_references']
    b_refs = year['B_payloads']
    allowed = {Path(r['path']) for r in a_refs + references + b_refs}

    def scoped_audit(event, args):
        if event == 'open' and not isinstance(args[0], int):
            path = Path(args[0]).resolve()
            if path in allowed and not args[2] & (os.O_RDWR | os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                return
        audit(event, args)

    sys.addaudithook(scoped_audit)
    for ref in a_refs + references + b_refs:
        checked(ref)
    ready = read(checked(verified['ready']))
    a = ready['input_io']
    frames = {(a_refs[ordinal]['path'], row_group): (native, rows, start, end, digest)
              for native, ordinal, row_group, rows, start, end, digest in year['prepared_frames']}
    native_events = a['owned_native_events']
    multiplicities = Counter()
    footer = {}
    for entry in native_events:
        coord = entry['path'], entry['cache_rg']
        native, rows, start, end, digest = frames[coord]
        need(start <= year['native_date_caps'][str(native)], 'CACHE_GROUP_STARTS_AFTER_NATIVE_CAP')
        need(entry['logical_hash'] == digest and entry['observed_rows'] == rows
             and entry['selected_rows'] + entry['excluded_after_native_cap'] == rows, 'CACHE_READ_PIN_OR_ROW_CAP')
        need(0 <= entry['selected_rows'] <= rows
             and (end > year['native_date_caps'][str(native)] or entry['selected_rows'] == rows),
             'CACHE_ROW_CAP_ACCOUNTING')
        if entry['footer_bytes']:
            need(entry['footer_bytes'] > 0 and entry['path'] not in footer, 'CACHE_FOOTER_RECHARGED')
            footer[entry['path']] = entry['footer_bytes']
        multiplicities[coord] += 1
    a_raw_bytes = sum(e['encoded_body_bytes'] for e in native_events) + sum(footer.values())
    need(set(frames) == set(multiplicities) and len(frames) == 418 and len(native_events) == 781,
         'EXACT_A_WINDOW_SET')
    need(set(footer) == {r['path'] for r in a_refs} and ready['scope'] == SCOPE
         and a['scope_key_sha256'] == verified['full_key_sha256'] and a['counts']['new_keys'] == KEYS
         and a_raw_bytes == a['owned_cache_encoded_bytes']
         and sum(e['bytes_arrow'] for e in native_events) == a['owned_cache_arrow_bytes']
         and a['reference_cache_bytes'] == sum(r['bytes'] for r in references)
         and a['original_quote_opens'] == a['emitted_intermediate_gzip'] == 0, 'A_ACTUAL_READ_TOTALS')
    b_path = STATE/'check-001/month61_readset.json'
    b = read(checked(verified['B_report']))
    b_plan = read(b_path)
    allowed_b = {r['path']: r for r in b_refs}
    need({r['path']: r for r in b_plan['expected_files']} == allowed_b, 'B_EXPECTATION_SET')
    events = b['real_output_and_oracle_read_events']
    expected = {
        r['path']: r | {'opens': 1, 'role': role}
        for field, role in [('expected_files','current_payload'), ('actual_files','current_payload'), ('actual_commits','control')]
        for r in b_plan[field]
    }
    need(len(events) == len(expected) == 194 and {r['path']: r for r in events} == expected
         and pin(b_path)['sha256'] == b['readset_sha256'], 'EXACT_B_FILE_OPENS')
    for field in ('actual_files', 'actual_commits'):
        for ref in b_plan[field]:
            need(Path(ref['path']).is_relative_to(OUT), 'B_OUTSIDE_CANDIDATE')
            checked(ref)
    need(not any(b[key] for key in ('A73_quote_payload_opens','labels_or_effects','raw_market_opens',
                                     'not_released_results_opened')), 'B_FORBIDDEN_PAYLOAD_READ')
    result = seal(HERE/'ACTUAL_READSETS.json', {
        'status': 'PASS_ORIGINAL_A_B_ACTUAL_READSETS',
        'scope': SCOPE,
        'verified': pin(RUN/'VERIFIED.json'),
        'year_readset': year_ref,
        'A': {
            'report': verified['ready'], 'actual_read_events': len(native_events), 'unique_cache_windows': len(frames),
            'cache_window_multiplicity': Counter(multiplicities.values()), 'cached_files_sha256_verified': a_refs,
            'reference_files_sha256_verified': references, 'cache_encoded_bytes_with_footers': a_raw_bytes,
            'selected_rows_in_metered_reads': sum(e['selected_rows'] for e in native_events),
            'rows_clipped_in_metered_reads': sum(e['excluded_after_native_cap'] for e in native_events),
            'original_quote_opens': 0,
        },
        'B': {
            'report': verified['B_report'], 'original_readset': pin(b_path), 'actual_read_events': len(events),
            'expected_files_sha256_verified': b_refs, 'output_files_sha256_verified': len(b_plan['actual_files']),
            'commit_files_sha256_verified': len(b_plan['actual_commits']),
        },
        'production_lock_opened': False, 'formal_write': False,
    })
    print(result)


if __name__ == '__main__':
    main()
