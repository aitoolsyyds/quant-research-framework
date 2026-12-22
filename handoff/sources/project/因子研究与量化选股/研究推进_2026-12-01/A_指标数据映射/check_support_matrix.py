"""Validate the exported artifact and input receipts without market-data reads."""
from pathlib import Path
import collections
import csv
import hashlib
import json

HERE = Path(__file__).resolve().parent


def read(path):
    return json.loads(Path(path).read_text())


def main():
    rows = read(HERE / 'support_matrix.json')
    manifest = read(HERE / 'input_manifest.json')
    receipt_paths = manifest['files']
    expected_path = next(p for p in receipt_paths if p.endswith('/final_notionset_readback_current.json'))
    field_path = next(p for p in receipt_paths if p.endswith('/字段与类型.csv'))
    expected = [sid for pg in read(expected_path)['pages'] for sid in pg['source_ids']]
    fields = {r['table'] + '.' + r['field'] for r in csv.DictReader(open(field_path, encoding='utf-8-sig', newline=''))}
    checks = {}
    checks['exact_frozen_id_set_and_unique_1153'] = len(rows) == len({r['source_id'] for r in rows}) == 1153 and set(expected) == {r['source_id'] for r in rows}
    with (HERE / 'support_matrix.csv').open(encoding='utf-8-sig', newline='') as f:
        csv_rows = list(csv.DictReader(f))
    checks['csv_json_row_order_and_values'] = len(csv_rows) == len(rows) and all(
        cr['source_id'] == r['source_id'] and cr['data_support_status'] == r['data_support_status'] and json.loads(cr['input_bindings']) == r['input_bindings']
        for cr, r in zip(csv_rows, rows))
    checks['all_actual_fields_in_14_table_schema'] = all(set(r['actual_table_fields']) <= fields for r in rows)
    checks['every_field_has_exact_csv_row_evidence'] = all(set(r['actual_table_fields']) == {v['field'] for v in r['field_evidence']} and all(v['line'] >= 2 for v in r['field_evidence']) for r in rows)
    checks['every_required_input_retained_in_order_including_duplicates'] = all(r['required_fields'] == [b['input'] for b in r['input_bindings']] for r in rows)
    checks['all_evidence_files_exist'] = all(Path(p).is_file() for r in rows for p in r['evidence_paths'])
    checks['small_input_receipts_match_no_package_rehash'] = all(Path(p).stat().st_size == meta['bytes'] and hashlib.sha256(Path(p).read_bytes()).hexdigest() == meta['sha256'] for p, meta in receipt_paths.items())
    checks['no_numeric_acceptance_claims'] = all(r['numerically_validated_in_this_task'] is False for r in rows)
    checks['osap_precomputed_and_recomputed_versions_separate'] = all(r.get('osap_precomputed_route', {}).get('independent_of_sharadar_recompute') is True for r in rows if r['source_group'] == 'OSAP')
    checks['qlib_all_43_families_keep_formula_variants'] = sum(r['source_group'] == 'QLIB' for r in rows) == 43 and all(isinstance(r['definition'], list) and len(r['definition']) > 0 for r in rows if r['source_group'] == 'QLIB')
    checks['french_aqr_are_not_stock_signals'] = all(r['data_support_status'] == '非待测指标' for r in rows if r['source_group'] in {'FRENCH', 'AQR'})
    by_id = {r['source_id']: r for r in rows}
    checks['raw_vwap_not_invented'] = by_id['QLIB::VWAP']['data_support_status'] == '缺核心数据' and not any('daily.open' in r['actual_table_fields'] or 'stocks.vwap' in r['actual_table_fields'] for r in rows)
    checks['source_six_corrections_are_consumed'] = by_id['JKP153:ocfq_saleq_std']['required_fields'] == ['ocf_qtr', 'sale_qtr'] and by_id['JKP153:qmj_safety']['required_fields'][-1] == '__evol'
    mom = by_id['OSAP:2026.10:Mom12m']
    checks['mom_month_key_no_financial_dependencies'] = not any(f.startswith('fundamentals.') for f in mom['actual_table_fields']) and next(b for b in mom['input_bindings'] if b['input'] == 'time_avail_m')['actual_fields'] == ['stocks.date']
    ambiguous = [r for r in rows if r.get('definition_constraints', {}).get('ambiguous_minmax_calls')]
    checks['all_nine_formulaic_minmax_ambiguities_isolated'] = len(ambiguous) == 9 and all(r['data_support_status'] == '定义待明确' and r['definition_constraints']['executable_definition_accepted'] is False for r in ambiguous)
    checks['all_formulaic_operator_limits_retained'] = all(r['definition_constraints']['open_operator_issues'] and r['definition_constraints']['executable_definition_accepted'] is False for r in rows if r['source_group'] == 'FORMULAIC101')
    batch = read(HERE / 'first_batch_support.json')
    checks['first_batch_exactly_matches_current_support_rows'] = [r['source_id'] for r in batch['rows']] == ['OSAP:2026.10:Mom12m', 'OSAP:2026.10:AssetGrowth', 'QLIB::CLOSE', 'TALIB::RSI'] and all(r == by_id[r['source_id']] for r in batch['rows'])
    checks['source_versions_not_discarded'] = all(r['source_version'] for r in rows)
    checks['no_daily_price_confusion'] = all(not set(r['actual_table_fields']) & {'daily.open', 'daily.high', 'daily.low', 'daily.close', 'daily.volume'} for r in rows)
    report = read(HERE / 'coverage_report.json')
    checks['status_counts_match_actual_artifact'] = report['support_counts'] == dict(collections.Counter(r['data_support_status'] for r in rows))
    checks['generator_version_matches'] = report['code_sha256'] == hashlib.sha256((HERE / 'build_support_matrix.py').read_bytes()).hexdigest()
    result = {'status': 'PASS' if all(checks.values()) else 'ISSUES', 'checks': checks,
              'passed': sum(checks.values()), 'total': len(checks),
              'meaning': '导出、字段引用、来源收据和定义覆盖检查；不是逐项经济口径人工接受或数值验证',
              'command': 'python3 ' + str(Path(__file__).resolve()),
              'checker_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    (HERE / 'validation_result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not all(checks.values()):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
