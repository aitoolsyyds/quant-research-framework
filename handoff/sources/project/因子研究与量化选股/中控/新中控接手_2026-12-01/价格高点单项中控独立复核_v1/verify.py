import sys
sys.dont_write_bytecode = True
import copy
import hashlib
import importlib.util
import json
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究')
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
A = NUM / 'A_JKP价格高点单项适配_v13'
OUT = Path(__file__).resolve().parent

def read(path):
    return json.loads(path.read_text())

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

manifest = read(A / 'delivery_manifest.json')
for pin in manifest['files']:
    path = Path(pin['path'])
    assert path.stat().st_size == pin['bytes']
    assert sha(path) == pin['sha256'], path
assert len(manifest['files']) == 14
c = read(A / 'contract.json')
assert c['request']['source_id'] == 'JKP153:prc_highprc_252d'
assert c['request']['field'] == 'stocks.close'
assert c['request']['quality_mask'] == 776
assert c['request']['apply_adjfct'] is False
assert c['request']['window'] == ['2020-01', '2020-12']
assert c['request']['purpose'] == 'stage6_numeric_validation'
assert c['min_ret_exc'] == c['min_price'] == 120

# Invoke the actual engineering gate, never A's mathematical implementation.
spec = importlib.util.spec_from_file_location('root_prchigh_gate', A / 'signed_gate.py')
gate_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate_module)
gate = gate_module.SignedGate()
negatives = []
mutations = {
    'field': 'stocks.closeadj', 'source_id': 'JKP153:prc',
    'role': 'raw_ret', 'unit': 'USD_millions', 'quality_mask': 832,
    'apply_adjfct': True, 'purpose': 'stage8_effects',
    'score_at': '2020-12-31T21:00:00+00:00',
    'project_version': 'source_only', 'source_version': 'bad',
    'packet_sha256': 'bad', 'native_ids': [197642],
    'window': ['2020-02', '2020-12'], 'input_basis': 'bad',
}
for key, value in mutations.items():
    request = copy.deepcopy(c['request'])
    request[key] = value
    try:
        gate.read(request, c['receipt']['sha256'])
    except gate_module.GateError as exc:
        negatives.append({'field': key, 'code': str(exc), 'payload_reads': gate.payload_reads})
        assert gate.payload_reads == 0
    else:
        raise AssertionError('Wrong request allowed: ' + key)
request = copy.deepcopy(c['request'])
request['input']['sha256'] = 'bad'
try:
    gate.read(request, c['receipt']['sha256'])
except gate_module.GateError as exc:
    negatives.append({'field': 'input.sha256', 'code': str(exc), 'payload_reads': gate.payload_reads})
    assert gate.payload_reads == 0
else:
    raise AssertionError('Wrong input hash allowed')

lineage, guard = gate.read(c['request'], c['receipt']['sha256'])
assert gate.payload_reads == 1
actual = {r['native_security_id']: r for r in read(A / 'raw_results.json')}
dependencies = {r['native_security_id']: r for r in read(A / 'actual_dependencies.json')}
score = datetime.fromisoformat(c['request']['score_at'])
checked = []
for security in lineage['securities']:
    pid = security['native_security_id']
    assert pid in actual
    source_rows = {r['session_date'][:10]: r for r in security['price_dependencies']}
    base = sorted((r for r in security['selected_base'] if '2020-01' <= r['date'][:7] <= '2020-12'), key=lambda r: r['date'])
    assert len({r['date'] for r in base}) == len(base)
    values, expected_dependencies = [], []
    for row in base:
        dep = source_rows[row['date']]
        assert dep['source_observation_present'] is True
        assert dep['field_issue_mask'] is not None and dep['field_issue_mask'] & 776 == 0
        assert dep['published_at'] is None and dep['available_at'] is None
        assert datetime.fromisoformat(dep['assumed_available_at']) <= score
        assert dep['close'] == row['price_splitadj']
        if dep['close'] is not None:
            value = Fraction(dep['close'])
            assert value > 0
            values.append((row['date'], value))
        expected_dependencies.append({
            'date': row['date'], 'splitclose': dep['close'],
            'source_ordinal': dep['parquet_physical_ordinal'], 'ret_exc': row['ret_exc'],
            'FF3_source_line': row['FF3_source_line'], 'RF_source_line': row['RF_source_line'],
            'RF_source_month': row['RF_original_month'], 'field_issue_mask': dep['field_issue_mask'],
            'assumed_available_at': dep['assumed_available_at'], 'published_at': None, 'available_at': None,
        })
    assert dependencies[pid]['price_rows'] == expected_dependencies
    assert not dependencies[pid]['local_hold_reasons']
    count_ret = sum(r['ret_exc'] is not None for r in base)
    answer = None
    status = 'VALID'
    if count_ret < 120:
        status = 'INSUFFICIENT_RET_EXC_MIN120'
    elif len(values) < 120:
        status = 'INSUFFICIENT_PRICE_MIN120'
    elif len({v for _, v in values}) == 1:
        status = 'SOURCE_CONSTANT_PRICE_NULL'
    else:
        answer = values[-1][1] / max(v for _, v in values)
    observed = actual[pid]
    assert observed['status'] == status
    assert observed['ret_exc_count'] == count_ret
    assert observed['price_count'] == len(values)
    assert (observed['raw'] is None) == (answer is None)
    if answer is not None:
        assert observed['independent_Fraction_ratio'] == str(answer)
        assert abs(Fraction(observed['raw']) - answer) <= Fraction('1e-12') + Fraction('1e-10') * abs(answer)
        assert observed['fixed_source_Polars'] == observed['raw']
    assert observed['score'] is None and observed['future_label'] is None
    assert observed['published_at'] is None and observed['available_at'] is None
    assert observed['max_dependency_assumed_available'] == max(r['assumed_available_at'] for r in expected_dependencies)
    checked.append({'native_security_id': pid, 'ret_exc_count': count_ret, 'price_count': len(values), 'status': status, 'exact_ratio': str(answer) if answer is not None else None})
assert len(checked) == 3 and sum(r['exact_ratio'] is not None for r in checked) == 1
result = {
    'status': 'PASS_THREE_CASES_ONE_FINITE_TWO_MIN120_NULL',
    'at_utc': datetime.now(timezone.utc).isoformat(), 'cases': checked,
    'manifest_files_verified': 14, 'manifest_sha256': sha(A / 'delivery_manifest.json'),
    'negative_actual_gate_calls': negatives, 'actual_allow_guard': guard,
    'lineage_payload_reads': gate.payload_reads, 'quote_cache_decodes': 0,
    'original_source_reads': 0, 'A_math_imports': 0,
    'limits': ['Fixed project split-close profile and three cases only', 'Selected FF3/RF date mask reused from accepted v45', 'Not strict publication PIT or source CRSP equivalence', 'No efficacy or arbitrary historical parameter acceptance'],
}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(result['status'])
