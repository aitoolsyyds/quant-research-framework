"""Independent literal statistics on pinned selected project lineage, no A imports."""
import hashlib
import json
import math
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, localcontext
from fractions import Fraction as F
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
PACK = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_JKP日度五项复用核验_v12'
OUT = Path(__file__).resolve().parent
load = lambda path: json.loads(path.read_text())
contract = load(PACK / 'contract.json')
entry = ROOT / '研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
sys.path.insert(0, str(entry))
from reader import Stage5Reader
reader = Stage5Reader()
guards = []
for sid, role, fields in contract['stage5_uses']:
    d = reader.read_for_use(sid, role, purpose='stage6_numeric_validation', **reader.guard_identity(),
        binding={'fields': fields}, stage5_approval=contract['stage5_approval'])
    assert d.allowed
    guards.append([sid, role, d.code])
manifest = load(PACK / 'delivery_manifest.json')
for pin in manifest['files']:
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']
pin = contract['lineage']
data = Path(pin['path']).read_bytes()
assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']
lineage = json.loads(data)
rf = load(Path(contract['RF_values']['path']))
market = {r['observation_date']: r for r in load(PACK / 'FF3_mask_recheck.json')['rows']}
time_gate = load(PACK / 'RF_time_recheck.json')
assert time_gate['status'] == 'ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY'
assert datetime.fromisoformat(time_gate['research_use_not_before']) <= datetime.fromisoformat('2021-01-04T21:00:00+00:00')
actual = {(r['source_id'], r['native_security_id']): r for r in load(PACK / 'four_IDs_source_and_independent_recheck.json')}
assert len(actual) == 12
score = datetime.fromisoformat('2021-01-04T21:00:00+00:00')

def variance(values):
    mean = sum(values, F(0)) / len(values)
    return sum(((v - mean) ** 2 for v in values), F(0)) / (len(values) - 1)

def nondegenerate(rows):
    values = [F(r['ret']) for r in rows]
    return len(values) > 1 and variance(values) > F(1, 10**12) and 10 * sum(v == 0 for v in values) < 9 * len(values)

checked = []
for security in lineage['securities']:
    pid = security['native_security_id']
    dependencies = {r['parquet_physical_ordinal']: r for r in security['price_dependencies'] if r['source_observation_present']}
    pre = security['pre_zero_screen']
    zeros = dict(Counter(r['date'][:7] for r in pre if r['ret'] == 0))
    assert zeros == security['zero_count_by_month']
    selected = [r for r in pre if zeros.get(r['date'][:7], 0) < 10]
    assert selected == security['selected_base']
    for r in selected:
        current, previous = dependencies[r['current_ordinal']], dependencies[r['previous_ordinal']]
        assert current['field_issue_mask'] & (776 | 784) == 0
        assert math.isfinite(current['close']) and current['close'] > 0
        assert math.isfinite(current['volume']) and current['volume'] >= 0
        gap = datetime.fromisoformat(current['session_date']) - datetime.fromisoformat(previous['session_date'])
        assert 0 < gap.days <= 14
        for point in [current, previous]:
            assert point['field_issue_mask'] & 800 == 0
            assert point['published_at'] is None and point['available_at'] is None
            assert datetime.fromisoformat(point['assumed_available_at']) <= score
        expected_return = current['closeadj'] / previous['closeadj'] - 1
        assert abs(r['ret'] - expected_return) <= 1e-12 + 1e-10 * abs(expected_return)
        risk_free = rf[r['date']]
        exact_rf = F(risk_free['monthly_source_percent']) / 100 / 21
        assert abs(F(risk_free['rf_decimal']) - exact_rf) < F(1, 10**18)
        assert risk_free['source_month'] == r['date'][:7].replace('-', '') == r['RF_original_month']
        assert risk_free['source_line'] == r['RF_source_line']
        assert abs(r['ret_exc'] - (r['ret'] - risk_free['rf_decimal'])) <= 1e-14
        assert market[r['date']]['market_nonmissing'] and market[r['date']]['source_line'] == r['FF3_source_line']
        assert r['price_splitadj'] == current['close'] and r['volume_splitadj'] == current['volume']
        exact_dollar_volume = F(current['close']) * F(current['volume'])
        assert abs(F(r['dolvol']) - exact_dollar_volume) <= F(1, 10**12) + abs(exact_dollar_volume) * F(1, 10**10)
    month = [r for r in selected if r['date'].startswith('2020-12')]
    year = [r for r in selected if r['date'].startswith('2020-')]
    six = [r for r in selected if '2020-07-01' <= r['date'] <= '2020-12-31']
    m = sorted((F(r['ret']) for r in month), reverse=True)
    maximum = m[0] if len(month) >= 15 and nondegenerate(month) else None
    top5 = sum(m[:5], F(0)) / 5 if len(month) >= 15 and nondegenerate(month) else None
    sd_variance = variance([F(r['ret_exc']) for r in year]) if len(year) >= 120 and nondegenerate(year) else None
    illiquid = None
    if len(six) >= 60 and nondegenerate(six):
        values = [abs(F(r['ret'])) / F(r['dolvol']) * 10**6 for r in six if r['dolvol'] != 0]
        illiquid = sum(values, F(0)) / len(values) if values else None
    answers = {'JKP153:rmax1_21d': maximum, 'JKP153:rmax5_21d': top5,
               'JKP153:rmax5_rvol_21d': None, 'JKP153:ami_126d': illiquid}
    with localcontext() as ctx:
        ctx.prec = 120
        if top5 is not None and sd_variance is not None:
            answers['JKP153:rmax5_rvol_21d'] = (Decimal(top5.numerator) / Decimal(top5.denominator)) / (Decimal(sd_variance.numerator) / Decimal(sd_variance.denominator)).sqrt()
        for sid, want in answers.items():
            row = actual[sid, pid]
            value = row['old_frozen_raw']
            assert (want is None) == (value is None)
            assert value == row['fixed_source_expression_raw']
            if want is not None:
                expected = Decimal(want.numerator) / Decimal(want.denominator) if isinstance(want, F) else want
                assert abs(Decimal(str(value)) - expected) <= Decimal('1e-12') + Decimal('1e-10') * abs(expected)
            checked.append({'source_id': sid, 'native_security_id': pid, 'finite': want is not None})
result = {'status': 'PASS_TWELVE_CASES_EIGHT_FINITE_FOUR_NULL', 'frozen_files': len(manifest['files']),
    'guards': guards, 'cases': checked, 'finite': sum(r['finite'] for r in checked),
    'source_methods': 'source Polars expressions match root centered Fraction variance and literal maxima/top5/Amihud',
    'quote_cache_decodes': 0, 'original_source_reads': 0,
    'limits': 'native priceindex/rawreturn+monthlyRF21 proxy+fixedFF3 dates and calendar windows; not source CRSP/PIT equivalence'}
assert result['finite'] == 8
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({k: v for k, v in result.items() if k not in ['guards', 'cases']}, ensure_ascii=False))
