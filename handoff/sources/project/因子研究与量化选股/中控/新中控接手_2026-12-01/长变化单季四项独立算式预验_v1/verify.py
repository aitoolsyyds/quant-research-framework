"""Literal four-formula check from referenced raw cells, not a selector acceptance."""
import hashlib
import json
import sys
from decimal import Decimal, localcontext
from fractions import Fraction as F
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
PACK = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_JKP长变化单季统计算子_v18'
OUT = Path(__file__).resolve().parent
contract = json.loads((PACK / 'batch_contract.json').read_text())
entry = ROOT / '研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
sys.path.insert(0, str(entry))
from reader import Stage5Reader
reader = Stage5Reader()
identity = reader.guard_identity()
approval = ROOT / '中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
guards = []
for source in contract['sources']:
    for role in source['role_bindings']:
        decision = reader.read_for_use(source['source_id'], role['input'], purpose='stage6_numeric_validation', **identity,
            binding={'fields': role['actual_fields']},
            stage5_approval={'path': str(approval), 'sha256': hashlib.sha256(approval.read_bytes()).hexdigest()})
        assert decision.allowed
        guards.append([source['source_id'], role['input'], decision.code])

for key in ['input_cache', 'quality_cache']:
    pin = contract[key]
    assert hashlib.sha256(Path(pin['path']).read_bytes()).hexdigest() == pin['sha256']
facts = {r['parquet_physical_ordinal']: r for r in pq.read_table(contract['input_cache']['path']).to_pylist()}
quality = {r['parquet_physical_ordinal']: r for r in pq.read_table(contract['quality_cache']['path']).to_pylist()}
evidence = [r for r in json.loads((PACK / 'calculation_evidence.json').read_text()) if r['security_id'] == 'SHARADAR:108939']
actual = {r['source_id']: r for r in json.loads((PACK / 'raw_values.json').read_text()) if r['security_id'] == 'SHARADAR:108939'}

def standard_deviation(values):
    n = len(values)
    mean = sum(values, F(0)) / n
    variance = sum(((v - mean) ** 2 for v in values), F(0)) / (n - 1)
    return mean, variance

checks = []
for item in evidence:
    assert item['merged_dimension'] == 'ARQ'
    cells = item['branches']['ARQ']['input_cells']
    grouped = {}
    for cell in cells:
        field = cell['requested_field']
        lag = cell['requested_calendar_lag']
        ordinal = cell['source_ref']['parquet_physical_ordinal']
        assert quality[ordinal][field] == quality[ordinal]['domain__' + field] == 0
        assert facts[ordinal][field] is not None
        # Repeated reads of a flow do not mean summing the same quarter twice.
        grouped.setdefault((field, lag), {})[ordinal] = F(facts[ordinal][field])
    values = {key: sum(rows.values(), F(0)) for key, rows in grouped.items()}
    source = item['source_id']
    if source.endswith(':gmar_ch5') or source.endswith(':gpoa_ch5'):
        denominator = 'revenue' if source.endswith(':gmar_ch5') else 'assets'
        assert values[denominator, 0] > 0 and values[denominator, 60] > 0
        value = (values['revenue', 0] - values['cor', 0]) / values[denominator, 0]
        value -= (values['revenue', 60] - values['cor', 60]) / values[denominator, 60]
        assert str(value) == item['exact_rational']
        with localcontext() as ctx:
            ctx.prec = 120
            expected = Decimal(value.numerator) / Decimal(value.denominator)
        details = {'fraction': str(value)}
    else:
        if source.endswith(':ocfq_saleq_std'):
            ratios = [values['ncfo', lag] / values['revenue', lag] for lag in range(0, 48, 3) if ('ncfo', lag) in values]
            assert len(ratios) >= 8
            assert all(values['revenue', lag] > 0 for lag in range(0, 48, 3) if ('ncfo', lag) in values)
            mean, variance = standard_deviation(ratios)
            numerator = None
            n = len(ratios)
        else:
            diffs = [values['revenue', lag] - values['revenue', lag + 12] for lag in range(3, 27, 3)]
            assert len(diffs) > 6
            mean, variance = standard_deviation(diffs)
            numerator = values['revenue', 0] - values['revenue', 12] - mean
            n = len(diffs)
        with localcontext() as ctx:
            ctx.prec = 120
            sd = (Decimal(variance.numerator) / Decimal(variance.denominator)).sqrt()
            expected = sd if numerator is None else (Decimal(numerator.numerator) / Decimal(numerator.denominator)) / sd
        details = {'n': n, 'mean_fraction': str(mean), 'sample_variance_fraction': str(variance)}
    with localcontext() as ctx:
        ctx.prec = 120
        observed = Decimal(actual[source]['raw_value'])
        assert abs(observed - expected) <= max(Decimal(1), abs(expected)) * Decimal('1e-58')
    checks.append({'source_id': source, 'unique_field_cells': len({(x['source_ref']['parquet_physical_ordinal'], x['requested_field']) for x in cells}), 'literal_numeric_match': True, **details})
assert len(checks) == 4
result = {'status': 'PASS_FOUR_LITERAL_FINITE_CASES_PRECHECK_ONLY', 'guards': guards, 'checks': checks,
    'independent_selector_review': 'PENDING_C', 'frozen_delivery_readback': 'PENDING_D',
    'source_table_body_reads': 0, 'D_math_imports': 0, 'coverage_increment': 0}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'status': result['status'], 'checks': len(checks), 'guards': len(guards)}))
