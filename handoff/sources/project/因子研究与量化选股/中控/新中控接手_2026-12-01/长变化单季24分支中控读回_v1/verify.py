"""Compare all independently derived C branches with frozen D values and states."""
import hashlib
import json
from datetime import datetime
from decimal import Decimal, localcontext
from fractions import Fraction as F
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
NUM = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
D = NUM / 'D_JKP长变化单季统计算子_v18'
C = NUM / 'C_D长变化单季V18独立复核_v1'
OUT = Path(__file__).resolve().parent
load = lambda path: json.loads(path.read_text())
manifest = load(D / 'delivery_manifest.json')
for pin in manifest['files']:
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']
answers = load(C / 'independent_answers.json')
own = {(r['source_id'], r['security_id'], r['dimension']): r for r in answers['branches']}
actual = {(r['source_id'], r['security_id'], r['dimension']): r for r in load(D / 'branch_values.json')}
assert len(own) == len(answers['branches']) == len(actual) == 24
assert own.keys() == actual.keys()
finite = 0
for key, derived in own.items():
    row = actual[key]
    assert derived['reason'] == row['reason'] and derived['count'] == row['calendar_count']
    assert derived['reportperiod'] == row['reportperiod']
    assert datetime.fromisoformat(derived['model_at']) == datetime.fromisoformat(row['model_available_at'])
    if derived['value'] is None:
        assert row['value'] is None
        expected = 'MISSING_CACHE_DEPENDENCY' if derived['reason'].startswith('CACHE_') else 'SOURCE_DEFINED_NULL'
        assert row['state'] == expected
    else:
        finite += 1
        assert row['state'] == 'VALID_PROJECT_DIRECT_BRANCH'
        if row['exact_rational'] is not None:
            assert F(derived['value']) == F(row['exact_rational'])
        with localcontext() as ctx:
            ctx.prec = 140
            value = F(derived['value'])
            expected = Decimal(value.numerator) / Decimal(value.denominator)
            assert abs(Decimal(row['value']) - expected) <= max(Decimal(1), abs(expected)) * Decimal('1e-58')
assert finite == 6
raw = load(D / 'raw_values.json')
assert len(raw) == len({(r['source_id'], r['security_id'], r['period_id']) for r in raw}) == 12
assert len([r for r in raw if r['raw_value'] is not None]) == 4
assert load(C / 'differences.json')['count'] == 0
assert load(C / 'input_bindings.json')['after_equal']
result = {'status': 'PASS_ALL24_BRANCH_VALUES_STATES_PERIODS_CLOCKS_AND_KEYS',
    'D_frozen_files': len(manifest['files']), 'branch_count': 24, 'finite_branches': finite,
    'merged_count': 12, 'finite_merged': 4, 'missing_merged': 8,
    'cache_body_decodes': 0, 'production_math_imports': 0,
    'full_history_or_original_preparer_equivalence': False}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result))
