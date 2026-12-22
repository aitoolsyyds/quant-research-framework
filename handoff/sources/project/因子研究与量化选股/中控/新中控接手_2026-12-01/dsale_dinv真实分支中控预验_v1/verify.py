"""Independent literal annual arithmetic precheck; not final branch/clock acceptance."""
import hashlib
import json
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
PACK = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_dsale_dinv真实有限分支_v16'
OUT = Path(__file__).resolve().parent

def read(name):
    return json.loads((PACK / name).read_text())

def check_file(ref):
    path = Path(ref['path'])
    data = path.read_bytes()
    assert hashlib.sha256(data).hexdigest() == ref['sha256'], path
    if 'bytes' in ref:
        assert len(data) == ref['bytes'], path

manifest = read('delivery_manifest.json')
for ref in manifest['files']:
    check_file(ref)
contract = read('batch_contract.json')
for key in ['input_cache', 'quality_cache', 'source_refs', 'quality_acceptance']:
    check_file(contract[key])

facts = pq.read_table(contract['input_cache']['path']).to_pylist()
quality = {r['parquet_physical_ordinal']: r for r in pq.read_table(contract['quality_cache']['path']).to_pylist()}
ordinals = [333082, 396575, 1283778]
reports = ['2015-12-31', '2014-12-31', '2013-12-31']
selected = []
for ordinal, report in zip(ordinals, reports):
    matches = [r for r in facts if r['parquet_physical_ordinal'] == ordinal]
    assert len(matches) == 1
    row = matches[0]
    assert row['ticker'] == 'CRTD' and row['dimension'] == 'ARY'
    assert str(row['reportperiod']) == report
    assert str(row['date']) < '2016-05-02'
    for field in ['revenue', 'inventory']:
        assert quality[ordinal][field] == 0 and quality[ordinal]['domain__' + field] == 0
        assert row[field] is not None
    selected.append(row)

def change_to_expectation(field):
    now, old12, old24 = [Fraction(r[field]) for r in selected]
    assert old12 + old24 > 0
    return now / ((old12 + old24) / 2) - 1

value = change_to_expectation('revenue') - change_to_expectation('inventory')
assert value == Fraction(116506, 25195)
branch = read('branch_values.json')
annual = next(r for r in branch if r['dimension'] == 'ARY')
assert annual['exact_rational'] == str(value) and annual['calendar_count'] == 25
raw = read('raw_values.json')[0]
with localcontext() as ctx:
    ctx.prec = 90
    want = Decimal(value.numerator) / Decimal(value.denominator)
    assert abs(Decimal(raw['raw_value']) - want) <= abs(want) * Decimal('1e-58')

result = {
    'status': 'PASS_LITERAL_ANNUAL_PRECHECK_NOT_FINAL_ACCEPTANCE',
    'frozen_files_verified': len(manifest['files']),
    'exact_fraction': str(value),
    'six_field_ordinals_verified': ordinals,
    'raw_source_table_reads': 0,
    'production_math_imports': 0,
    'pending_independent_review': ['deterministic selection', 'Stage5 guard', 'ARQ missing window', 'merge and full max clock'],
    'coverage_increment': 0,
}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
