"""Independent exact quantiles on frozen project inputs; no producer/qcut imports."""
import bisect
import csv
import hashlib
import json
import math
import sys
from collections import Counter
from datetime import datetime
from fractions import Fraction as F
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
PACK = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_完整总体与市场余项_v9/MomRev_full_decision_population_v1'
OUT = Path(__file__).resolve().parent
load = lambda path: json.loads(path.read_text())

def pincheck(pin):
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']

contract = load(PACK / 'contract.json')
manifest = load(PACK / 'delivery_manifest.json')
files = manifest['files']
if isinstance(files, dict):
    files = list(files.values())
for pin in files:
    pincheck(pin)
for value in contract.values():
    if isinstance(value, dict) and {'path', 'bytes', 'sha256'} <= value.keys():
        pincheck(value)
entry = ROOT / '研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
sys.path.insert(0, str(entry))
from reader import Stage5Reader
reader = Stage5Reader()
assert reader.guard_identity() == contract['stage5_identity']
guard = reader.read_for_use(contract['source_id'], 'ret', purpose='stage6_numeric_validation',
    **contract['stage5_identity'], binding={'fields': ['stocks.closeadj', 'stocks.date']}, stage5_approval=contract['stage5_approval'])
assert guard.allowed

vectors = pq.read_table(contract['partial_vectors']['path']).to_pylist()
population = pq.read_table(contract['complete_target_population']['path']).to_pylist()
assert len(vectors) == len(population) == 2590
assert len({r['permaticker'] for r in vectors}) == 2590
assert {r['permaticker'] for r in vectors} == {r['permaticker'] for r in population}
assert all(r['eligible'] and not r['eligibility_unknown'] for r in population)
packet = pq.read_table(contract['new_typed_packet']['path']).to_pylist()
original_packet = PACK.parent / 'two_class_typed_input_v1/two_class_month_window_grid_REAL.parquet'
assert packet == pq.read_table(original_packet).to_pylist(), 'typed v2 changed cell values'
bydate = {(r['native_security_id'], str(r['session_date'])): r for r in packet}
with Path(contract['calendar']['path']).open() as stream:
    days = [r['session_date'] for r in csv.DictReader(stream)]
ends = {}
for day in days:
    ends[day[:7]] = day
score = datetime.fromisoformat(contract['rank_reference_clock'])
components = []
for pid in contract['new_class_ids']:
    record = next(r for r in vectors if r['permaticker'] == pid)
    windows = [('Mom6m_raw_value', list(range(2020 * 12 + 5, 2020 * 12 + 11))),
               ('Mom36m_raw_value', list(range(2017 * 12 + 10, 2019 * 12 + 11)))]
    for field, months in windows:
        points = [bydate[pid, ends[f'{m // 12:04d}-{m % 12 + 1:02d}']] for m in months]
        valid = all(r['source_observation_present'] and r['input_status'] == 'VALID_OBSERVATION'
            and r['closeadj'] is not None and math.isfinite(r['closeadj']) and r['closeadj'] > 0
            and r['field_issue_mask'] & 800 == 0 and r['assumed_available_at'] is not None
            and r['assumed_available_at'] <= score and r['published_at'] is None and r['available_at'] is None for r in points)
        value = points[-1]['closeadj'] / points[0]['closeadj'] - 1 if valid else None
        if valid:
            exact = F(points[-1]['closeadj']) / F(points[0]['closeadj']) - 1
            assert abs(value - float(exact)) <= 1e-12 + 1e-10 * abs(float(exact))
        else:
            exact = None
        record[field] = value
        components.append({'pid': pid, 'field': field, 'endpoint_count': len(points), 'value': value, 'fraction': str(exact) if exact is not None else None})

def quintiles(values):
    ordered = sorted(F(x) for x in values if x is not None and math.isfinite(x))
    edges = []
    for numerator in range(6):
        location = F((len(ordered) - 1) * numerator, 5)
        lo = location.numerator // location.denominator
        fraction = location - lo
        edge = ordered[lo] if not fraction else ordered[lo] * (1 - fraction) + ordered[lo + 1] * fraction
        if not edges or edge != edges[-1]:
            edges.append(edge)
    result = []
    for value in values:
        if value is None or not math.isfinite(value) or len(edges) < 2:
            result.append(None)
        else:
            result.append(max(1, bisect.bisect_left(edges, F(value))))
    return result

m6 = [r['Mom6m_raw_value'] for r in vectors]
m36 = [r['Mom36m_raw_value'] for r in vectors]
q6, q36 = quintiles(m6), quintiles(m36)
actual_rows = load(PACK / 'raw_results.json')
actual = {r['native_security_id']: r for r in actual_rows}
assert len(actual) == len(actual_rows) == 2590
assert actual.keys() == {r['permaticker'] for r in population}
states = Counter()
for i, vector in enumerate(vectors):
    row = actual[vector['permaticker']]
    value = 1 if q6[i] == 5 and q36[i] == 1 else 0 if q6[i] == 1 and q36[i] == 5 else None
    assert row['q5_Mom6'] == q6[i] and row['q5_Mom36'] == q36[i]
    assert row['raw'] == value
    assert row['Mom6m_project_raw'] == m6[i] and row['Mom36m_project_raw'] == m36[i]
    assert row['status'] == ('SOURCE_RULE_NULL' if value is None else 'VALID_SOURCE_RULE_FINITE')
    assert row['rank_reference_clock'] == row['output_eligibility_clock'] == contract['rank_reference_clock']
    assert row['research_score'] is None and row['future_label'] is None and row['direction'] is None
    states[str(value)] += 1

result = {'status': 'PASS_ALL2590_INTEGER_QCUT_RULES_AND_FOUR_NEW_COMPONENTS',
    'frozen_files': len(files), 'guard_before_decode': True, 'rows': 2590,
    'finite': sum(r['raw'] is not None for r in actual_rows), 'raw_counts': dict(states),
    'quintile_labels_verified': 5180, 'new_components': components,
    'method': 'exact rational linear quantiles independently match source profile on this real pool; not all-domain floating equivalence',
    'original_quote_body_reads': 0, 'producer_math_imports': 0,
    'boundaries': ['old2588 vectors reused from accepted parent', 'native index return and conditional score population', 'no strict PIT/CRSP missing fill/wealth equivalence', 'fixed period202012 only']}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({k: v for k, v in result.items() if k not in ['new_components', 'boundaries', 'method']}, ensure_ascii=False))
