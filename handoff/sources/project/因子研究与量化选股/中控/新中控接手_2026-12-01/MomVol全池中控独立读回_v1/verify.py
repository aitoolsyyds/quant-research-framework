"""Independent checkpoint-to-monthly/qcut/count readback; no daily cache replay."""
import bisect
import csv
import hashlib
import json
import math
import sys
from collections import Counter, defaultdict
from fractions import Fraction as F
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
NUM = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
A = NUM / 'A_完整总体与市场余项_v9/MomVol_full_decision_population_v1'
C = NUM / 'C_MomVol全池独立复核_v1'
OUT = Path(__file__).resolve().parent
load = lambda path: json.loads(path.read_text())
contract = load(A / 'contract.json')
entry = ROOT / '研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
sys.path.insert(0, str(entry))
from reader import Stage5Reader
reader = Stage5Reader()
for role, fields in [('ret', ['stocks.closeadj', 'stocks.date']), ('vol', ['stocks.volume'])]:
    assert reader.read_for_use(contract['source_id'], role, purpose='stage6_numeric_validation',
        **contract['stage5_identity'], binding={'fields': fields}, stage5_approval=contract['stage5_approval']).allowed

manifest = load(C / 'delivery_manifest.json')
for pin in manifest['files']:
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']
assert load(C / 'differences.json')['count'] == 0
monthly = pq.read_table(A / 'monthly_volume_inputs_REAL.parquet').to_pylist()
assert len(monthly) == len({(r['native_security_id'], r['month']) for r in monthly}) == 15540
groups, presence = {}, {}
checkpoints = [load(path) for path in sorted((C / 'part_checks').glob('*.json'))]
assert len(checkpoints) == 64
for part in checkpoints:
    assert part['source_pinned_sha'] == part['actual_payload_SHA']
    for g in part['groups']:
        key = g['native_security_id'], g['month']
        assert key not in groups
        groups[key] = g
    for pid, months in part['presence'].items():
        assert int(pid) not in presence
        presence[int(pid)] = months
assert len(groups) == 14992
byid = defaultdict(list)
for row in monthly:
    key = row['native_security_id'], row['month']
    g = groups.get(key)
    expected = None
    if g:
        assert row['source_rows'] == g['source_rows']
        assert row['calendar_source_coverage_complete'] == g['complete']
        assert row['purpose784_clear'] == g['quality']
        assert row['all_source_volume_values_finite_nonnegative'] == g['finite']
        if g['finite'] and g['quality'] and g['complete']:
            expected = float(F(g['exact_sum']))
    assert row['volume'] == expected
    byid[row['native_security_id']].append(row['volume'])
assert all(len(v) == 6 for v in byid.values()) and len(byid) == 2590
means = {pid: math.fsum(x for x in values if x is not None) / sum(x is not None for x in values)
    if sum(x is not None for x in values) >= 5 else None for pid, values in byid.items()}

def categories(values, q):
    finite = sorted(F(x) for x in values if x is not None and math.isfinite(x))
    edges = []
    for j in range(q + 1):
        pos = F((len(finite) - 1) * j, q)
        lower = pos.numerator // pos.denominator
        fraction = pos - lower
        edge = finite[lower] if not fraction else finite[lower] * (1 - fraction) + finite[lower + 1] * fraction
        if not edges or edge != edges[-1]:
            edges.append(edge)
    return [None if x is None or not math.isfinite(x) or len(edges) < 2 else max(1, bisect.bisect_left(edges, F(x))) for x in values]

actual = load(A / 'raw_results.json')
other = {r['native_security_id']: r for r in load(C / 'independent_2590_results.json')}
population = pq.read_table(contract['decision_eligible']['path'], columns=['permaticker']).to_pylist()
assert len(actual) == len({r['native_security_id'] for r in actual}) == len(other) == 2590
assert {r['native_security_id'] for r in actual} == {r['permaticker'] for r in population}
vectors = {r['permaticker']: r for r in pq.read_table(contract['prior_vectors']['path']).to_pylist()}
with Path(contract['source_index']['path']).open() as stream:
    index = {int(r['permaticker']): r for r in csv.DictReader(stream)}
mom_cat = categories([r['Mom6m'] for r in actual], 10)
vol_cat = categories([means[r['native_security_id']] for r in actual], 3)
status_counts = Counter()
for i, r in enumerate(actual):
    pid = r['native_security_id']
    assert r['mean_volume_6calendar_min5'] == means[pid]
    assert r['catMom'] == mom_cat[i] and r['catVol'] == vol_cat[i]
    lower = len(presence.get(pid, []))
    if vectors[pid]['Mom36m_raw_value'] is not None:
        lower = max(lower, 25)
    earliest = index.get(pid, {}).get('source_min_date')
    upper = None
    if earliest:
        year, month = map(int, earliest[:7].split('-'))
        upper = max(0, (2020 - year) * 12 + 12 - month + 1)
    gate = True if lower >= 24 else False if upper is not None and upper < 24 else None
    if vol_cat[i] != 3 or mom_cat[i] is None:
        value, status = None, 'SOURCE_RULE_NULL'
    elif gate is False:
        value, status = None, 'SOURCE_OBS_COUNT_LT24'
    elif gate is None:
        value, status = None, 'HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE'
    else:
        value, status = mom_cat[i], 'VALID_PROJECT_RAW'
    assert r['raw'] == other[pid]['raw'] == value
    assert r['status'] == other[pid]['status'] == status
    assert r['obs24_gate'] is gate and other[pid]['gate'] is gate
    assert r['observed_month_count_lower_bound'] == other[pid]['obs24_lower'] == lower
    assert r['observed_month_count_upper_bound'] == other[pid]['obs24_upper'] == upper
    assert r['rank_reference_clock'] == contract['rank_reference_clock']
    assert r['output_eligibility_clock'] == contract['output_eligibility_clock']
    status_counts[status] += 1
expected_statuses = {'SOURCE_RULE_NULL': 1791, 'VALID_PROJECT_RAW': 674, 'SOURCE_OBS_COUNT_LT24': 65, 'HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE': 60}
assert dict(status_counts) == expected_statuses
result = {'status': 'PASS_2590_KEYS_15540_MONTHS_5180_LABELS_AND_COUNT_STATES',
    'C_frozen_files': len(manifest['files']), 'rows': 2590, 'monthly_rows': 15540,
    'observed_month_groups': 14992, 'status_counts': dict(status_counts),
    'root_daily_cache_replays': 0, 'original_source_reads': 0,
    'limits': ['conditionalscorepool, notstrictPIT', 'obsmonthproof notissuerIPOage', '60unknownheld retained', 'source floating/exactquantiles agree on this pool only']}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
