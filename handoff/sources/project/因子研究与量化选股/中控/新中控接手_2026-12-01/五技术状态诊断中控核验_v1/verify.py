"""Validate delivered diagnosis and independently reproduce local counterexamples."""
import csv
import hashlib
import json
from fractions import Fraction as F
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
PACK = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_五技术数值状态诊断_v1'
OUT = Path(__file__).resolve().parent

def load(name):
    return json.loads((PACK / name).read_text())

def check(ref):
    data = Path(ref['path']).read_bytes()
    assert len(data) == ref['bytes']
    assert hashlib.sha256(data).hexdigest() == ref['sha256']

manifest = load('delivery_manifest.json')
for ref in manifest['files']:
    check(ref)
bindings = load('input_bindings.json')['files']
for ref in bindings:
    check(ref)

source = ROOT / '资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ht_trendmode/ht_trendmode.c'
text = source.read_text()
assert 'prevSine <= prevLeadSine' in text and 'prevSine >= prevLeadSine' in text
oracle = PACK.parent / 'A_剩余18与非close接口_v6/oracle.py'
assert '(sine>lead and olds<oldl)or(sine<lead and olds>oldl)' in oracle.read_text()

# Counterexample to the old reference predicate, independent of diagnostic code.
sine, lead, prev_sine, prev_lead = 1, 0, 0, 0
inclusive = (sine > lead and prev_sine <= prev_lead) or (sine < lead and prev_sine >= prev_lead)
strict = (sine > lead and prev_sine < prev_lead) or (sine < lead and prev_sine > prev_lead)
assert inclusive and not strict
assert (1 if inclusive else 11) < 3
assert not ((1 if strict else 11) < 3)

with (PACK / 'HT_TRENDMODE_alternating_trace.csv').open() as stream:
    rows = {int(r['ordinal']): r for r in csv.DictReader(stream)}
certificates = load('trend_override_rational_certificates.json')['records']
for c in certificates:
    row = rows[c['ordinal']]
    sm, trendline = F(float(row['sm'])), F(float(row['trendline']))
    ratio = abs((sm - trendline) / trendline)
    assert ratio == F(c['exact_given_native_state_ratio'])
    assert ratio - F(3, 200) == F(c['margin_over_ideal_0_015'])
    assert ratio >= F(3, 200) and float(row['override']) == 1 and float(row['mode']) == 1

diagnosis = load('diagnostic_result.json')
assert len(diagnosis['native_trace_equivalence']) == 20
assert all(r['instrumented_all_outputs_bit_equal'] for r in diagnosis['native_trace_equivalence'])
result = {
    'status': 'PASS_DIAGNOSTIC_BINDINGS_AND_LOCAL_BRANCH_PROOFS_ONLY',
    'frozen_delivery_files': len(manifest['files']),
    'input_bindings': len(bindings),
    'inclusive_equality_counterexample_reproduced': True,
    'exact_local_override_predicates_recomputed': len(certificates),
    'native_bit_equivalence': '20 delivered artificial cases; not independently rerun in this verifier',
    'full_state_mathematical_oracle': 'UNPROVEN',
    'real_quote_decodes': 0,
    'coverage_increment': 0,
}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
