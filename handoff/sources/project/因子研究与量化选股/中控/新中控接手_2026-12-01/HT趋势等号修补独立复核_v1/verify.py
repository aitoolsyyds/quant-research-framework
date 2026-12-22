"""Accept only the exact equality repair; preserve unresolved phase/state numerics."""
import hashlib
import json
from decimal import Decimal
from fractions import Fraction as F
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
NUM = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
PACK = NUM / 'A_HT_TRENDMODE等号修补_v10'
OUT = Path(__file__).resolve().parent
load = lambda path: json.loads(path.read_text())
manifest = load(PACK / 'delivery_manifest.json')
for pin in manifest['files']:
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']
old = (NUM / 'A_剩余18与非close接口_v6/oracle.py').read_text()
new = (PACK / 'oracle_equality_v2.py').read_text()
assert new == old.replace('(sine>lead and olds<oldl)or(sine<lead and olds>oldl)', '(sine>lead and olds<=oldl)or(sine<lead and olds>=oldl)')
source = Path(load(PACK / 'contract.json')['source']['source_C']['path']).read_text()
assert 'prevSine <= prevLeadSine' in source and 'prevSine >= prevLeadSine' in source
manual = load(PACK / 'equality_boundary_tests.json')['checks']
assert len(manual) == 162
different = 0
for test in manual:
    raw = test['inputs']
    v = {k: F(str(x)) for k, x in raw.items()}
    crossed = (v['sine'] > v['lead'] and v['olds'] <= v['oldl']) or (v['sine'] < v['lead'] and v['olds'] >= v['oldl'])
    days = 1 if crossed else v['days'] + 1
    result = 0 if crossed else 1
    if days < v['sp'] / 2:
        result = 0
    if v['sp'] and F(67, 100) * 360 / v['sp'] < v['phase'] - v['oldphase'] < F(3, 2) * 360 / v['sp']:
        result = 0
    override = bool(v['trendline'] and abs((v['sm'] - v['trendline']) / v['trendline']) >= F(3, 200))
    if override:
        result = 1
    assert test['expected_source_mode'] == test['patched_mode'] == result
    assert test['patched_days'] == days and test['finaloverride'] == override
    different += test['old_mode'] != result
assert different == 18
history = load(PACK / 'real_history.json')
assert len(history) == 693
assert len({(r['native_security_id'], r['execution_version'], r['input_ordinal']) for r in history}) == 693
assert all(Decimal(str(r['native'])) == Decimal(r['patched_oracle80']) for r in history)
raw = load(PACK / 'raw_results.json')
assert len(raw) == 6 and sum(r['state'] == 'MISSING_REQUIRED_PREFIX' for r in raw) == 5
assert load(PACK / 'run_result.json')['full_phase_state_certification'] is False
paths = load(PACK / 'artificial_path_diagnostics.json')
failures = {p['fixture']: sum(Decimal(str(r['native'])) != Decimal(r['patched_oracle80']) for r in p['history']) for p in paths}
assert failures['high_offset'] == 76 and failures['gapless_jump'] == 7
result = {'status': 'PASS_EXACT_EQUALITY_REPAIR_ONLY_NOT_INDICATOR_NUMERIC_COMPLETION',
    'frozen_files': len(manifest['files']), 'manual_checks': 162, 'old_wrong_manual_states': different,
    'real_history_equal': 693, 'missing_prefix_configs': 5,
    'known_artificial_disagreements_retained': failures,
    'phase_domain_and_recursive_error_certification': 'UNRESOLVED',
    'coverage_increment': 0, 'original_source_reads': 0}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
