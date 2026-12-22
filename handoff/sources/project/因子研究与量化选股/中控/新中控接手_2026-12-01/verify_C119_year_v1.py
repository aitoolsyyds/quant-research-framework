"""Collect a finished year of predeclared independent expectations, without effects."""
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
from fractions import Fraction
import gzip
import hashlib
import json
import sys

ROOT = Path.cwd()
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT / '因子研究与量化选股/中控/新中控接手_2026-12-01'
year = sys.argv[1]
assert year in [str(y) for y in range(2010, 2026)]
ENTRY = NUM / 'C_财报162逐年独立预期通用适配_v118'
NATIVE = NUM / 'C_财报188月逐年独立预期实际执行_v119'
out = CTL / f'C119财报独立预期{year}年度中控限定验收_v1.json'
assert not out.exists(), 'YEAR_ALREADY_ACCEPTED'

def checked(ref):
    data = Path(ref['path']).read_bytes()
    assert len(data) == ref['bytes'] and hashlib.sha256(data).hexdigest() == ref['sha256']
    return data

plan = json.loads((ENTRY / 'remaining_plan.json').read_text())['years'][year]
verification = json.loads((NATIVE / f'{year}.verified.json').read_text())
terminal = json.loads((NATIVE / f'{year}.exit.json').read_text())
assert terminal['exit'] == verification['actual_child_exit'] == 0
assert terminal['pid'] == verification['actual_child_pid']
ready_ref = verification['result_ready']
ready = json.loads(checked(ready_ref))
assert Path(ready_ref['path']) == ENTRY / 'runs' / f'year_{year}_v1' / 'READY.json'
assert ready['origin'] == 'REAL' and ready['effects'] is False
assert ready['original_table_opens'] == ready['prepared_709_opens'] == ready['producer_result_opens'] == 0
assert set(ready['months']) == set(plan['periods'])
assert ready['peak_rss'] < 2**31 and ready['output_member_bytes'] + ready_ref['bytes'] <= 64 * 2**20
assert verification['cumulative_output_bytes_including_c117'] <= 640 * 2**20
cards = {r['source_id']: r for r in json.loads((NUM / 'D_财报162正式计算扩展排程_v89/fiscal162_sources.json').read_text())['all_162_individual_rows']}
months = {}
for period, expected in plan['months'].items():
    item = ready['months'][period]
    assert item['keys'] == expected['keys'] == 2916
    assert item['source_count'] == 162 and item['native_count'] == 18
    seen, states = set(), Counter()
    for line in gzip.decompress(checked(item['expected_rows'])).splitlines():
        r = json.loads(line)
        k = tuple(r[f] for f in ('security_id', 'source_id', 'period_id', 'component_id'))
        assert k not in seen and r['security_id'] in expected['native_ids']
        seen.add(k)
        assert r['period_id'] == period and r['component_id'] == 'raw_exact' and r['origin'] == 'REAL'
        card = cards[r['source_id']]
        assert r['source_version'] == card['source_version'] and r['project_version'] == card['project_version']
        assert r['parameters'] == card['source_parameters'] and r['unit_basis'] == card['output_unit']
        assert r['signal_available_at'] == expected['decision_at'] == item['decision_at']
        assert r['actual_available_at'] is r['actual_published_at'] is None
        if r['latest_input_available_at'] is not None:
            assert datetime.fromisoformat(r['latest_input_available_at']) <= datetime.fromisoformat(r['signal_available_at'])
        if r['state'] == 'FINITE':
            Fraction(r['raw_exact'])
        else:
            assert r['state'] in ('HELD', 'SOURCE_NULL') and r['raw_exact'] is None
        states[r['state']] += 1
    required = {(sid, source, period, 'raw_exact') for sid in expected['native_ids'] for source in cards}
    assert seen == required and dict(states) == item['states']
    digest = hashlib.sha256(json.dumps(sorted(seen), separators=(',', ':')).encode()).hexdigest()
    assert digest == item['expected_key_sha256'] == expected['expected_key_sha256']
    months[period] = dict(keys=len(seen), states=states)
result = dict(status='ACCEPTED_YEAR_PRESPECIFIED_REAL_INDEPENDENT_EXPECTATIONS_ONLY',
              at=datetime.now(timezone.utc).isoformat(), year=year, months=months,
              keys=sum(m['keys'] for m in months.values()), ready=ready_ref,
              native_exit=0, native_pid=terminal['pid'], source_units_parameters_clocks_checked=True,
              prepared_body_reopens=0, production_result_acceptance=False, effects=False)
out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
with (CTL / '验收记录.jsonl').open('a') as f:
    f.write(json.dumps(dict(event='C119_YEAR_INDEPENDENT_EXPECTATIONS_ROOT_ACCEPTED',
                            receipt=str(out), year=year, keys=result['keys'], effects=False), ensure_ascii=False) + '\n')
print(json.dumps(dict(year=year, months=len(months), keys=result['keys'], native_exit=0)))
