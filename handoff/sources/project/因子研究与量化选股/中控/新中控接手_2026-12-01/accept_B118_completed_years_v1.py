"""Independently collect frozen annual comparison evidence; never compute effects."""
from pathlib import Path
from datetime import datetime, timezone
import hashlib
import json
import os
import sys

ROOT = Path.cwd()
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT / '因子研究与量化选股/中控/新中控接手_2026-12-01'
WAVE = NUM / 'B_MONTH61波内年度票据自动独验接入_v118/wave_a104_b03_b04_2010_2025'
INDEX = CTL / 'A106月度61桶03与04全16年实际演算放行索引_v1.json'
INDEX_SHA = '04789395ecf3fb3d9f00c949b533f6aec1479b93b4a63de29a60cf425076cf77'
arguments = sys.argv[1:]
buckets = (3, 4)
prefix = 'A106_B118'
minimum_year = 2011
if '--wave05-06' in arguments:
    arguments.remove('--wave05-06')
    WAVE = NUM / 'B_MONTH61后续波通用票据与05_06准备_v121/wave_a110_b05_b06_2010_2025'
    INDEX = CTL / 'A110月度61桶05与06全16年实际演算放行索引_v1.json'
    INDEX_SHA = '55a28888aa4ead5fca35eb5f72aea2450053bf9ff0c79dbc2d7cdad52afe9c8b'
    buckets = (5, 6)
    prefix = 'A110_B121'
    minimum_year = 2010
if '--wave07-09' in arguments:
    arguments.remove('--wave07-09')
    assert buckets == (3, 4), 'SELECT_ONE_WAVE_ONLY'
    WAVE = NUM / 'B_MONTH61后续波通用票据与05_06准备_v121/wave_a114_b07_b09_2010_2025'
    INDEX = CTL / 'A114月度61桶07与09全16年实际演算放行索引_v2.json'
    INDEX_SHA = '85727433e26a8ee454fd53c6520c7a85cb215f75581d36388a1a8d461124493f'
    buckets = (7, 9)
    prefix = 'A114_B121'
    minimum_year = 2010
if '--wave10-11' in arguments:
    arguments.remove('--wave10-11')
    assert buckets == (3, 4), 'SELECT_ONE_WAVE_ONLY'
    WAVE = NUM / 'B_MONTH61后续波通用票据与05_06准备_v121/wave_a116_b10_b11_2010_2025'
    INDEX = CTL / 'A116月度61桶10与11全16年实际演算放行索引_v1.json'
    INDEX_SHA = '5e92bdb1b4e2647998e5813e1751915fbe1b4dbae6dd077b50318e9ba2449e69'
    buckets = (10, 11)
    prefix = 'A116_B121'
    minimum_year = 2010
cache = set()

def checked(ref):
    p = Path(ref['path'])
    assert p.is_absolute() and p.resolve() == p
    assert p.name != 'dependency_windows.json', 'FORBIDDEN_DEPENDENCY_FILE'
    identity = str(p), ref['sha256']
    if identity not in cache:
        data = p.read_bytes()
        assert len(data) == ref['bytes'] and hashlib.sha256(data).hexdigest() == ref['sha256'], p
        cache.add(identity)
    return p

previous = int(arguments[0])
requested = arguments[1:]
slots = set()
for value in requested:
    if '_' in value:
        bucket, year = map(int, value.split('_'))
        assert bucket in buckets
        slots.add((bucket, year))
    else:
        year = int(value)
        slots.update((b, year) for b in buckets)
years = sorted({year for _, year in slots})
assert years and all(minimum_year <= y <= 2025 for y in years)
raw = INDEX.read_bytes()
assert hashlib.sha256(raw).hexdigest() == INDEX_SHA
index = json.loads(raw)
plan = json.loads(checked(index['wave_plan']).read_text())
jobs = {(j['bucket'], j['year']): j for j in plan['ordered_jobs']}
out = CTL / (prefix + '月度61年度' + '_'.join(requested) + '中控限定验收_v1.json')
assert not out.exists(), 'ALREADY_ACCEPTED_BATCH'
accepted = {}
for year in years:
    for bucket in buckets:
        if (bucket, year) not in slots:
            continue
        name = f'{bucket:02d}_{year}'
        end = json.loads((WAVE / f'{name}_end.json').read_text())
        assert end['status'] == 'VERIFIED' and end['native_comparison_exit'] == 0
        for key in ('start', 'ticket', 'result'):
            checked(end[key])
        ticket = json.loads(Path(end['ticket']['path']).read_text())
        assert ticket['production_release_index']['sha256'] == INDEX_SHA
        r = json.loads(Path(end['result']['path']).read_text())
        assert r['status'] == 'PASS_A97_SCOPED_ANNUAL_RESULT'
        assert r['readset_sha256'] == end['ticket']['sha256']
        assert all(r[k] == 0 for k in ('labels_or_effects', 'not_released_results_opened', 'raw_market_opens', 'A73_quote_payload_opens'))
        assert r['peak_rss_bytes'] <= 2**30 and r['metered_control_bytes'] <= 64 * 2**20
        assert r['real_output_and_oracle_budget']['current_payload'] <= 32 * 2**20
        assert r['real_output_and_oracle_budget']['arrow'] <= 256 * 2**20
        for ref in r['control_read_events'] + r['real_output_and_oracle_read_events']:
            checked(ref)
        exits = [x for x in r['control_read_events'] if Path(x['path']).name == f'exit_{name}.json']
        assert len(exits) == 1
        native = json.loads(Path(exits[0]['path']).read_text())
        assert native.get('exit_code', native.get('exit')) == 0
        y, job = r['years'][str(year)], jobs[bucket, year]
        expected = json.loads(checked(index['bucket_independent_expected_ready'][str(bucket)]).read_text())['years'][str(year)]
        assert y['full_keys'] == job['expected_keys'] == expected['full_keys']
        assert job['expected_key_sha256'] == expected['full_key_sha256']
        assert y['sample_keys'] == job['oracle_anchor_count'] == expected['sample_keys'] == 1464
        assert job['oracle_anchor_sha256'] == expected['sample_keys_sha256']
        assert y['differences'] == {'sample': 0, 'structure': 0}
        accepted[name] = dict(bucket=bucket, year=year, keys=y['full_keys'], samples=1464,
                              max_abs_error=y['max_abs_error'], comparison=end['result'])

for old in CTL.glob(prefix + '*中控限定验收_v1.json'):
    assert not set(json.loads(old.read_text()).get('jobs', {})).intersection(accepted), 'DUPLICATE_ANNUAL_ACCEPTANCE'
receipt = dict(status='ACCEPTED_COMPLETE_YEAR_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY',
               at=datetime.now(timezone.utc).isoformat(), jobs=accepted,
               keys=sum(v['keys'] for v in accepted.values()), samples=len(accepted) * 1464,
               unique_pins_verified=len(cache), all_keys_independent_arithmetic=False, effects=False)
p = CTL / '阶段进度百分比_当前.json'
d = json.loads(p.read_text())
a = d['MONTH61_formal_axis_current']
assert a['accepted_keys'] == previous
a['accepted_keys'] += receipt['keys']
a['accepted_bucket_years'] += len(accepted)
a['percent'] = 100 * a['accepted_keys'] / a['total_keys']
a['latest_receipt'] = str(out)
receipt['cumulative_after'] = a['accepted_keys']
out.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + '\n')
tmp = p.with_suffix('.tmp')
tmp.write_text(json.dumps(d, ensure_ascii=False, indent=2) + '\n')
os.replace(tmp, p)
with (CTL / '验收记录.jsonl').open('a') as f:
    f.write(json.dumps(dict(event='B118_COMPLETED_ANNUAL_ROOT_ACCEPTANCE', receipt=str(out),
                            jobs=list(accepted), keys=receipt['keys'], effects=False), ensure_ascii=False) + '\n')
print(json.dumps(dict(added=receipt['keys'], accepted=a['accepted_keys'], percent=a['percent'], pins=len(cache))))
