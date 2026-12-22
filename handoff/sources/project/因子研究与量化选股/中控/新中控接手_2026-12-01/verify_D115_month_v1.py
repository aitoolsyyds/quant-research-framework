"""Read a completed D111 month independently and compare predeclared C117 cases."""
from pathlib import Path
from datetime import datetime
from fractions import Fraction
from collections import Counter
import gzip
import hashlib
import json
import sys

ROOT = Path.cwd()
NUM = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT / '因子研究与量化选股/中控/新中控接手_2026-12-01'
period = sys.argv[1]
batch_dir = Path(sys.argv[2]) if len(sys.argv) == 3 else None
if batch_dir is None:
    assert period in ('201002', '201003')
    run_dir = NUM / 'D_财报162前两月统一批次准备_v111/real_201002_201003_v1'
    result_prefix = 'D115'
else:
    assert batch_dir.is_absolute() and batch_dir == batch_dir.resolve()
    assert batch_dir.parent == NUM / 'D_财报通用二月批次配置工厂_v117/batches'
    run_dir = batch_dir / 'real_v1'
    result_prefix = 'D117'
OUT = run_dir / f'period={period}'
assert len(list(OUT.glob('bucket=*/commit.json'))) == 64, 'MONTH_NOT_COMPLETE_NO_PAYLOAD_READ'

def checked(ref):
    data = Path(ref['path']).read_bytes()
    assert len(data) == ref['bytes'] and hashlib.sha256(data).hexdigest() == ref['sha256']
    return data

def key(row):
    return tuple(row[k] for k in ('source_id', 'security_id', 'period_id', 'signal_available_at'))

reader_dir = NUM / 'C_财报列式共享依赖独立读取验收准备_v107/D107_schema_adapter_v1'
checked(json.loads((reader_dir / 'delivery_manifest.json').read_text())['members']['adapter.py'])
sys.path.insert(0, str(reader_dir))
from adapter import Partition
schema = json.loads((NUM / 'D_财报共享依赖列式存储校准_v107/schema.json').read_text())
if batch_dir is None:
    ready = json.loads((NUM / 'C_财报162逐年独立预期入口_v116/real_first_two_months_v1/READY.json').read_text())
    plan = json.loads((NUM / 'D_财报162前两月统一批次准备_v111/production_plan.json').read_text())['months'][period]
else:
    code = json.loads((batch_dir / 'CODE_READY.json').read_text())
    config = json.loads(checked(code['plan']))
    assert period in config['periods'] and batch_dir.name == 'b' + '_'.join(config['periods']) + '_v1'
    attempt = json.loads((run_dir / 'attempt.json').read_text())
    assert attempt['plan'] == code['plan'] and attempt['origin'] == 'REAL'
    release_ref = attempt['release']
    release_path = Path(release_ref['path'])
    assert release_path.parent == CTL and release_path.resolve() == release_path
    release = json.loads(checked(release_ref))
    assert release['status'] == 'ROOT_RELEASED_D117_EXACT_TWO_MONTH_CORRECTNESS_ONLY'
    assert release['effects'] is False and release['periods'] == config['periods']
    checked(release['code_ready'])
    assert release['code_ready']['path'] == str(batch_dir / 'CODE_READY.json')
    assert release['plan'] == code['plan'] and release['out'] == str(run_dir)
    assert release['independent_ready'] == config['independent_ready']
    ready = json.loads(checked(release['independent_ready'][period]))
    plan = config['calculation_plan']['months'][period]
expected = {key(r): r for r in map(json.loads, gzip.decompress(checked(ready['months'][period]['expected_rows'])).splitlines())}
assert len(expected) == 2916
natives = set(plan['targets'])
wire = json.loads((NUM / 'B_财报162输出单位边界_v43/unit_mapping.json').read_text())['sources']
sources = set(wire)
assert len(sources) == 162 and len(natives) * 162 == plan['total_keys']
seen, compared = set(), set()
states, differences = Counter(), Counter()
examples = []
exact = tolerant = version_occurrences = 0

def diff(k, field, actual, wanted):
    differences[field] += 1
    if len(examples) < 100:
        examples.append(dict(key=k, field=field, actual=actual, expected=wanted))

for bucket in range(64):
    commit = json.loads((OUT / f'bucket={bucket:02d}/commit.json').read_text())
    part = Partition(schema, {name: checked(ref) for name, ref in commit['files'].items()})
    local = set()
    for row in part.rows():
        k = key(row)
        assert k not in seen and row['security_id'] in natives and row['source_id'] in sources
        assert int(row['security_id'].split(':')[1]) % 64 == bucket
        assert row['period_id'] == period and row['signal_available_at'] == plan['decision_at']
        assert row['component_id'] == 'raw_exact' and row['origin'] == 'REAL'
        assert row['actual_available_at'] is row['actual_published_at'] is None
        seen.add(k)
        local.add(k)
        states[row['state']] += 1
        canonical = wire[row['source_id']]
        for field in ('source_version', 'project_version', 'parameters', 'raw_kind'):
            if row[field] != canonical[field]:
                diff(k, field, row[field], canonical[field])
        if row['unit_basis'] != canonical['output_unit']:
            diff(k, 'unit_basis', row['unit_basis'], canonical['output_unit'])
        score = datetime.fromisoformat(row['signal_available_at'])
        if row['latest_input_available_at'] is not None:
            assert datetime.fromisoformat(row['latest_input_available_at']) <= score
        for leaf in row['used']:
            for field in ('native_assumed_available_at', 'model_anchor_next_session_close'):
                if leaf.get(field) is not None:
                    assert datetime.fromisoformat(leaf[field]) <= score
            for version in (leaf.get('source_ref') or {}).get('used_versions', []):
                version_occurrences += 1
                assert type(version['parquet_physical_ordinal']) is int
                if row['state'] == 'FINITE':
                    assert version['decoded_native_id'] == row['security_id']
        if row['state'] == 'FINITE':
            actual = Fraction(row['raw_exact'])
            assert actual == Fraction(int(row['raw_numerator']), int(row['raw_denominator']))
            assert row['raw_value'] == row['raw_exact']
        else:
            assert row['state'] in ('HELD', 'SOURCE_NULL')
            assert row['raw_exact'] is row['raw_value'] is row['raw_numerator'] is row['raw_denominator'] is None
        if k in expected:
            e = expected[k]
            compared.add(k)
            if row['state'] != e['state']:
                diff(k, 'state', row['state'], e['state'])
            elif e['state'] == 'FINITE':
                wanted = Fraction(e['raw_exact'])
                if actual == wanted:
                    exact += 1
                elif row['source_id'].split(':')[-1] in ('ocfq_saleq_std', 'saleq_su') and abs(actual - wanted) <= Fraction(1, 10**12) * (1 + abs(wanted)):
                    tolerant += 1
                else:
                    diff(k, 'raw_exact', str(actual), str(wanted))
    required = {(s, n, period, plan['decision_at']) for s in sources for n in natives if int(n.split(':')[1]) % 64 == bucket}
    assert local == required and len(local) == commit['keys']
    part.release_cache()
    del part
assert len(seen) == plan['total_keys'] and compared == set(expected)
result = dict(status='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES' if not differences else 'DIFFERENCES_REQUIRE_REVIEW',
              period=period, keys=len(seen), sources=162, natives=len(natives), states=states,
              independent_cases=len(compared), finite_exact_matches=exact, finite_tolerance_matches=tolerant,
              used_version_occurrences_checked=version_occurrences, difference_count=sum(differences.values()),
              difference_fields=differences, examples=examples, all_keys_independent_arithmetic=False,
              strictPIT=False, effects=False)
out = CTL / f'{result_prefix}财报{period}完整池独立算术与时序中控结果_v1.json'
assert not out.exists(), 'RESULT_ALREADY_EXISTS'
out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({k: v for k, v in result.items() if k != 'examples'}, ensure_ascii=False))
