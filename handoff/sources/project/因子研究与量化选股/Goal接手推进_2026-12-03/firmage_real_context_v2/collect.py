from pathlib import Path
from datetime import datetime
import json, hashlib, gzip, collections
HERE = Path(__file__).resolve().parent

def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

def doc(path):
    return json.loads(path.read_bytes())

for ref in doc(HERE / 'RELEASE.json')['pins']:
    assert pin(Path(ref['path'])) == ref
check = doc(HERE / 'CHECK_RECEIPT.json')
assert check['keys'] == 489677 and check['samples'] == 2304
assert check['finite_independent_cases'] == 1525 and check['null_independent_cases'] == 779
native = []
for phase in ['compute', 'check']:
    a = HERE / 'native/firmage.full2010-2025.context_v2' / (phase + '.launch.json')
    b = a.with_name(phase + '.exit.json')
    launch, exit = doc(a), doc(b)
    assert exit['native_exit'] == 0 and exit['reason'] is None
    assert exit['pid'] == launch['pid'] and exit['identity'] == launch['identity']
    assert exit['peak_sampled_rss'] <= launch['rss_cap']
    assert launch['argv'] == ['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python',
        '-B', '-u', str(HERE / 'recover.py'), phase, 'firmage.full2010-2025.context_v2']
    native.extend([pin(a), pin(b)])
made = doc(HERE / 'output/RESULT_READY.json')
assert made['reused_202012_keys'] == 2590 and made['qcut_calls'] == made['fam_calls'] == 0
schema = dict(version='FIRMAGE_NATIVE_OBSERVED_MONTH_VALUE_DATASET_V2',
    source_id=made['source_id'], source_version='9f053398c4995651d822e90d81526d0644c6f3e5',
    project_version=made['project_version'], context_version=made['context_version'],
    key=['period', 'native', 'source_id', 'component'], component='value', value_field='value',
    finite_type='integer', nullable=True, unit='OBSERVED_MONTH_COUNT',
    meaning='One-based observed vendor months; not issuer or IPO age. Missing months do not increment.',
    native_identifier='SHARADAR:{native}', period_format='YYYYMM',
    signal_timezone='UTC', actual_published_available='NULL', strict_historical_pit=False,
    null_policy='SOURCE_NULL and HELD retain value=NULL; never fill0', efficacy_authorized=False)
schema_path = HERE / 'VALUE_SCHEMA.json'
schema_path.write_text(json.dumps(schema, ensure_ascii=False, indent=2) + '\n')
counts, reasons = collections.Counter(), collections.Counter()
reused = total = 0
parts = []
for part in made['parts']:
    ref = part['pin']
    assert pin(Path(ref['path'])) == ref
    observed = 0
    for line in gzip.decompress(Path(ref['path']).read_bytes()).splitlines():
        row = json.loads(line)
        assert row['component'] == 'value' and row['raw_kind'] == 'integer' and row['origin'] == 'REAL'
        assert row['own_qualification']['state'] == 1 and row['whole_reference_pool_not_a_dependency']
        assert row['source_id'] == schema['source_id'] and row['source_version'] == schema['source_version']
        assert row['project_version'] == schema['project_version'] and row['context_version'] == schema['context_version']
        assert row['qcut_calls'] == row['fam_calls'] == 0 and row['efficacy_authorized'] is False
        assert row['actual_published_at'] is row['actual_available_at'] is None
        assert datetime.fromisoformat(row['latest_input_available_at']) <= datetime.fromisoformat(row['signal_available_at'])
        if row['state'] == 'FINITE':
            assert type(row['value']) is int and row['value'] == row['observed_prefix_count'] >= 1
        else:
            assert row['state'] in {'SOURCE_NULL', 'HELD'} and row['value'] is None
        if row['reused']:
            assert row['period'] == '202012' and row['mathematical_calls'] == 0
            reused += 1
        counts[row['state']] += 1
        reasons[row['reason']] += 1
        total += 1
        observed += 1
    assert observed == part['keys']
    parts.append(ref)
assert total == 489677 and dict(counts) == made['states'] == check['states'] and reused == 2590
report = dict(status='FULL192_MONTH_FIRMAGE_CANONICAL_REAL_CONTEXT_V2_ACCEPTED',
    source_id=made['source_id'], source_version=schema['source_version'],
    project_version=made['project_version'], context_version=made['context_version'],
    months=192, keys=total, samples=2304, finite_independent_cases=1525,
    null_independent_cases=779, states=dict(counts), reasons=dict(reasons),
    reused_202012_keys=reused, native=native, partitions=parts,
    value_schema=pin(schema_path), result=pin(HERE / 'output/RESULT_READY.json'),
    independent_expected=pin(HERE / 'EXPECTED_CANDIDATE.json'),
    expected_exec_evidence=pin(HERE / 'EXPECTED_EXEC_EVIDENCE.json'),
    check=pin(HERE / 'CHECK_RECEIPT.json'), definition_decision=pin(HERE / 'DEFINITION_DECISION.json'),
    context_tests=pin(HERE / 'CONTEXT_TEST.json'), reuse_proof=pin(HERE / 'REUSE_202012_READY.json'),
    independent_input_observed_month_rows=857207, qcut_calls=0, fam_calls=0,
    old_D53_HELD_variant_retained=True, all_keys_independent_arithmetic=False,
    strict_historical_pit=False, efficacy_authorized=False, effects=False)
(HERE / 'ROOT_ACCEPTANCE.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(dict(keys=total, states=dict(counts), reasons=dict(reasons), samples=2304, reused=reused)))
