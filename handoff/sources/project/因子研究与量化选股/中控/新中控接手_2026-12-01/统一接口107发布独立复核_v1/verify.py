"""Independent release integrity, rejection and representative real call checks."""
import hashlib
import importlib.util
import json
import sys
from dataclasses import asdict
from decimal import Decimal, localcontext
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
RELEASE = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v1/release107_v1'
OUT = Path(__file__).resolve().parent

def load(path):
    return json.loads(path.read_text())

def check(pin):
    data = Path(pin['path']).read_bytes()
    assert len(data) == pin['bytes'] and hashlib.sha256(data).hexdigest() == pin['sha256']

manifest = load(RELEASE / 'manifest.json')
for pin in manifest['files']:
    check(pin)
before = {p['path']: p['sha256'] for p in manifest['files']}
spec = importlib.util.spec_from_file_location('root_verified_release107', RELEASE / 'api.py')
api = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = api
spec.loader.exec_module(api)
registry = api.Registry()
assert registry.data['counts'] == {'HELD_UNACCEPTED': 47, 'METADATA_ONLY': 379, 'ADAPTER_PENDING': 0, 'EXECUTABLE_TESTED': 107}
assert len(registry.data['records']) == 533
held = [sid for sid, row in registry.data['records'].items() if not row['accepted_case']]
assert len(held) == 47
for sid in held:
    try:
        registry.call(sid, source_version='', project_version='', input_basis='', parameters={})
    except ValueError as exc:
        assert str(exc) == 'HELD_SOURCE_NOT_NUMERIC_ACCEPTED'
    else:
        raise AssertionError('UNACCEPTED_EXECUTION_ALLOWED')

outputs = load(RELEASE / 'real_call_outputs.json')
def key(row):
    return tuple(row[k] for k in ['source_id', 'security_id', 'period_id', 'project_definition_version', 'parameter_hash'])
assert len(outputs) == len({key(row) for row in outputs}) == 293
assert len({row['source_id'] for row in outputs}) == 107
saved = {key(row): row for row in outputs}
calls = []
for sid in ['OSAP:2026.10:Price', 'JKP-EXT251:cash_conversion', 'JKP153:seas_16_20an']:
    record = registry.data['records'][sid]
    routes = record['routes']
    assert len(routes) == 1
    route = routes[0]
    args = dict(source_id=sid, source_version=record['source_version'], project_version=route['project_version'], input_basis=route['input_basis'], parameters=route['parameters'], variant_key=route.get('variant_key'))
    calls.append(registry.call(**args))
    for field, wrong in [('source_version', '__wrong_version__'), ('project_version', '__wrong_project__'), ('input_basis', '__wrong_basis__')]:
        try:
            registry.call(**{**args, field: wrong})
        except ValueError:
            pass
        else:
            raise AssertionError(field + '_MUTATION_ACCEPTED')
    try:
        registry.call(**args, purpose='backtest')
    except ValueError:
        pass
    else:
        raise AssertionError('EFFECT_USE_ACCEPTED')

actual, receipts = api.calculate_batch(calls, registry=registry)
rows = [asdict(row) for row in actual]
(OUT / 'actual_rows.json').write_text(json.dumps(rows, ensure_ascii=False, indent=2, default=str) + '\n')
(OUT / 'actual_receipts.json').write_text(json.dumps(receipts, ensure_ascii=False, indent=2) + '\n')
expected = {key(row): row for row in outputs if row['source_id'] in {c['source_id'] for c in calls}}
assert len(rows) == len({key(row) for row in rows}) == len(expected)
assert {key(row) for row in rows} == expected.keys()
for row in rows:
    reference = expected[key(row)]
    assert row['value_status'] == reference['value_status']
    assert row['latest_input_available_at'] == reference['latest_input_available_at']
    assert row['input_manifest_hash'] == reference['input_manifest_hash']
    assert row['unit_basis'] == reference['unit_basis']
    if row['raw_value'] is None:
        assert reference['raw_value'] is None
    else:
        with localcontext() as ctx:
            ctx.prec = 120
            a, b = Decimal(str(row['raw_value'])), Decimal(str(reference['raw_value']))
            limit = Decimal('1e-58') if row['value_kind'] == 'decimal' else Decimal('1e-10')
            assert abs(a - b) <= max(Decimal(1), abs(b)) * limit
    if row['source_id'] == 'JKP-EXT251:cash_conversion':
        assert row['unit_basis'].startswith('days;')
assert len(receipts) == 3 and all(r['source_original_reads'] == 0 for r in receipts)
assert all(g['before_body'] for r in receipts for g in r['guards'])
for path, sha in before.items():
    assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == sha
result = {
    'status': 'PASS_FROZEN107_SCOPE_AND_THREE_REAL_COMPONENT_CALLS',
    'frozen_files': len(before), 'registry_IDs': 533,
    'release_executable_IDs': 107, 'saved_unique_output_rows': 293,
    'held_rejections_root_replayed': 47, 'version_basis_purpose_rejections': 12,
    'root_real_component_groups': 3, 'root_real_rows': len(rows),
    'full107_actual_release_run': load(RELEASE / 'execution.json')['release_actual_exit'],
    'full107_execution_replayed_by_root': False,
    'coverage_increment': 0, 'not_claimed': 'all490 accepted definitions integrated or arbitrary history inputs supported',
}
(OUT / 'actual_rows.json').write_text(json.dumps(rows, ensure_ascii=False, indent=2, default=str) + '\n')
(OUT / 'actual_receipts.json').write_text(json.dumps(receipts, ensure_ascii=False, indent=2) + '\n')
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
