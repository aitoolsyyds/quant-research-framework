"""Verify fixed-case reuse, new entry evidence and root-observed values, without rerunning math."""
from pathlib import Path
from decimal import Decimal
import ast
import hashlib
import json

OUT = Path(__file__).resolve().parent
CTL = OUT.parent
NUM = CTL.parents[1] / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
B = NUM / 'B_阶段6统一调用_v3'
OLD = NUM / 'B_阶段6统一调用_v2'

def load(path):
    return json.loads(path.read_text())

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

manifest = load(B / 'delivery_manifest.json')
for item in manifest['files']:
    path = Path(item['path'])
    assert path.stat().st_size == item['bytes']
    if path.suffix == '.py' and path.parent == B:
        assert digest(path) == item['sha256']

registry = load(B / 'registry.json')
old_registry = load(OLD / 'registry.json')
coverage = load(CTL / '当前533计算验收覆盖_v49.json')
accepted = {x['source_id'] for x in coverage['records'] if x['status'] != 'NOT_IMPLEMENTED_OR_NUMERIC_NOT_ACCEPTED'}
assert accepted == {s for s, r in registry['records'].items() if r['accepted_case']}
assert len(accepted) == 518 and len(registry['records']) == 533
for item in coverage['records']:
    assert registry['records'][item['source_id']]['source_version'] == item['source_version']

prior = load(OLD / 'tests/all_v47_freeze/results.json')
increment = load(B / 'tests/D_经营七项角色修正实现_v20_Volume_HL/results.json')
assert prior['status'] == increment['status'] == 'PASS'
assert not prior['errors'] and not increment['errors']
old_ids = {s for g in prior['groups'].values() for s in g['source_ids']}
new_ids = {s for g in increment['groups'].values() for s in g['source_ids']} - old_ids
assert len(old_ids) == 510 and len(new_ids) == 8 and old_ids | new_ids == accepted
marker = load(OLD / 'V47_MATH_FROZEN.json')
for name in ['worker', 'api']:
    assert digest(Path(marker[name]['path'])) == marker[name]['sha256']
route_fields = ['route_id','project_version','input_basis','parameters','variant_key','group','kind','source_entry','execution_version','C81_variant']
for source_id in old_ids:
    normalized = lambda record: [{k: r[k] for k in route_fields if k in r} for r in record['routes']]
    assert normalized(old_registry['records'][source_id]) == normalized(registry['records'][source_id])

external_groups = 0
for key, old_group in old_registry['groups'].items():
    new_group = registry['groups'][key]
    for field in ['contract','operator','context','packet','checkpoint_interface']:
        if field in old_group:
            assert old_group[field] == new_group[field]
    old_manifest = Path(old_group['input_manifest_binding']['path'])
    new_manifest = Path(new_group['input_manifest_binding']['path'])
    assert digest(old_manifest) == prior['groups'][key]['input_manifest_sha256']
    assert digest(new_manifest) == new_group['input_manifest_binding']['sha256']
    before = {x['path']: x['sha256'] for x in load(old_manifest)['dependencies'] if str(OLD) not in x['path']}
    after = {x['path']: x['sha256'] for x in load(new_manifest)['dependencies'] if str(B) not in x['path']}
    assert all(after.get(path) == sha for path, sha in before.items())
    external_groups += 1
for group in prior['groups'].values():
    assert group['exact_keyset_equal'] and group['keys_unique'] and group['rows'] == group['expected_rows']
    assert group['worker_sha256'] == marker['worker']['sha256']
    assert group['api_sha256'] == marker['api']['sha256']
for name in ['asset_adapter.py','osap_finance_adapter.py','technical_adapter.py','cross_adapter.py','other_C81_adapter.py','stc_adapter.py','tail_adapter.py','output_units.py']:
    assert digest(B / name) == digest(OLD / name)
functions = lambda path: {n.name: ast.dump(n, include_attributes=False) for n in ast.parse(path.read_text()).body if isinstance(n, ast.FunctionDef)}
old_functions, new_functions = functions(OLD / 'worker.py'), functions(B / 'worker.py')
assert {k for k in old_functions if old_functions[k] != new_functions[k]} == {'guards','main','market'}

run = load(OUT / 'results/result.json')
assert len(run['checks']) == 21
negative = [x for x in run['checks'] if x['label'].startswith('reject')]
assert len(negative) == 14 and all(x['data_open_attempts'] == 0 for x in negative)
actual = load(OUT / 'results/allow_D_经营七项角色修正实现_v20.json')['actual']['rows']
expected = load(NUM / 'D_经营七项角色修正实现_v20/raw_values.json')
expected_by_key = {(x['source_id'],x['security_id'],x['period_id']): x for x in expected}
assert len(actual) == len(expected_by_key) == 21
for row in actual:
    target = expected_by_key[row['source_id'],row['security_id'],row['period_id']]
    for field in ['value_status','signal_available_at','latest_input_available_at']:
        assert row[field] == target[field]
    assert (row['raw_value'] is None) == (target['raw_value'] is None)
    if row['raw_value'] is not None:
        assert abs(Decimal(row['raw_value']) - Decimal(target['raw_value'])) <= Decimal('1e-58') * max(Decimal(1), abs(Decimal(target['raw_value'])))
alias = [x for x in load(OUT / 'results/allow_Volume_HL.json')['actual']['rows'] if x['source_id'] == 'OSAP:2026.10:BidAskSpread']
targets = load(NUM / 'A_市场66与月窗组件_v8/BidAskSpread_shared_project_alias_v1/raw_results.json')
targets = {str(x['native_security_id']): x for x in targets}
assert len(alias) == 3
for row in alias:
    target = targets[row['security_id'].split(':')[1]]
    assert abs(row['raw_value'] - target['raw']) <= 1e-12 + 1e-10 * abs(target['raw'])
    assert row['signal_available_at'] == target['score_at']
    assert row['unit_basis'] == 'dimensionless CorwinSchultz spread estimate'
result = {'status':'PASS_ROOT_FROZEN518_UNION_AND_V3_ACTUAL_ENTRY_EVIDENCE', 'accepted':518, 'held':15, 'prior_math':510, 'new_math':8, 'external_groups_preserved':external_groups, 'actual_root_guard_checks':21, 'reject_zero_data':14, 'allow_groups':7, 'actual_root_rows':sum(x['rows'] for x in run['checks']), 'root_V20_value_status_clock_cases':21, 'root_alias_value_clock_unit_cases':3, 'all518_replayed_inV3':False, 'general_history_engine_accepted':False}
(OUT / 'union_reproducible_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(result['status'])
