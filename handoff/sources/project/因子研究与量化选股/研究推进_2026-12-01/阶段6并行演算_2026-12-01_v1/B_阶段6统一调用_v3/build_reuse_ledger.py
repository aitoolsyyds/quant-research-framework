"""Exact union of old510 actual replay and new8 actual incremental source IDs."""
from pathlib import Path
import ast,json,hashlib,sys
H=Path(__file__).resolve().parent;OLD=H.parent/'B_阶段6统一调用_v2'
load=lambda p:json.loads(Path(p).read_text())
def pin(p):p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
r=load(H/'registry.json');old=load(OLD/'registry.json');baseline=load(OLD/'tests/all_v47_freeze/results.json')
assert baseline['status']=='PASS'and baseline['executed_source_ids']==510 and baseline['output_rows']==91146
oldids={sid for g in baseline['groups'].values()for sid in g['source_ids']};assert len(oldids)==510
new=load(H/'tests/D_经营七项角色修正实现_v20_Volume_HL/results.json');assert new['status']=='PASS'
newids={sid for g in new['groups'].values()for sid in g['source_ids']}-oldids;assert len(newids)==8
accepted={s for s,v in r['records'].items()if v['accepted_case']};held=set(r['records'])-accepted
assert oldids|newids==accepted and len(accepted)==518 and len(held)==15
route_checks=[]
for sid in sorted(oldids):
 a=old['records'][sid];b=r['records'][sid]
 fields=['route_id','project_version','input_basis','parameters','variant_key','group','kind','source_entry','execution_version','C81_variant']
 clean=lambda record:[{k:v[k]for k in fields if k in v}for v in record['routes']]
 assert clean(a)==clean(b),(sid,'OLD_ROUTE_SEMANTICS_CHANGED')
 route_checks.append(dict(source_id=sid,exact_routes_unchanged=len(a['routes']),current_entry_scope='uniform new guard layer; selected representative replay, not all510 replayed in v3'))
# Numerical helper modules must remain byte-identical; guard/registry/test code deliberately differ.
helpers=['asset_adapter.py','osap_finance_adapter.py','technical_adapter.py','cross_adapter.py','other_C81_adapter.py','stc_adapter.py','tail_adapter.py','output_units.py']
for name in helpers:assert(H/name).read_bytes()==(OLD/name).read_bytes(),name
# Math functions inside worker unchanged except shared CS caching/alias (separate current real12+artificial2 checks).
def functions(p):return {n.name:ast.dump(n,include_attributes=False)for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)}
a=functions(OLD/'worker.py');b=functions(H/'worker.py');changed={n for n in a if a[n]!=b[n]};assert changed=={'guards','main','market'},changed
source_diffs=[]
for key,g in old['groups'].items():
 ng=r['groups'][key]
 for field in ['contract','operator','context','packet','checkpoint_interface']:
  if field in g:assert g[field]==ng[field],(key,field)
 # Shared original data graph, exclude B local runtime/test/registration files.
 orig={d['path']:d['sha256']for d in load(g['input_manifest_binding']['path'])['dependencies']if str(OLD)not in d['path']}
 current={d['path']:d['sha256']for d in load(ng['input_manifest_binding']['path'])['dependencies']if str(H)not in d['path']}
 assert all(current.get(p)==v for p,v in orig.items()),(key,'EXTERNAL_DEPENDENCY_GRAPH_DRIFT')
 source_diffs.append(dict(group=key,external_baseline_pins_preserved=len(orig),additional_current_pins=len(set(current)-set(orig))))
report=dict(status='PASS_EXACT_NUMERIC_REUSE_UNION_NOT_ALL518_CURRENT_ENTRY_REPLAY',origin='REAL fixed accepted cases; no new historical population',source_counts=dict(current_total=533,accepted_callable=518,metadata_only=0,unimplemented_accepted=0,held=15,prior_version_actual=510,new_version_new_sources_actual=8),old_actual=pin(OLD/'tests/all_v47_freeze/results.json'),old_outputs=pin(OLD/'tests/all_v47_freeze/outputs.json'),old_receipts=pin(OLD/'tests/all_v47_freeze/receipts.json'),old_frozen_marker=pin(OLD/'V47_MATH_FROZEN.json'),current_increment=pin(H/'tests/D_经营七项角色修正实现_v20_Volume_HL/results.json'),current_increment_outputs=pin(H/'tests/D_经营七项角色修正实现_v20_Volume_HL/outputs.json'),new_source_ids=sorted(newids),held_source_ids=sorted(held),route_checks=route_checks,external_graph=source_diffs,unchanged_math_helpers=[pin(H/name)for name in helpers],worker_changed_functions=sorted(changed),market_equivalence='same frozen CS kernel, per-security shared computation; source alias N1>=12 independently gates. Parent9+alias3 current real rows match; artificial11/12 count fixtures pass.',entry_acceptance='PENDING_CONTROLLER_AND_C_REVIEW; guard tripwire current evidence separately bound',limitations=['fixed cases only','no arbitrary histories engine','no whole518 current-entry replay claim','no effects or source-author equivalence expansion'])
(H/'numeric_reuse_union.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print('PASS 510+8=518; held15; changed',changed)
