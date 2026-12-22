"""Build a seven-source C104 comparison overlay from frozen public declarations only."""
import hashlib
import json
import os
from pathlib import Path

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
C104=N/'C_财报75严格四季流量事前独立预期_v104'
D99=N/'D_财报75严格四季流量完整月池准备_v99'
D89=N/'D_财报162正式计算扩展排程_v89'
D32=N/'D_有符号角色七项共享上下文_v32'
D20=N/'D_经营七项角色修正实现_v20'
B43=N/'B_财报162输出单位边界_v43'
D46=N/'D_REAL统一计算入口_v46'
BASES={
 C104/'delivery_manifest.json':'bc50f5b65120d3b1c9a54275e57f6a28470dfba9a2f56c968e0bf68baa11db6e',
 D99/'delivery_manifest.json':'aa95c3630820a8232e4481a00e4d0e5505c1e30d2586af833ac549d9e5bb3bcb',
 D89/'delivery_manifest.json':'57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5',
 D32/'delivery_manifest.json':'d7bce55a0323251c2aabd5caa0ebdaa0d1008113cc27f00f9fa4be5c9f4e362f',
 D20/'manifest.json':'0d83fff6a9eb7c2411683b60891f5973b73ce75432dc6e76a7b96d32fa22ffc2',
 B43/'delivery_manifest.json':'73e342df8ddabe3ad93bf80515b7f79dc88b9327a3e0b385b8afd44d6a25f002',
 D46/'delivery_manifest.json':'aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818',
}
reviewed={}
def public(path,expected_sha=None,size=None):
    raw=path.read_bytes()
    sha=hashlib.sha256(raw).hexdigest()
    assert expected_sha is None or sha==expected_sha,(path,sha)
    assert size is None or size==len(raw),(path,len(raw))
    reviewed[str(path)]=dict(path=str(path),bytes=len(raw),sha256=sha)
    return raw

manifests={path.parent:json.loads(public(path,sha)) for path,sha in BASES.items()}
def member(directory,name,inspect=True):
    manifest=manifests[directory]
    if 'members' in manifest:
        desc=manifest['members'][name]
    else:
        exact=[p for p in manifest['files'] if p.get('path')==str(directory/name)]
        assert len(exact)==1,(directory,name)
        desc=exact[0]
    assert Path(desc['path'])==directory/name
    if not inspect:
        return desc
    return public(directory/name,desc['sha256'],desc['bytes'])

previous=json.loads(member(C104,'CODE_READY.json'))
support=member(C104,'run.py').decode()
assert "parameters={'component':name}" in support.splitlines()[128]
plan=json.loads(member(D99,'execution_plan.json'))
formal={r['source_id']:r for r in json.loads(member(D89,'fiscal162_sources.json'))['all_162_individual_rows']}
assert "source_parameters=s.get('source_parameters',u['parameters'])" in member(D89,'compile_plan.py').decode()
old_source=json.loads(member(D32,'specs.json'))['records']
history=json.loads(member(D20,'batch_contract.json'))
historic_sources=[row for value in history.values() if isinstance(value,list) for row in value
                  if isinstance(row,dict) and 'source_id' in row and 'project_definition_version' in row]
historic_by_id={row['source_id']:row for row in historic_sources}
unit=json.loads(member(B43,'unit_mapping.json'))['sources']
registry=json.loads(member(D46,'catalog.json'))['records']
b43_code=member(B43,'unit_boundary.py').decode()
dispatch=member(D46,'dispatcher.py').decode()
assert "encoded(row['parameters']) != encoded(spec['parameters'])" in b43_code.splitlines()[39]
assert "parameters=deepcopy(rec['parameters'])" in dispatch

historic_receipt=CTL/'经营七项原生角色真实计算中控验收_v1.json'
prior=json.loads(public(historic_receipt))
assert prior['status']=='CONTROLLER_ACCEPT_SEVEN_NATIVE_OPERATING_PROJECT_VARIANTS_SCOPED_CASES'
seven=set(prior['source_ids'])
assert seven==set(old_source)==set(historic_by_id) and len(seven)==7
selected={r['source_id']:r for r in plan['operator_cards']}
assert set(selected)==set(previous['source_ids']) and len(selected)==75
changes={}
for sid,card in selected.items():
    name=sid.split(':')[1]
    expected=card['source_parameters']
    assert expected==formal[sid]['source_parameters']==unit[sid]['parameters']==registry[sid]['parameters'],sid
    assert card['source_version']==formal[sid]['source_version']==unit[sid]['source_version']==registry[sid]['source_version']
    assert card['project_version']==formal[sid]['project_version']==unit[sid]['project_version']==registry[sid]['effective_project_version']
    assert unit[sid]['components']==registry[sid]['components']==['raw_exact']
    if sid not in seven:
        assert expected=={'component':name},sid
        continue
    assert expected=={} and old_source[sid]['source_entry']['name']==name
    assert old_source[sid].get('source_parameters',{})=={}
    legacy=historic_by_id[sid]
    assert legacy['name']==name and legacy.get('parameters',{})=={}
    assert old_source[sid]['project_version']==legacy['project_definition_version']==card['project_version']
    assert old_source[sid]['source_version']==legacy['source_version']==card['source_version']
    changes[sid]=dict(source_version=card['source_version'],project_version=card['project_version'],
                      component_id='raw_exact',require_old={'component':name},replace_with={})

sample=previous['exact_sample']
assert len(sample['native_ids'])==len(set(sample['native_ids']))==18
assert len(changes)==7 and plan['count']==2590
base=member(C104,'expected_rows.ndjson.gz',inspect=False)

def write(name,value):
    with (H/name).open('x') as out:
        json.dump(value,out,ensure_ascii=False,indent=2)
        out.write('\n')

write('c104_metadata_overlay.json',dict(schema='C104_EXPECTATION_METADATA_OVERLAY_V1',
      base_c104_manifest=reviewed[str(C104/'delivery_manifest.json')],base_expected_rows_pin=base,
      scope=dict(period_id=sample['period'],security_ids=sorted(f'SHARADAR:{i}' for i in sample['native_ids'])),
      key_schema=['source_id','security_id','period_id','component_id'],field='parameters',
      precondition='Exact base pin and exactly one row per declared key. For each listed source require matching '
                   'source_version, project_version, component_id and old parameter object. Otherwise reject.',
      changes_by_source=changes,expected_patched_keys=126,other_keys=1224,
      other_fields_unchanged_by_overlay=True,base_output_not_rewritten=True,formula_recomputation=False))
write('result.json',dict(status='C104_ORACLE_METADATA_CONSTRUCTION_ERROR_SEVEN_SOURCES',
      authority='D46 exact registration plus B43 declared wire boundary; V20 operator names identify fixed routes',
      source_count=75,affected_sources=sorted(seven),sample_metadata_keys=126,
      full_pool_metadata_scope=7*plan['count'],numeric_or_dependency_changes=0,
      no_producer_answers_prepared_cache_or_source_opened=True,production_output_not_read=True,
      lines=dict(c104='run.py:129',d89='compile_plan.py:137',b43_mapping='unit_mapping.json:1',
                 b43_guard='unit_boundary.py:37–44',d46_request='dispatcher.py:16–24',
                 v20_ids='batch_contract.json:6,58,110,162,195,228,283'),
      public_pins=list(reviewed.values()),pid=os.getpid()))
print(f'C106_PASS pid={os.getpid()} affected_source_count=7 sample_metadata_keys=126 producer_body_opens=0',flush=True)
