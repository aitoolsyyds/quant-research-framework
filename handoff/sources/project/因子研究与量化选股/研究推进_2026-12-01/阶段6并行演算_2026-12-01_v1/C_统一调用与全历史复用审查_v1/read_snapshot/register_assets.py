from pathlib import Path
import json
def register(NUM,records,group,pin,digest):
 root=NUM/'D_财报真实适配_v2/real_run_v1';requests=json.loads((root/'requests.json').read_text())
 for sid,rec in records.items():
  names={Path(x['path']).name for x in rec['root_receipts']}
  if '财报首批六个真实项目值中控验收_v1.json'in names:
   g=group('asset_first2','asset_native','D_财报真实适配_v2/real_run_v1','project_contract.json');g.update(asset_style='first2',packet=pin(root/'selected_facts.parquet'),source_refs=pin(root/'source_refs.json'),operator=pin(root/'real_adapter.py'),requests=pin(root/'requests.json'),expected_output=pin(root/'raw_values.json'));request=next(x for x in requests if x['source_id']==sid);version=request['project_definition_version'];params={'horizon_calendar_months':12};roles=[dict(input=b['role'],actual_fields=b['fields'])for b in request['role_bindings']]
  elif 'at_gr3首批项目原值中控验收_v1.json'in names:
   g=group('asset_growth36','asset_native','D_财报计算扩展_v1','next_cache_contract.json');c=json.loads(Path(g['contract']['path']).read_text());g.update(asset_style='growth36',packet=c['data_cache'],source_refs=c['cache_source_refs'],operator=pin(NUM/'D_财报计算扩展_v1/calculate_cache36.py'),expected_output=pin(NUM/'D_财报计算扩展_v1/next_raw_values.json'));version=c['project_definition_version'];params={'horizon_calendar_months':36};roles=[dict(input=c['guard_role'],actual_fields=c['fields'])]
  else:continue
  basis='APPROVED_ASSET_CACHE:'+g['packet']['sha256'];rid=digest(dict(source=sid,version=version,basis=basis,params=params));rec['routes'].append(dict(route_id=rid,project_version=version,input_basis=basis,parameters=params,group=g['group'],kind=g['kind'],execution_state='ADAPTER_PENDING',role_bindings=roles,root_receipts=rec['root_receipts']))
