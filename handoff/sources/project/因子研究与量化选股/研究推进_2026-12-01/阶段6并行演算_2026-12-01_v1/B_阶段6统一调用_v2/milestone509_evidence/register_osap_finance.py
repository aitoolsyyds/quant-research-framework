from pathlib import Path
import json
BATCHES={
 '财报15公式45项目案例中控验收_v1.json':('D_共享财报公式组_v2','annual15','batch_contract_v3.json','calculator_v3.py','context.py','../D_共享财报公式组_v2_clockfix_v1/raw_values_clockfixed.json'),
 '财报7公式21项目案例中控验收_v1.json':('D_财报共享算子扩展_v4','annual7','batch_contract.json','operators.py','../D_共享财报公式组_v2/context.py','raw_values_v4_1.json'),
 'OSAP五项15财务项目值中控验收_v1.json':('D_OSAP流动折旧算子_v8','annual5','batch_contract.json','operators.py','source_panel.py','raw_values.json'),
 'OSAP季度混合八项24键中控验收_v1.json':('D_OSAP季度混合算子_v9','quarter8','batch_contract_v9_2.json','operators_v9_2.py','quarter_panel_v9_1.py','raw_values.json'),
}
def register(NUM,records,group,pin,digest):
 for sid,rec in records.items():
  if not rec['accepted_case']:continue
  names={Path(b['path']).name for b in rec['root_receipts']};matches=[BATCHES[x]for x in names if x in BATCHES]
  if not matches:continue
  folder,style,contract,operator,context,expected=matches[0];g=group(folder,'osap_finance',folder,contract);c=json.loads(Path(g['contract']['path']).read_text());g.update(operator=pin(NUM/folder/operator),context=pin(NUM/folder/context),expected_output=pin(NUM/folder/expected),finance_style=style)
  source=next(x for x in c['sources']if x['source_id']==sid);source=dict(source)
  if'numeric_fields'not in source:source['numeric_fields']=json.loads((NUM/'D_共享财报公式组_v2/field_quality_read_plan.json').read_text())['numeric_fields']
  basis=c['version']+':'+c['input_cache']['sha256'];version=source['project_definition_version'];params={'component':source['name']};rid=digest(dict(source=sid,version=version,basis=basis,params=params))
  rec['routes'].append(dict(route_id=rid,project_version=version,input_basis=basis,parameters=params,group=g['group'],kind=g['kind'],execution_state='ADAPTER_PENDING',role_bindings=source['role_bindings'],root_receipts=rec['root_receipts'],source_entry=source))
