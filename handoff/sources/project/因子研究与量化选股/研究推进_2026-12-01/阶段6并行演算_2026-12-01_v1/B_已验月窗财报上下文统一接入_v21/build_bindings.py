"""Exact public component bindings; no source/result payload reader."""
from pathlib import Path
import json,hashlib
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';H=Path(__file__).resolve().parent;C=P/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def canon(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 fixed=json.loads((N/'B_阶段6统一调用_v20/registry.json').read_text());records={};groups={}
 for group,folder,entry,receipt in [('MONTH48','D_月窗48共享上下文适配_v29','context.py','月窗48共享上下文人工调用中控验收_v1.json'),('FISCAL155','D_财报155上下文缺失与合并修复_v31','fiscal_context.py','财报155共享上下文修复中控验收_v1.json'),('SIGNED7','D_有符号角色七项共享上下文_v32','operating_context.py','七项有符号角色共享上下文中控验收_v1.json')]:
  folder=N/folder;data=json.loads((folder/'specs.json').read_text());groups[group]=dict(entry=pin(folder/entry),specs=pin(folder/'specs.json'),contract=pin(folder/'contract.json'),public_dependency_manifest=pin(folder/'input_manifest.json'),controller_acceptance=pin(C/receipt))
  for sid,spec in data['records'].items():
   assert sid not in records and fixed['records'][sid]['accepted_case']
   if group=='MONTH48':
    project=spec.get('accepted_input_project_version')
    if project is None:
     projects={x['project_version']for x in fixed['records'][sid]['routes']};assert len(projects)==1 and spec['group']=='HIGH52';project=next(iter(projects))
    basis='ARTIFICIAL_DAILY_ALREADY_SPLIT_ADJUSTED_P_V1'if spec['group']=='HIGH52'else'ARTIFICIAL_MONTHLY_CALENDAR_DECIMAL_RETURN_V1';params=spec['parameters'];roles=dict(input_value=[spec['field_role']]);fields=[];kind='float';unit='dimensionless adjusted-P ratio'if spec['group']=='HIGH52'else'dimensionless monthly return operator'
   else:
    project=spec['project_version'];basis='ARTIFICIAL_FISCAL_ASOF_ISSUER_USD_SCALE0_ARY_ARQ_V1';params=spec.get('source_parameters',{});fields=(spec['source_entry']or{}).get('numeric_fields',['assets']);context_fields=list(fields);role_fields={f.split('.',1)[1]for role in spec['role_bindings']for f in role.get('effective_fields',role.get('actual_fields',[]))if f.startswith('fundamentals.')and f.split('.',1)[1]in context_fields};fields=sorted(role_fields)if role_fields else context_fields;roles={x['input']:x['effective_fields']for x in spec['role_bindings']}if group=='SIGNED7'else dict(numeric_fields=sorted(fields));kind='decimal';name=(spec.get('source_entry')or{}).get('name',sid.split(':')[-1]);unit='days; original365day coefficient; ARTIFICIAL sameissuer USD scale0'if name in ['cash_conversion','inv_days','rec_days','ap_days']else'dimensionless ARTIFICIAL sameissuer USD scale0; no FX'
   record=dict(source_id=sid,source_version=spec['source_version'],project_version=project,input_basis=basis,parameters=params,roles=roles,group=group,required_fields=sorted(fields),context_fields=[]if group=='MONTH48'else sorted(context_fields),value_kind=kind,unit=unit,context_version=data['version']if group=='SIGNED7'else json.loads((folder/'contract.json').read_text())['version'],family='DAILY_P'if group=='MONTH48'and spec['group']=='HIGH52'else'MONTHLY'if group=='MONTH48'else'FISCAL',REAL_supported=False,artificial_dispatch_implemented=True,math_status=fixed['records'][sid]['root_status']);record['route_id']=hashlib.sha256(canon(record).encode()).hexdigest();records[sid]=record
 assert len(records)==210
 result=dict(schema='SUPPLIED_ARTIFICIAL_CONTEXT_V21',records=records,groups=groups,held_sources=[sid for sid,r in fixed['records'].items()if not r['accepted_case']],fixed_entry=pin(N/'B_阶段6统一调用_v20/guard_overlay_v20_1/active_api.py'),fixed_current_release=pin(N/'B_阶段6统一调用_v20/ACTIVE_RELEASE.json'),coverage=pin(C/'当前533计算验收覆盖_v53.json'),source_denominator=533,math_accepted=527,core_held=6,artificial_candidates=210,no_new_math_coverage=True)
 (H/'supplied_bindings.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('BOUND_ARTIFICIAL',len(records))
if __name__=='__main__':main()
