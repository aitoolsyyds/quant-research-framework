from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;N=H.parent;C=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 data=json.loads((N/'C_有限窗口135共享上下文_v39/routes135.json').read_text());records={}
 for r in data['routes']:
  sid=r['_sid'];comps=r.get('outputs')or[sid];entry=r.get('source_entry')or{};types=dict(zip(entry.get('outputs',[]),entry.get('output_types',[])));kinds={x:'integer'if types.get(x)=='int'else'float'for x in comps}
  request=dict(source_id=sid,source_version=r['_source_version'],route_id=r['route_id'],project_version=r['project_version'],input_basis=r['input_basis'],parameters=r['parameters'],variant_key=r.get('variant_key'),execution_version='S01_SUPPLIED_ARTIFICIAL_135_EXACT_CASES_v1',origin='ARTIFICIAL',purpose='stage6_artificial_numeric_only')
  records[sid]=dict(component_request=request,roles=r['role_bindings'],component_kinds=kinds,components=comps,input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute',lane='FINITE135')
 b26=N/'B_缺质量标记保留原值局部适配修复_v26';base_pins=json.loads((b26/'code_manifest.json').read_text())['files'];r=dict(records=records,entry=pin(N/'C_有限窗口整数空值类型修复_v40/component.py'),type_contract=pin(N/'C_有限窗口整数空值类型修复_v40/component_type_contract.json'),source_routes=pin(N/'C_有限窗口135共享上下文_v39/routes135.json'),runtime_bindings=pin(N/'C_有限窗口135共享上下文_v39/runtime_bindings.json'),controller_acceptance=pin(C/'有限窗口135共享上下文与整数类型修复中控验收_v1.json'),base_api=pin(b26/'api.py'),base_runtime_pins=base_pins,source_denominator=533,new_math_count=0,REAL=False)
 (H/'bindings.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('BOUND135')
if __name__=='__main__':main()
