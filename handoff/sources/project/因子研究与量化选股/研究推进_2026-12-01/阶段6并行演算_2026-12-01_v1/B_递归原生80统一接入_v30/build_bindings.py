from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;N=H.parent;CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 recursive=N/'B_递归77共享上下文_v28';native=N/'D_原生月龄与尾部Beta三项共享上下文_v39';r=json.loads((recursive/'bindings.json').read_text());records={};pins={}
 def add(x):pins[x['path']]=x
 for sid,v in r['records'].items():
  q=dict(source_id=sid,source_version=v['source_version'],source_project_reference=v['source_fixed_project_reference'],project_version=v['effective_project_version'],source_route_id=v['accepted_route']['route_id'],parameters=v['accepted_route']['parameters'],seed_policy=v['seed_policy'],execution_version=r['version'],origin='ARTIFICIAL',purpose='stage6_artificial_recursive_numeric_only')
  records[sid]=dict(component_request=q,lane='RECURSIVE77',origin='ARTIFICIAL',input_basis='ARTIFICIAL_DECLARED_COMPLETE_SEED_PREFIX_V28',roles={f:dict(source_field='stocks.'+f,unit='SNAPSHOT_SPLIT_SHARES'if f=='volume'else'USD_PER_SNAPSHOT_SPLIT_SHARE')for f in v['fields']},components=v['outputs'],kinds={k:'integer'if t=='integer'else'float'for k,t in v['declared_types'].items()})
 specs=[('FirmAge','PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2','native_observed_month_count','integer'),('FirmAgeMom','PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1','simple_price_index_momentum','float'),('BetaTailRisk','PROJECT_SHARADAR_QUALITY_CONDITIONED_NATIVE_PRICEINDEX_TAIL_BETA120ROWS_v2','price_index_return_per_tail_exposure','float')]
 for name,version,unit,kind in specs:
  sid='OSAP:2026.10:'+name;q=dict(source_id=sid,source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=version,context_version='NATIVE3_SUPPLIED_ARTIFICIAL_CONTEXT_1',unit=unit,purpose='stage6_numeric_validation');records[sid]=dict(component_request=q,lane='NATIVE3',origin='ARTIFICIAL',input_basis='ARTIFICIAL_NATIVE_OBSERVED_MONTH_COUNTS_FULL_REFERENCE_RETURNS_V39',roles=dict(age='OBSERVED_MONTH_COUNT',nominal='USD_PER_UNADJUSTED_CLASS_SHARE',monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN',daily_return='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN'),components=[name],kinds={name:kind})
 for x in json.loads((recursive/'code_manifest.json').read_text())['files']:add(x)
 for x in r['public_code_pins']:add(x)
 for p in [native/'component.py',native/'contract.json',N/'A_FAM_Beta数学与投影预算_v18/math_kernel.py',N/'A_完整总体与市场余项_v9/source_qcut.py',N/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py',N/'D_市场共享投影与消费runner_v26/status_policy.py',N/'C_A18市场数学与共享投影审查_v1/native_domain_v2_public.py',recursive/'fixtures.py',N/'B_阶段6统一调用_v18/output_handling.py',N/'C_横截面34共享上下文_v36/artificial_fixtures.py']:add(pin(p))
 base=N/'B_蜡烛历史63统一接入_v29';data=dict(version='B30_RECURSIVE77_NATIVE3_UNIFIED_SUPPLIED_V1',records=records,entries=dict(RECURSIVE77=pin(recursive/'component.py'),NATIVE3=pin(native/'component.py')),public_component_pins=list(pins.values()),base_api=pin(base/'api.py'),base_pins=json.loads((base/'code_manifest.json').read_text())['files'],adoptions=[pin(CTL/f)for f in ['递归77共享上下文限定中控验收_v1.json','原生月龄与尾部Beta三项共享上下文中控验收_v1.json']],source_denominator=533,new_math_count=0,REAL=False)
 assert len(records)==80;(H/'bindings.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');print('BOUND80')
if __name__=='__main__':main()
