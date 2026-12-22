from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;N=H.parent;CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 C=N/'C_蜡烛61共享上下文_v41';D=N/'D_历史截面均秩与RD两项共享上下文_v38';R=json.loads((C/'routes61.json').read_text());records={};pins={}
 def add(r):
  if Path(r['path']).name=='dependency_windows.json':raise ValueError('FORBIDDEN_OLD_WINDOW_REFERENCE_NOT_READ')
  pins[r['path']]=r
 for r in R['routes']:
  sid=r['_sid'];q=dict(source_id=sid,source_version=r['_source_version'],route_id=r['route_id'],project_version=r['project_version'],input_basis=r['input_basis'],parameters=r['parameters'],variant_key=r.get('variant_key'),execution_version='S02_SUPPLIED_ARTIFICIAL_CANDLE_CONTEXT_1',origin='ARTIFICIAL',purpose='stage6_artificial_numeric_only');records[sid]=dict(component_request=q,lane='CANDLE61',origin='ARTIFICIAL',input_basis='ARTIFICIAL_CANDLE_OHLC_THRESHOLD_CONTEXT_V41',roles=r['role_bindings'],components=r['outputs'],value_kind='integer')
 for sid,project,unit in [('OSAP:2026.10:MeanRankRevGrowth','SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','weightedordinalrank'),('OSAP:2026.10:RDAbility','SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21','log-sales-growth perlogRDintensity slope')]:
  q=dict(source_id=sid,source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=project,context_version='S08_SUPPLIED_ARTIFICIAL_HISTORICAL_COHORT_1',unit=unit,method='D.RD.Decimal80.CenteredOLS.QRcheck.23');records[sid]=dict(component_request=q,lane='HISTORICAL_CS2',origin='ARTIFICIAL',input_basis='ARTIFICIAL_SUPPLIED_HISTORICAL_ARY_COHORT_INDEX_V38',roles=dict(revenue='NATIVE_REVENUE',revenueusd='VENDOR_USD_REVENUE',rnd='NATIVE_RD_EXPENSE'),components=[sid.split(':')[-1]],value_kind='decimal')
 assert len(records)==63
 for f in ['component.py','routes61.json','actual_OHLC_dependencies.json','runtime_additions.json','settings_contract.json']:add(pin(C/f))
 for ref in json.loads((C/'runtime_additions.json').read_text()):add(ref)
 for ref in json.loads((N/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text())['closure']:add(ref)
 for f in ['component.py','routes135.json','runtime_bindings.json']:add(pin(N/'C_有限窗口135共享上下文_v39'/f))
 for p in [D/'component.py',D/'contract.json',N/'D_收入研发真实计算runner_v24/predictors.py',N/'D_收入研发实现数值合同_v23/rd_numeric_policy.py']:add(pin(p))
 for p in [C/'fixtures.py',D/'artificial_fixtures.py',N/'C_横截面34共享上下文_v36/artificial_fixtures.py',N/'B_阶段6统一调用_v18/output_handling.py']:add(pin(p))
 base=N/'B_有限窗口135统一接入_v27';data=dict(version='B29_CANDLE61_HISTORICAL2_SUPPLIED_V1',records=records,entries=dict(CANDLE61=pin(C/'component.py'),HISTORICAL_CS2=pin(D/'component.py')),base_api=pin(base/'api.py'),base_pins=json.loads((base/'code_manifest.json').read_text())['files'],public_component_pins=list(pins.values()),adoptions=[pin(CTL/f)for f in ['蜡烛61共享上下文限定功能中控验收_v1.json','历史截面均秩与RD两项共享上下文中控验收_v1.json']],source_denominator=533,new_math_count=0,REAL=False,incident='C41 original old-window read incident remains pending human review; no incident body/forbidden window read or hash in this batch')
 (H/'bindings.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');print('BOUND63')
if __name__=='__main__':main()
