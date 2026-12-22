"""Only public code/metadata pins; never input/output payloads."""
from pathlib import Path
import json,hashlib,collections
R=Path(__file__).resolve().parent;B=R.parent

def pin(p):
 p=Path(p);v=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(v),sha256=hashlib.sha256(v).hexdigest())
def main():
 batch=B/'A_统一引擎全范围接口审查_v21/shared_extension_batches.json';reg=B/'B_阶段6统一调用_v15/registry.json'
 s=next(x for x in json.loads(batch.read_text())['batches']if x['batch']=='S06_FINANCIAL_ASOF_CONTEXT');registry=json.loads(reg.read_text());pins={str(batch):pin(batch),str(reg):pin(reg)};specs={}
 for sid in s['source_ids']:
  rec=registry['records'][sid];route=rec['routes'][0];g=registry['groups'][route['group']];kind=route['kind']
  if kind=='finance':style='JKP_'+g['context_style'].upper();model='REPORT_PLUS4_THROUGH18';dims=['ARY','ARQ'];fourq=g.get('context_style')!='balance'
  elif kind=='osap_finance':style=g['finance_style'];model='ARY_PLUS6_CARRY12_OR_ARQ_MAX_PLUS3_FILING_CARRY3'if 'quarter' in g['group'].lower() or '季度' in g['group']else'ARY_PLUS6_CARRY12';dims=['ARY','ARQ']if 'CARRY3'in model else['ARY'];fourq=False
  else:style=g['asset_style'];model='ARY_PLUS6_THROUGH17_MODEL_MONTH_START_LAG12'if sid=='OSAP:2026.10:AssetGrowth'else'REPORT_PLUS4_THROUGH18_MODEL_MONTH_END_EXACT_REPORT_LAG'+('36'if g['asset_style']=='growth36'else'12');dims=['ARY','ARQ']if sid!='OSAP:2026.10:AssetGrowth'else['ARY'];fourq=False
  specs[sid]=dict(source_id=sid,source_version=rec['source_version'],project_version=route['project_version'],group=g['group'],kind=kind,style=style,context_style=g.get('context_style'),model=model,dimensions=dims,strict_four_quarters=fourq,source_entry=route.get('source_entry'),role_bindings=route['role_bindings'],operator=g['operator'],context=g.get('context'),folder=g['folder'],source_parameters=route['parameters'],root_receipts=rec.get('root_receipts'),body_reads=0)
  for key in ['context','operator','contract']:
   if g.get(key):p=Path(g[key]['path']);pins[str(p)]=pin(p)
  # Only sourcecode runtime imports, not run outputs or fixture results.
  folder=Path(g['folder'])
  for fname in ['flow_context.py','context_v5_1.py','operators_v5_1.py','calculator.py','context.py','source_panel.py','quarter_panel_v9_1.py']:
   p=folder/fname
   if p.exists():pins[str(p)]=pin(p)
 for rel in ['B_阶段6统一调用_v13/prepared_finance.py','B_阶段6统一调用_v13/financial_batch.py','B_阶段6统一调用_v15/worker.py','D_财报真实适配_v2/real_run_v1/native_cache.py','D_JKP共享余额算子_v5/operators_v5_1.py','D_JKP共享余额算子_v5/context_v5_1.py','D_共享财报公式组_v2/calculator.py','D_共享财报公式组_v2/context.py']:
  p=B/rel;pins[str(p)]=pin(p)
 oracle=B.parent/'阶段6计算正确性验收/D_财报代表数值基准_v1/oracles.py';pins[str(oracle)]=pin(oracle)
 for dirname in ['D_JKP流量比率算子_v10_contractfix_v1','D_CCC真实有限分支_v13_metadatafix_v1']:
  for name in ['load_contract.py','correction.json','effective_contract.json','active_contract.json']:
   p=B/dirname/name;pins[str(p)]=pin(p)
 data=dict(version='D30_ARTIFICIAL_FISCAL_ASOF_CONTEXT_v1',count=155,records=specs,asset_oracle=pin(oracle),b_snapshot='v15 ordinary117; no B API or registry writes',decomposition=dict(collections.Counter(x['kind']for x in specs.values())))
 (R/'specs.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');(R/'input_manifest.json').write_text(json.dumps({'files':list(pins.values()),'paid_payload_reads':0,'old_results_trace_reads':0},ensure_ascii=False,indent=2)+'\n')
 print(data['decomposition']);print(collections.Counter(x['style']for x in specs.values()))
if __name__=='__main__':main()
