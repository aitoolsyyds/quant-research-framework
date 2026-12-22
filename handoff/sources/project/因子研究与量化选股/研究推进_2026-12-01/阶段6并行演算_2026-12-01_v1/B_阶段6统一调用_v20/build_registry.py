"""Metadata only: current source denominator plus exact fixed-release reference overlay."""
from pathlib import Path
import json,hashlib
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';H=Path(__file__).resolve().parent;CTL=P/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def canonical(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(Path(p)),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def from_manifest(m,path):
 d=json.loads(Path(m).read_text());return next(x for x in d['files']if x['path']==str(path))
def basic(x):return {k:x[k]for k in ['path','bytes','sha256']}
def main():
 old=N/'B_阶段6统一调用_v15';r=json.loads((old/'registry.json').read_text());coverage=CTL/'当前533计算验收覆盖_v53.json';c=json.loads(coverage.read_text());assert pin(coverage)['sha256']=='4da33136e50f05768b203ef8f841241315dfb00328bed682371361f7238c90b1';latest={x['source_id']:x for x in c['records']};cases={};table=[]
 # Small completed manifests/summary only; no FeatureRow bodies are opened.
 d24=N/'B_D24声明类型确定性再发布_v19';s=json.loads((d24/'summary.json').read_text());d24pin=basic(s['artifacts'][0]);d24pin['path']=str(d24/d24pin['path'])
 ht=N/'B_HT日期修复真实恢复_v17/actual_run';htpin=basic(json.loads((ht/'complete.json').read_text())['feature_rows'])
 d26=N/'B_八项统一调用真实验证_v1/remaining_D24_D26_once_v1/actual_run/group_D26_SHARED_MONTHLY_TARGET_CONTEXT';d26pin=basic(json.loads((d26/'complete.json').read_text())['feature_rows'])
 for key,inputpin,sids,receipt,rows in [
 ('D24_TYPED_V19',d24pin,['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'],'D24两项统一接口类型修复中控验收_v1.json',5180),
 ('HT_V17',htpin,['TALIB::MAMA','TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE'],'HT四项统一接口限定真实调用中控验收_v1.json',36),
 ('D26_FIXED',d26pin,['OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom'],'D26两项统一接口限定真实调用中控验收_v1.json',5183)]:
  assert Path(inputpin['path']).stat().st_size==inputpin['bytes'];cases[key]=dict(kind='ACCEPTED_FEATURE_ROWS_JSON',source_ids=sids,input=inputpin,acceptance=pin(CTL/receipt),rows=rows,scope=dict(version='FIXED_ACCEPTED_CASE_V20',period_id='202012',signal_at='2021-01-04T21:00:00+00:00'),new_type_publication=key=='D24_TYPED_V19',payload_opened_this_preparation=False)
 for sid,rec in r['records'].items():
  rec['root_status']=latest[sid]['status'];rec['accepted_case']=latest[sid]['status']!='NOT_IMPLEMENTED_OR_NUMERIC_NOT_ACCEPTED';rec['root_receipts']=latest[sid]['acceptance_evidence'];rec['full_source_family_accepted']=False
  match=next((k for k,v in cases.items()if sid in v['source_ids']),None)
  if match:
   rec['execution_state']='ACCEPTED_FIXED_RESULT_REFERENCE';rec['active_result_case']=match
   for rt in rec['routes']:rt['active_result_case']=match;rt['v20_dispatch']='SIGNED_FIXED_RESULT_CONSUMER'
  elif not rec['accepted_case']:rec['execution_state']='HELD_UNACCEPTED';rec['routes']=[]
  elif sid!='OSAP:2026.10:BetaTailRisk':rec['execution_state']='LEGACY518_EXISTING_ENTRY_PRESERVED'
 beta=json.loads((H/'beta_payload_plan.json').read_text());sid=beta['source_id'];rt=dict(source_id=sid,project_version=beta['project_version'],input_basis=beta['input_basis'],parameters=beta['parameters'],variant_key=None,group='BETA_ACCEPTED_TYPED_FIXED_CASE',kind='accepted_beta_result',scope=beta['scope'],value_kind='float',unit=beta['unit'],active_result_case='BETA_V2',v20_dispatch='SIGNED_FIXED_RESULT_CONSUMER',engineering_version='FIXED_ACCEPTED_RESULT_CONSUMER_V20')
 rt['route_id']=hashlib.sha256(canonical(dict(source_id=sid,source_version=beta['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=None)).encode()).hexdigest();r['records'][sid].update(execution_state='BETA_FIXED_CACHE_ADAPTER_CODE_READY_REAL_NOT_ADOPTED',active_result_case='BETA_V2',routes=[rt],limits=['Fixed frozen202012 accepted cached result only, not new formula or source data recomputation','No author CRSP equivalence, no arbitrary security/period/parameter admission'])
 r['groups']['BETA_ACCEPTED_TYPED_FIXED_CASE']=dict(kind='ACCEPTED_RESULT_CONSUMER_NOT_NEW_FORMULA',module=str(H/'beta_adapter.py'),function='normalize',input_plan=str(H/'beta_payload_plan.json'),output_kind='float',source_math_recompute=False)
 cases['BETA_V2']=dict(kind='ACCEPTED_BETA_PARQUET',source_ids=[sid],plan=pin(H/'beta_payload_plan.json'),input_file_count=64,input_bytes=272390,rows=2590,acceptance=beta['acceptance'],scope=beta['scope'],payload_opened_this_preparation=False)
 assert len(r['records'])==533;held=[s for s,x in r['records'].items()if not x['accepted_case']];assert len(held)==6
 r['schema']='UNIFIED_V53_CURRENT_FIXED_RELEASE_REFERENCE_AND_BETA_CANDIDATE_V20';r['coverage_pin']=pin(coverage);r['counts']=dict(source_denominator=533,math_accepted=527,core_held=6,previously_accepted_fixed_interface_sources=526,legacy518_existing_entry_sources=518,latest_eight_fixed_result_sources=8,new_Beta_fixed_cache_candidate_sources=1,REAL_reads_v20=0)
 r['active_legacy_entry']=pin(old/'api.py');r['active_fixed_result_cases']=cases;r['old_pins_are_lineage_not_current_coverage']=True
 for sid,x in r['records'].items():
  table.append(dict(source_id=sid,math_status=x['root_status'],lane=x['execution_state'],route_count=len(x['routes']),routes=[dict(route_id=t['route_id'],project_version=t['project_version'],input_basis=t['input_basis'],parameters_ref='#/records/'+sid+'/routes/'+str(i),dispatch=t.get('v20_dispatch','EXISTING_LEGACY518_API'))for i,t in enumerate(x['routes'])],active_case=x.get('active_result_case'),accepted_source_scope=latest[sid].get('accepted_scope'),root_receipts=x['root_receipts'],arbitrary_REAL_history_admitted=False))
 write('registry.json',r);write('binding_table.json',dict(status='ALL533_EXACT_SOURCE_BINDING_TABLE_NOT_ALL_REAL_EXECUTED',coverage=pin(coverage),counts=r['counts'],records=table));write('release_bindings.json',dict(cases=cases,legacy518=dict(api=pin(old/'api.py'),registry=pin(old/'registry.json'),existing_entry_preserved=True,opaque_writer_not_automatically_migrated_to_v18=True,v20_new_reader_does_not_recompute_legacy_cases=True),v18_writer=pin(N/'B_阶段6统一调用_v18/output_handling.py'),D24_codec=pin(N/'B_阶段6统一调用_v19/typed_api.py'),held_sources=held,population_policy=dict(evidence=pin(CTL/'四ID资格差异原因中控验收_v1.json'),preserve_each_accepted_component_reference_pool=True,no_cross_component_forced_union_or_deletion=True,common_final_decision_eligibility='SEPARATE_PRE_EFFECTIVENESS_CONTRACT_NOT_ADOPTED_BY_V20',effectiveness_allowed=False)))
 print('REGISTRY_V20',r['counts'])
if __name__=='__main__':main()
