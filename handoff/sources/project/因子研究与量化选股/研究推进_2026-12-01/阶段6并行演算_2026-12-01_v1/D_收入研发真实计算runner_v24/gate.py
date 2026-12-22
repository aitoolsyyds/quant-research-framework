"""Metadata-only fixed scope gate before ANY payload hash or decode."""
import hashlib,json,sys
from pathlib import Path
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def require(c):
 assert c['purpose']=='stage6_two_native_cohort_numeric_validation_only'
 assert c['source_ids']==['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility']
 assert c['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'
 assert c['target']=='202012'and c['decision_at']=='2021-01-04T21:00:00+00:00'and c['numeric_fields']==['revenue','revenueusd','rnd']
 assert c['RD_crosscheck_required']is True and c['Decimal']=={'precision':80,'rounding':'ROUND_HALF_EVEN'}
 assert c['rank_months']==['201912','201812','201712','201612','201512']and c['RD_months']==['2020%02d'%m for m in range(1,13)]
 assert c['project_versions']==['SHARADAR_NASDAQ_ARY_USD_REVENUE_GROWTH_ORDINAL_6M_V21','SHARADAR_NASDAQ_ARY_USD_SALES_RD_INTENSITY_OLS8_6M_V21']
 for name in ['economic_adoption','method_adoption','input_acceptance','input_manifest','active_entry','active_code','policy','implementation_contract','execution_instruction']:
  x=c[name];assert Path(x['path']).suffix!='.parquet';assert sha(x['path'])==x['sha256']
 e=json.loads(Path(c['economic_adoption']['path']).read_text());m=json.loads(Path(c['method_adoption']['path']).read_text());a=json.loads(Path(c['input_acceptance']['path']).read_text())
 assert e['status']=='CONTROLLER_ADOPT_TWO_EXPLICIT_NATIVE_COHORT_CONTRACTS_AND_AUTHORIZE_INPUT_PROJECTION_ONLY'
 assert m['status']=='CONTROLLER_ADOPT_V23_NATIVE_COHORT_NUMERICAL_PROFILE_AND_FISCAL_ORDER_REAL_INPUT_GATE_STILL_REQUIRED'
 assert a['status']=='CONTROLLER_ACCEPT_V22_1_FROZEN_INPUT_VIEW_DATA_SEMANTICS_WITH_VERIFIER_ENGINEERING_ISSUES_RETAINED'
 assert e['source_ids']==m['source_ids']==a['source_ids']==c['source_ids']and e['native_project_versions']==c['project_versions']
 assert a['D_frozen_manifest']==c['input_manifest']and a['active_input']==c['active_code']and m['policy_kernel']==c['policy']and m['implementation_contract']==c['implementation_contract']
 instruction=json.loads(Path(c['execution_instruction']['path']).read_text());assert instruction['source_thread']=='REF_REDACTED'and instruction['scope']=='202012target+5historicalrankpools+12annualRDcohorts'and instruction['authorization']=='controller_delegation_explicit_run_after_code_freeze_no_extra_human_permission'
 assert c['budgets']=={'RSS_bytes':1073741824,'threads':2,'cache_payload_read_bytes':67108864,'output_bytes':268435456,'prepare_seconds':600,'per_cohort_seconds':120,'total_seconds':1800,'target_output_rows_max':42104,'new_original_source_reads':0}
 sys.path.insert(0,str(BASE/'D_收入研发共享输入_v22'));from signed_input_gate import require as input_gate
 input_decision=input_gate(json.loads((BASE/'D_收入研发共享输入_v22/input_contract.json').read_text()))
 assert len(input_decision['original_qualifications'])==8 and input_decision['identity']==c['registry_identity']
 return {'status':'ALLOW_EXACT_TWO_NATIVE_COHORT_MATH_BEFORE_PAYLOAD','original_qualifications':input_decision['original_qualifications'],'units':input_decision['units'],'economic_method_input_receipts_verified':True,'original_source_reads_authorized':False,'scope':c['purpose'],'runtime_original_source_equivalence':False}
