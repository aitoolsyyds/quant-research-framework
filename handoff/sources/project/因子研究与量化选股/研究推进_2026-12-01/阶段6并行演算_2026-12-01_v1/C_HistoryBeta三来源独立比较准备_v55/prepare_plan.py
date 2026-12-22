"""Metadata/stat only preparation; never opens old result or future commit bodies."""
from pathlib import Path
import ast,json,hashlib,datetime
H=Path(__file__).resolve().parent;N=H.parent;C51=N/'C_统一REAL结果对照_v51';CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
 controls=[]
 def read(p):
  b=p.read_bytes();controls.append({'path':str(p.resolve()),'bytes':len(b),'sha256':sha(b)});return b
 p=json.loads(read(C51/'owned_control/A_统一REAL真实供给复用计划_v49__family_reuse_plan.json'))
 records=json.loads(read(C51/'source_bindings.json'))
 needed={sid:r for sid,r in records.items()if r['family']in ('HISTORY2','BETA1')}
 # Unit/project literals follow D43 -> D42 -> D38 public alias chain; no module import.
 source=N/'D_历史截面均秩与RD两项共享上下文_v38/component.py';tree=ast.parse(read(source));specs=ast.literal_eval(next(x.value for x in tree.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='SPECS'for t in x.targets)))
 families={};rowcount=0
 receipts={'HISTORY2':CTL/'历史均秩研发两项真实接入限定中控验收_v1.json','BETA1':CTL/'尾部Beta真实接入限定中控验收_v1.json'}
 for name in ('HISTORY2','BETA1'):
  f=p['families'][name];pins=f['comparison_only']
  for pin in pins:
   if Path(pin['path']).stat().st_size!=pin['bytes']:raise ValueError('COMPARISON_RESULT_STAT_DRIFT')
  # Only verify the frozen producer manifest, not any producer numeric file.
  pm=f['producer_manifest'];b=read(Path(pm['path']))
  if len(b)!=pm['bytes']or sha(b)!=pm['sha256']:raise ValueError('PRODUCER_MANIFEST_PIN')
  receiptbytes=read(receipts[name]);receipt=json.loads(receiptbytes)
  rows=sum(len(needed[s]['scope_output_ids'])*len(needed[s]['components'])for s in f['source_ids']);rowcount+=rows
  families[name]={'source_ids':f['source_ids'],'old_comparison_only':pins,'old_bytes':sum(x['bytes']for x in pins),'expected_rows':rows,'producer_manifest':pm,'controller_acceptance':{'path':str(receipts[name]),'bytes':len(receiptbytes),'sha256':sha(receiptbytes),'status':receipt.get('status')},'new_commit_manifest':None,'new_part_pins':[],'new_output_status':'NOT_READ_NOT_ASSUMED_COMMITTED'}
  for sid in f['source_ids']:
   assert len(needed[sid]['scope_output_ids'])==2590
   if name=='HISTORY2':assert needed[sid]['project_version']==specs[sid][0]
 assert rowcount==7770 and len(needed)==3
 oldbytes=sum(x['old_bytes']for x in families.values());assert oldbytes==1600787
 scope={'status':'PREPARATION_READY_WAIT_EXACT_CONTROLLER_REAL_READ_RELEASE','families':families,'sources':3,'expected_rows':7770,'score_period':'202012','signal':'2021-01-04T21:00:00+00:00','old_result_bytes':oldbytes,'old_result_files':2,'old_body_reads':0,'new_body_reads':0,'proposal':{'old_result_read_bytes_exact':oldbytes,'old_result_domain_cap':2*1024**2,'new_committed_result_domain_cap':8*1024**2,'control_cap':32*1024**2,'own_checkpoint_and_output_cap':16*1024**2,'RSS_cap':1024**3,'threads':2,'each_original_file_opens':1,'same_buffer_sha_decode_persist':True,'known_C_line_old_before':36542531,'known_C_line_old_after_exact_plan':38143318,'known_C_line_new_before_including_C53_C54_corrections':6383173,'new_8MiB_proposal_plus_prior':6383173+8*1024**2,'new_prior_plus_proposal_below16MiB':6383173+8*1024**2<16*1024**2},'pending':['Exact new commit/part/receipt pins and completion must be supplied before actual comparison; no directory polling.', 'New History unit declaration may be generic ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT; report against contract-bound source-specific unit, do not auto-alias.', 'History thin Parquet omits source_version/project/parameters/component/kind/units: explicit metadata-bound, never claimed wire-observed.', 'Any numeric discrepancy remains a discrepancy; unequal float without accepted evidence-bound tolerance reports TOLERANCE_UNBOUND.','New row locator richer than thin old output is reported as NEW_ONLY_NOT_COMPARABLE, not independently verified using absent old locators.']}
 (H/'readset_and_budget.json').write_text(json.dumps(scope,ensure_ascii=False,indent=2)+'\n')
 (H/'source_bindings.json').write_text(json.dumps(needed,ensure_ascii=False,indent=2)+'\n')
 unitrules={'HISTORY2':{sid:{'contract_unit':specs[sid][1],'project':specs[sid][0],'wire_unit_present':False,'binding_method':'D43 outrow SPECS literal through D42->D38; thin Parquet no unit column'}for sid in specs},'BETA1':{'OSAP:2026.10:BetaTailRisk':{'contract_unit':'PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE','wire_unit_present':True,'binding_method':'A47 compact native unit literal; new facade same unit literal'}},'parameter_rules':'Exactly approved {} for all three; explicit metadata-bound where old wire omits it, not free parameters','exact_types':'HISTORY Decimal text to Decimal exact; BETA binary64 float.hex; Fraction tags decoded without downcast but reject unexpected source kind','state_mapping':'HISTORY FINITE/HELD/SOURCE_NULL explicit; BETA FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT -> FINITE, NATIVE_LT72_VALID_PAIRS -> SOURCE_NULL; unknown enum reports error, no prefix pass','clock_rules':'Use actual row latest + explicit signal timezone, preserve NULL clock for unavailable result; finite clock required, never fallback signal','origin':'Old rows must declare REAL; no identity/origin reassignment','input_reference_proof_limit':'Result comparison is not recomputation of annual cohorts/16969class277month Beta domain; prior accepted source reference contracts retained'}
 (H/'normalization_contract.json').write_text(json.dumps(unitrules,ensure_ascii=False,indent=2)+'\n')
 (H/'control_preparation_ledger.json').write_text(json.dumps({'reads':controls,'bytes':sum(x['bytes']for x in controls),'old_results_body':0,'new_parts_body':0,'original_data':0,'math_calls':0},ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'status':scope['status'],'sources':3,'expected_rows':rowcount,'old_bytes_proposed':oldbytes,'control_read_bytes':sum(x['bytes']for x in controls),'body_reads':0}),flush=True)
if __name__=='__main__':main()
