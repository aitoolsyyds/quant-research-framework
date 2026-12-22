"""Additive delivery/readback; reuse freshcommit hashes, no inputbody rehash."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from collections import Counter
import json,hashlib,math
HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(HERE.parent/'D_Beta全范围实际runner_v27'));from runtime import IO
import pyarrow as pa,pyarrow.parquet as pq
r=HERE/'runs/beta_full16969_d28_continuation1';out=HERE/'actual_handoff_v2';out.mkdir(exist_ok=False)
audit=json.loads((r/'audit_end.json').read_text());base=dict(audit['used_before_this_record']);base['derived']+=(r/'audit_end.json').stat().st_size;c=json.loads((HERE/'recovery_contract.json').read_text());base['derived']+=1126721;base['control']+=3989;caps=c['new_cumulative_IO_caps_proposed'];io=IO(HERE.parents[3],r,[],list(r.rglob('*.parquet')),caps,base);io.authorized=True;io.stage='handoff_readback'
for f in [r/'exit.json',r/'audit_end.json',r/'threads.json',r/'result.json',r/'checkpoint.json',r/'beta_manifest.json',r/'audit_end.json',HERE/'recovery_contract.json']:io.charge(str(f),f.stat().st_size,'read')
with io:
 data_pins={};receipt_pins=[];betaparts=[];tailparts=[];beta_states=Counter();tail_states=Counter();reasons=Counter();keys=set();months=set();census=0;arraysmax=0
 for folder in sorted(f for f in (r/'beta_parts').glob('beta_*')if f.is_dir()):
  f=folder/'receipt.json';raw=f.read_bytes();rec=json.loads(raw);receipt_pins.append({'path':str(f),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()})
  for z in rec['files']:
   q=folder/z['name'];s=q.stat();assert s.st_size==z['bytes'];data_pins[str(q)]={'path':str(q),'bytes':z['bytes'],'sha256':z['sha256'],'mtime_ns':s.st_mtime_ns,'hash_basis':'REUSED_WRITE_COMMIT_SHA'}
  f=folder/'details.json';raw=f.read_bytes();assert hashlib.sha256(raw).hexdigest()==data_pins[str(f)]['sha256'];details=json.loads(raw)
  f=folder/'values.parquet';raw=f.read_bytes();assert hashlib.sha256(raw).hexdigest()==data_pins[str(f)]['sha256'];typed=pq.read_table(pa.BufferReader(raw)).to_pylist();assert len(typed)==len(details)==rec['details']['rows']
  for d,a in zip(details,typed):
   native=d['permaticker'];assert native not in keys;keys.add(native)
   for field in ['permaticker','status','source_id','definition_version','month']:assert a[field]==d[field]
   assert a['latest_required_assumed_at']==d.get('latest_required_assumed_at')and a['actual_available_at']is None and a['actual_published_at']is None
   if d['value']is None:assert a['raw_value']is None
   else:assert math.isfinite(d['value'])and d['value'].hex()==a['raw_value'].hex()
   beta_states[d['status']]+=1
   if d['status'].startswith('FINITE_'):assert d.get('valid_pairs',d.get('pairs'))>=72
   else:assert d['status']=='NATIVE_LT72_VALID_PAIRS'and d['value']is None
  betaparts.append({'key':folder.name,'rows':len(details),'typed':data_pins[str(folder/'values.parquet')],'details':data_pins[str(folder/'details.json')],'states':rec['details']['states'],'receipt_sha256':receipt_pins[-1]['sha256']})
 assert len(keys)==2590 and len(betaparts)==64
 for folder in sorted(f for f in (r/'tail_blocks').glob('tailblock_*')if f.is_dir()):
  f=folder/'receipt.json';raw=f.read_bytes();rec=json.loads(raw);receipt_pins.append({'path':str(f),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()});z=next(f for f in rec['files']if f['name']=='values.json');f=folder/'values.json';raw=f.read_bytes();assert len(raw)==z['bytes']and hashlib.sha256(raw).hexdigest()==z['sha256'];values=json.loads(raw);pin={'path':str(f),'bytes':z['bytes'],'sha256':z['sha256'],'mtime_ns':f.stat().st_mtime_ns,'hash_basis':'WRITE_COMMIT_SHA_READBACK_MATCHED'};data_pins[str(f)]=pin
  for month,d in values.items():
   assert month not in months;months.add(month);census+=d['population_rows'];tail_states[d['status']]+=1;reasons.update(d['reason_counts']);arraysmax=max(arraysmax,d['block_numeric_array_bytes']);assert sum(d['reason_counts'].values())==d['population_rows'];assert sum(p['rows']for p in d['locator_partitions'])==d['population_rows']
  tailparts.append({'key':folder.name,'months':sorted(values),'rows':sum(v['population_rows']for v in values.values()),'values':pin,'receipt_sha256':receipt_pins[-1]['sha256']})
 assert len(months)==277 and census==35797987 and len(tailparts)==24 and sum(reasons.values())==35797987
 proof=json.loads((r/'verified_projection.json').read_text());assert len(proof['files'])==576
 for pin in proof['files']:
  s=Path(pin['path']).stat();assert(s.st_size,s.st_mtime_ns)==(pin['bytes'],pin['mtime_ns'])
 oldproof=json.loads(Path(c['projection_boundary']['path']).read_text());oldpin=oldproof['old_failed_checkpoint'];assert hashlib.sha256(Path(oldpin['path']).read_bytes()).hexdigest()==oldpin['sha256']
 result=json.loads((r/'result.json').read_text());end=json.loads((r/'exit.json').read_text());assert end['exit_code']==0
 artifacts=[]
 for f in sorted(r.rglob('*')):
  if not f.is_file():continue
  if str(f)in data_pins:artifacts.append(data_pins[str(f)]);continue
  raw=f.read_bytes();artifacts.append({'path':str(f),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'mtime_ns':f.stat().st_mtime_ns,'hash_basis':'HANDOFF_METADATA_READBACK'})
 summary={'status':'COMPLETE_REAL_NATIVE_BETA_WAIT_INDEPENDENT_NUMERIC_QA','PID':65799,'exec_session':79684,'exit_code':0,'elapsed_seconds':end['elapsed'],'namespace':16969,'source_rows':35797987,'source_parts_imported_verified':576,'tail_months':277,'tail_blocks':24,'tail_states':dict(tail_states),'daily_policy_reason_counts':dict(reasons),'Beta_rows':2590,'Beta_parts':64,'Beta_states':dict(beta_states),'old_D27_pending_hash_unchanged':True,'new_original_source_reads':0,'source_cumulative_bytes':base['source'],'max_RSS_bytes':result['memory']['observed_RSS_highwater'],'Arrow_allocator_peak':result['memory']['observed_Arrow_pool_highwater'],'table_nbytes_peaks':result['memory']['observed_table_nbytes_highwater'],'observed_block_numeric_arrays_max_bytes':arraysmax,'parsed_metadata_highwater':result['reader']['parsed_highwater'],'raw_footer_cached_bytes':result['reader']['raw_bytes'],'actual_threads':result['threads'],'IO_after_actual_run_including149byte_audit_selfwrite':base,'handoff_IO_charged_to_same_caps':True,'typed_vs_details_all2590_readback':True,'new_463MB_or_original_data_rehash_during_packaging':False,'coverage_increment':0,'memory_issue':'RuntimeRSSpassed; issueclosureawaitC/rootnumericQA','effect_boundary':'STOP_BEFORE_SINGLE_FACTOR_VALIDITY_TEST; noIC/groups/labels/backtest'}
 (out/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
 (out/'qa_interface.json').write_text(json.dumps({'status':'FROZEN_QA_COMPARISON_INTERFACE','source_id':'OSAP:2026.10:BetaTailRisk','project_version':c['project_version'],'decision_at':c['clock'],'scope':'full16969reference; all2590targetkeys','Beta':betaparts,'tail':tailparts,'daily_census':dict(reasons),'input_projection':{'verified_proof':str(r/'verified_projection.json'),'576spool_manifest':c['projection_manifest'],'schema':['permaticker','date','price_index_return','return_status','field_issue_mask','assumed_available_at','v16_file_ordinal'],'full_SHA_already_verified_once':True,'read_original_source_required':False},'monthly_history':'AcceptedD26shared64parts213789rows17fields. Exactpins inD27monthly_manifest referredbyrecovery_contract.old_contract.','lineage':'Each tailmonth has full locator_partitions; Beta.details has window_details/x-y states/native monthly locator. Typedvalues match details bykey exactly; NULLnot0.','tolerance':'FrozenA18 tail1e-12+1e-10abs; Beta1e-10+1e-8abs; keys/counts/states/clocks exact','not_accepted':'OriginalCRSP/sourcepolars_ols parity, efficacy/IC/groups/costs'},ensure_ascii=False,indent=2)+'\n')
 (out/'output_manifest.json').write_text(json.dumps({'status':'FROZEN_REAL_OUTPUTS','files':artifacts,'count':len(artifacts),'commit_receipts':receipt_pins,'576input_payload_rehashes_in_handoff':0,'original_source_hashes':0},ensure_ascii=False,indent=2)+'\n')
 refs=[]
 for f in [out/'summary.json',out/'qa_interface.json',out/'output_manifest.json',HERE/'beta_full16969_d28_continuation1_launcher.json',HERE/'beta_full16969_d28_continuation1_launcher_exit.json',HERE/'beta_full16969_d28_continuation1_session.json',HERE/'beta_full16969_d28_continuation1.log']:
  raw=f.read_bytes();refs.append({'path':str(f),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()})
 (out/'manifest.json').write_text(json.dumps({'status':summary['status'],'files':refs},ensure_ascii=False,indent=2)+'\n')
final={'status':'WITHIN_CUMULATIVE_CAPS_AFTER_RUN_AND_HANDOFF','charged_upper_bound_before_this_audit_record':io.used.copy(),'caps':caps,'run_end_plus_failed_packaging_reads_before_final_handoff':base,'failed_packaging_charged':{'status': 'PACKAGING_ONLY_FAILURE_RETAINED_NOT_RUN_FAILURE', 'attempt1': 'MissingexplicitD27runtimeimportpath beforeanydataread', 'attempt2': 'globmatchedbeta_0.intent.jsonasfolder afterbeta_0readback; requiresis_dirfilter', 'attempt2_known_derived_reads': 1126721, 'attempt2_known_control_read': 3989, 'actual_run_exit_unchanged': 0, 'compute_reruns': 0, 'original_source_reads': 0},'handoff_new_measured_transfers':io.report()['this_attempt_measured_transfer'],'source_new_bytes':0,'accounting':'Prefixcontainsdeclaredreserves; notallpuremeasuredIO. Finalrecordselfwriteexcluded. Originalrunreportselfwrite149included. IndependentrootQAseparate.','budget_remaining_before_this_record':{k:caps[k]-io.used[k]for k in caps}}
(out/'IO_FINAL.json').write_text(json.dumps(final,ensure_ascii=False,indent=2)+'\n');raw=(out/'manifest.json').read_bytes();(out/'READY.json').write_text(json.dumps({'status':'READY_COMPLETE_REAL_BETA_WAIT_ROOT_C_INDEPENDENT_QA','manifest':{'path':str(out/'manifest.json'),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()},'IO_final':str(out/'IO_FINAL.json'),'actual_exit':0,'rows':2590,'tail_months':277,'scope_native_classes':16969,'new_original_source_reads':0,'coverage_increment':0,'effect_tests_started':False},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'ready':str(out/'READY.json'),'Beta_states':dict(beta_states),'tail_states':dict(tail_states),'daily_census_rows':sum(reasons.values()),'run_RSS':summary['max_RSS_bytes'],'finalIO':io.used,'remaining':final['budget_remaining_before_this_record']},ensure_ascii=False))
