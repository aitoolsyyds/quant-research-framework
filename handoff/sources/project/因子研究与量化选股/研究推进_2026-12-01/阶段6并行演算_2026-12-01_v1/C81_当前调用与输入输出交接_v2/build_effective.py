from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,ast,copy
H=Path(__file__).resolve().parent;PAR=H.parent;OLD=PAR/'C81_当前调用与输入输出交接_v1';CTL=H.parents[2]/'中控/新中控接手_2026-12-01'
def ref(p):p=Path(p);return{'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def artifact(p):
 p=Path(p)
 # Use accepted manifest hashes when available, verify only small artifacts as necessary.
 return ref(p)
base=json.loads((OLD/'current_call_contracts81.json').read_text());entries=copy.deepcopy(base['exact81']);eight={'001','008','014','019','029','034','035','052'};accept=CTL/'Formulaic价格收益八项20720端点中控验收_v1.json';receipt=json.loads(accept.read_text());assert receipt['status']=='CONTROLLER_ACCEPT8_SCOPED_PROJECT_PRICE_RETURN_FORMULA_CASES_WITH_METADATA_NOTE'
C8=PAR/'C_Formulaic历史价格变化率八项_v6';c8=json.loads((C8/'contract.json').read_text());oracle=PAR/'C_Formulaic历史价格变化率八项_v6/oracle.py'
clarify={'schema':'C8_ORACLE_METADATA_CLARIFICATION_v1','effective_at_utc':datetime.now(timezone.utc).isoformat(),'status':'EFFECTIVE_APPEND_ONLY_METADATA_CORRECTION_NO_MATH_CHANGE','source_ids':receipt['source_ids'],'frozen_contract':ref(C8/'contract.json'),'superseded_field':'independent_oracle','frozen_text':c8['independent_oracle'],'effective_text':'Independent bounded literal source AST interpreter of eight exact001/008/014/019/029/034/035/052 definitions; derived historical split-close price changes; Fraction arithmetic/Decimal160 where needed; bounded per-native memo; no production imports. 029 literal AST logs/L1 independently checked rather than production rank identity; 001 activebranches and052 NULL tail preserved.','actual_oracle':ref(oracle),'actual_AST_formula_binding':{'path':str(C8/'contract.json'),'json_pointer':'/specs/*/exact_formula/expression_tree'},'evidence':[ref(accept),ref(C8/'test_result.json'),ref(C8/'output_readback.json'),ref(C8/'delivery_manifest.json')],'numeric_results_changed':False,'old_files_modified':False,'limitations':receipt['limits']}
(H/'oracle_metadata_clarification.json').write_text(json.dumps(clarify,ensure_ascii=False,indent=2)+'\n')
policy=json.loads((PAR/'C_Qlib_Formulaic计算实现_v2/policy.json').read_text());flat=[]
for r in entries:
 sid=r['source_id'];n=sid.split(':')[-1];cfg=json.loads(Path(r['contract']['path']).read_text());module=Path(r['current_call']['module']['path']);family_root=module.parent
 if n in eight and sid.startswith('FORMULAIC'):
  r['status']='CONTROLLER_ACCEPTED_SCOPED_CASE';r['acceptance']=ref(accept);r['effective_oracle_clarification']=ref(H/'oracle_metadata_clarification.json');r.pop('pending_evidence',None)
 lane=r.get('project_lane')
 if lane is None:
  if sid in ['QLIB::KMID','FORMULAIC101:012','FORMULAIC101:101']:lane=policy['entries'][sid]['project_version']
  elif sid.startswith('QLIB'):
   lane='QLIB_NATIVE_DEFAULT_2020_DECLARED_INPUT_PREFIX_v1'if module.name=='native_adapter.py'else'QLIB_native_close_v3'
  elif n in ['009','024','046','049','051']:lane='PROJECT_FORMULAIC_complete_integer_windows_v3'
  elif n=='018':lane=cfg['operator_profile']['018_version']
  elif n=='033':lane='PROJECT_FORMULAIC033_average_ties_over_Nvalid_EXACT_RATIO_v1'
  else:lane=cfg['operator_profile']['version']
 r['primary_implementation_version']=lane
 r['preferred_only_by_default']=True
 r['status_scope']='accepted fixed cases only; not fullhistory/parameterdomain/effects or new-run authorization'
 if sid=='FORMULAIC101:037':assert lane=='PROJECT_FORMULAIC037_SEPARATE_COMPONENT_DEPENDENCIES_V2'and module.parent.name=='C_037独立分量修订_v6'
 for v in r['variants']:
  param=v['parameters'];key=v['variant_key'];call=copy.deepcopy(r['current_call']);recipe={'callable':call['callable'],'input_boundary':'caller validated REAL origin, explicit role/field Unit/clock/missing/pool guards BEFORE body; purekernelisnotinputgate','unbound_data_arguments':'caller must supply approved prepared inputs; resolver does not execute these calls'}
  if sid=='QLIB::RSQR':recipe['literal_arguments']={'window':param['parameter']};recipe['data_arguments']=['values','index(endpoint_slot)']
  elif sid=='QLIB::WVMA':recipe['literal_arguments']={'window':param['parameter']};recipe['data_arguments']=['inputs.close','inputs.volume']
  elif module.name=='native_adapter.py':recipe['literal_arguments']={'formula':param['formula'],'stable_corr':False};recipe['data_arguments']=['inputs(field -> ordered daily values)']
  elif sid.startswith('QLIB')and call['callable']=='qlib_series':recipe['literal_arguments']={'variant':param};recipe['data_arguments']=['values(ordered close)']
  elif sid in ['QLIB::KMID','FORMULAIC101:012','FORMULAIC101:101']:recipe['literal_arguments']={'request_source_id':sid};recipe['data_arguments']=['Calculator.request(exactsid)','validated RealRankWindow','chunk_rows from approved input contract'];recipe['must_not_use']='ArtificialPacket for REAL data; internal boundmethod without prior realguard'
  elif call['callable']=='formulaic_series':recipe['literal_arguments']={'sid':sid};recipe['data_arguments']=['ordered_close_values']
  elif n=='033':recipe['literal_arguments']={};recipe['data_arguments']=['complete expectedpool rows with readiness and invalidreason','expected stable native IDs']
  elif n=='018':recipe['literal_arguments']={};recipe['data_arguments']=['O_last10,C_last10 pernative -> component018','completepool exactexpressions -> rank018'];recipe['composition']=['component018','rank018']
  elif n=='037':recipe['literal_arguments']={};recipe['data_arguments']=['masked_O[pool,201]','masked_C[pool,201]','pids'];recipe['dependency_masks']={'first':'O[:-1]200,C[:]201','second':'O_t,C_t only'}
  else:recipe['literal_arguments']={'sid':n};recipe['data_arguments']=['Production prepared context from exact bound contract','nativeID','endpoint_slot from full calendar'];recipe['context_abi']='matrices,pids,pools'if n in eight else'data,pools,units'
  if sid.startswith('QLIB'):case=copy.deepcopy(v['case_evidence'])
  elif n in ['009','024','046','049','051']:case=ref(PAR/'C_close入口顺序修复_v3_1/runs/close_fixed3_202012_v3_1/result.json')
  elif n in ['012','101']:case=ref(PAR/'C_共享时序算子扩展_v3/OHLCV_actual_v1/run/result.json')
  else:
   results=sorted(family_root.glob('runs/**/result.json'));assert len(results)==1,(sid,results);case=ref(results[0])
  result_path=Path(case['path']);numfiles=list(result_path.parent.glob('raw_outputs.parquet'))or list(result_path.parent.glob('raw_rank.parquet'));numeric=ref(numfiles[0])if numfiles else case
  field='project_raw'if sid=='QLIB::RSQR'else'raw_rank'if n=='033'and sid.startswith('FORMULAIC')else'raw'
  record={'source_id':sid,'source_version':r['source_version'],'variant_key':key,'source_parameters':param,'implementation_version':lane,'accepted_default':True,'calculation_function':call,'literal_call_recipe':recipe,'configuration':r['contract'],'effective_configuration_overlays':[r['effective_oracle_clarification']]if'effective_oracle_clarification'in r else[],'input_contract_obligations':r['input_obligations'],'input_prefix':v.get('input_prefix',cfg.get('time_policy',cfg.get('dates','see exact bound contract'))),'output_contract_obligations':r['output_obligations'],'case_metadata_artifact':case,'numeric_output_artifact':numeric,'artifact_selector':{'source_id':sid,'variant_key':key if sid.startswith('QLIB')else'not stored in some legacy output: singleton exact_AST','primary_value_field':field,'native_IDs':'all keys in scoped case, invalid/NULL retained'},'remaining_limits':{'wholehistory_or_domain_pass':False,'research_or_effectiveness_pass':False,'local_gates_preserved':r['source_local_gates_preserved'],'diagnostic_native_lane':r.get('diagnostic_source_lane'),'research_meaning_hold':r.get('remaining_use_hold'),'input_frequency_and_scoring_schedule_must_stay_separate':True},'case_acceptance':r.get('acceptance',r.get('variant_lineage_acceptance','parentroot scopedacceptances; see referenced case delivery'))}
  flat.append(record)
assert len(entries)==81 and len(flat)==489 and len({(r['source_id'],r['variant_key'])for r in flat})==489
(H/'effective_sources81.json').write_text(json.dumps({'schema':'C81_EFFECTIVE_SOURCE_CALLS_v2','status':'ALL81_SCOPED_CASES_CONTROLLER_ACCEPTED','supersedes':ref(OLD/'delivery_manifest.json'),'entries':entries,'no_generic_calculation_engine':True},ensure_ascii=False,indent=2)+'\n')
(H/'effective_variants489.json').write_text(json.dumps({'schema':'C81_EFFECTIVE_VARIANT_CALLS_v2','status':'ALL489_SOURCE_CONFIG_FUNCTION_ARTIFACT_BINDINGS_PRESENT','variants':flat,'no_new_execution_authority':True},ensure_ascii=False,indent=2)+'\n')
(H/'status.json').write_text(json.dumps({'accepted_source_definitions':81,'accepted_variant_scoped_case_bindings':489,'pending_source_definitions':0,'metadata_clarification':ref(H/'oracle_metadata_clarification.json'),'supersedes_v1_only_for_current_metadata':True,'old_v1_and_eight_package_unchanged':True,'not_wholehistory_or_effects':True},indent=2)+'\n');print('built effective81 +489; old bytes untouched')
