"""Independent full state/metadata readback; no own classifier or factor mathematics."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json,sys,importlib.util
H=Path(__file__).absolute().parent;G=H.parent;C=G/'momvol_final_state_context_candidate_v2'
SOURCE='OSAP:2026.10:MomVol';SV='9f053398c4995651d822e90d81526d0644c6f3e5'
PV='PROJECT_NASDAQ_2010_2025_MOMVOL_STRICT_PRICEINDEX6_MEANVOL6_QCUT10_QCUT3_OBS24_FINAL_STATE_v1';CV='REAL_MOMVOL_FULL_OWN_BOUND_FULL_REFERENCE_DEPENDENCY_CONTEXT_V1'
OWN_PV='PROJECT_NASDAQ_2010_2025_MOMVOL_OWN_OBS24_BOUND_FILTER_v1';OWN_CV='REAL_MOMVOL_FULL_OWN_BOUND_CANDIDATE_V1'

def need(ok,why):
 if not ok:raise ValueError(why)

def clock(s):
 d=datetime.fromisoformat(s);need(d.tzinfo is not None and d.utcoffset() is not None,'AWARE_CLOCK');return d

def expected_route(own,unknown):
 need(own in {'SOURCE_NULL','HELD','PENDING_REFERENCE'} and type(unknown) is int and unknown>=0,'EXACT_INPUT_STATES')
 if own=='SOURCE_NULL':return 'SOURCE_NULL','SUFFICIENT_ORIGINAL_OWN_NULL'
 if unknown==0:raise ValueError('COMPLETE_POOL_REQUIRES_ORIGINAL_NUMERICAL_BRANCH_NO_HELD_SUBSTITUTE')
 return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'

def dependency_plan(month):
 y,m=map(int,month.split('-'));serial=12*y+m-1
 def shift(lag):i=serial-lag;return f'{i//12:04d}-{i%12+1:02d}'
 return dict(rank_nodes=[dict(label='MomVol_Q10_short',month=month,qualification='FULL21052_DELAYED_NODE_AT_OUTPUT_MONTH',fields=dict(price_index=[shift(k)for k in range(6,0,-1)])),dict(label='MomVol_Q3_meanvol6_min5',month=month,qualification='SAME_FULL21052_DELAYED_NODE_AT_OUTPUT_MONTH',fields=dict(monthly_volume=[shift(k)for k in range(5,-1,-1)]))],historical_rank_qualification_nodes=[],historical_field_policy='Apply these calendar leaf requirements to every current qualified reference native, no own-obs24 filtering',obs24_role='OUTPUT_ONLY_AFTER_BOTH_QCUT_CALLS')

def source_fields(row,source,reused,own_candidate):
 need((row['native'],row['month'])==(source['native'],source['month']),'SOURCE_KEY')
 changed={'state_candidate','project_version','context_version','reason','input_project_version','input_context_version'}
 for name,value in source.items():
  if name not in changed:need(row.get(name)==value,'PRESERVED_OWN_FIELD:'+name)
 need(row['input_state_candidate']==source['state_candidate'] and row['input_project_version']==source['project_version']==OWN_PV and row['input_context_version']==source['context_version']==OWN_CV and row['input_reason']==source['reason'],'EXACT_INPUT_VERSION_STATE_REASON')
 if not reused:need(own_candidate==source,'ORIGINAL_NEW_OWN_CANDIDATE_EQUALS_FROZEN_INTEGER_EXPECTATION')
 else:
  for name,value in own_candidate.items():
   if name not in {'project_version','context_version'}:need(source.get(name)==value,'REUSE12_ONLY_EXISTING_VERSION_FIELDS_CHANGED:'+name)

def final_row(row,source,lineage,reused,own_candidate,mask,axisref,unknown,qualification,definition_ref,definition):
 source_fields(row,source,reused,own_candidate)
 need(row['source_id']==SOURCE and row['source_version']==SV and row['project_version']==PV and row['context_version']==CV,'EXACT_FINAL_VERSION')
 need(row['origin']=='REAL' and row['period']==row['month'].replace('-','') and row['component']=='value' and row['raw_kind']=='float64' and len(row['snapshot_id'])==64 and all(c in '0123456789abcdef'for c in row['snapshot_id']),'CANONICAL_SOURCE_KEY')
 need(row['source_definition']==definition_ref and row['definition_project_version']==definition['binding']['project_version'] and row['parameters']==definition['binding']['parameters'] and row['variant_key']==definition['binding']['variant_key'],'ADOPTED_SOURCE_DEFINITION')
 need(row['project_return_policy']=='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL' and row['author_ret_null_policy']=='FILL0_IN_SOURCE_AUTHOR_ONLY','STRICT_PROJECT_RETURN_POLICY_NOT_AUTHOR_FILL0')
 need(row['unit']=='MOMENTUM_DECILE_INDEX_1_TO10_WHEN_VOLUME_TERCILE3' and row['state_source_lineage']==lineage,'EXACT_UNIT_AND_INDEPENDENT_LINEAGE')
 need(row['value'] is row['actual_available_at'] is row['actual_published_at'] is None and row['formal_credit']==row['qcut_calls']==row['momentum_calls']==row['return_zero_fill_calls']==row['finite_arithmetic_cases']==0,'ACTUAL_NULL_NOT_ZERO_OR_NEW_ARITHMETIC')
 need(row['all_keys_independent_arithmetic'] is False and row['factor_usable'] is False and row['full_factor_state_certified'] is False and row['final_factor_certified'] is False and row['full_structure_state_only'] is True and row['reference_membership_changed'] is False and row['source_obs24_after_qcut'] is True,'HONEST_STATE_ONLY_BOUNDARY')
 signal=clock(row['signal_available_at']);need(row['own_qualification']['state']==1 and clock(row['own_qualification']['known_at'])==clock(qualification['known_at'])==signal and clock(row['latest_required_at'])==signal and clock(row['latest_input_available_at'])<=signal,'ACTUAL_RAW_OWN_MASK_AND_CLOCK')
 need(row['clock_validation']=='INHERITED_ACCEPTED_OWN_CLOCKS_AND_RECHECKED_FULLMASK_MODEL_CLOCK_NOT_RAW_LEAF_REAUDIT','INHERITED_RAW_CLOCK_QA_BOUNDARY')
 want,reason=expected_route(source['state_candidate'],unknown);need((row['state'],row['reason'])==(want,reason),'INDEPENDENT_FINAL_STATE_RULE')
 if want=='SOURCE_NULL':
  upper=source['upper_proof']['upper'];a=source['input_admission']
  need(type(upper) is int and 0<=upper<24 and a['current_observed'] and 0<a['lower']<=upper and source['reason']=='ADOPTED_PROJECT_OBSERVED_MONTH_UPPER_LT24','SUFFICIENT_OWN_UPPER_LT24_NOT_LAG_NULL')
  need(row['whole_reference_pool_used'] is False and 'full_reference_pool_evidence'not in row and 'required_field_dependency_plan'not in row and 'required_reference_leaf_fields_evaluated'not in row and row['state_proof']=='SUFFICIENT_ADOPTED_OWN_UPPER_LT24_NO_UNRELATED_POOL_OR_FIELD_REQUIRED','OWN_NULL_NO_IRRELEVANT_POOL')
 else:
  need(unknown>0 and row['whole_reference_pool_used'] is True,'FULL_REFERENCE_UNKNOWN_SUFFICIENT')
  pool=dict(node=mask['node'],axis=axisref,raster=mask['raster'],row_index=mask['index'],namespace_count=21052,state_counts={str(k):v for k,v in mask['state_counts'].items()},unknown=unknown,qualification_node=mask['qualification_node'],rank_node_labels=['MomVol_Q10_short','MomVol_Q3_meanvol6_min5'])
  need(row['full_reference_pool_evidence']==pool and row['required_field_dependency_plan']==dependency_plan(row['month']) and row['required_reference_leaf_fields_evaluated'] is False and row['state_proof']=='SUFFICIENT_CURRENT_FULLMASK_UNKNOWN_NOT_A_FULLPOOL_HISTORICAL_FIELD_AUDIT','FULL192_REFERENCE_MASK_NOT_PARTIAL_POOL_OR_ALL_FIELD_QA')
 return row['state']

def load_context():
 sys.path.insert(0,str(C));spec=importlib.util.spec_from_file_location('_momvol_final_context_readers',C/'context.py');K=importlib.util.module_from_spec(spec);spec.loader.exec_module(K);return K

def main():
 K=load_context();_,E,F=K.helpers()
 for ref in E.doc(H/'RELEASE.json')['pins']:E.checked(ref)
 for ref in E.doc(C/'RELEASE.json')['pins']:E.checked(ref)
 need(E.doc(C/'TERMINAL.json')['status']=='FULL489677_MOMVOL_CANONICAL_STATE_NATIVE0_WAIT_ROOT_NO_POST','FINAL_CONTEXT_TERMINAL_REQUIRED')
 phases={};launches={};task='momvol.final.state.full489677'
 for phase in ['collect','expected','produce','check']:
  ep=C/'native'/task/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');e,l=E.doc(ep),E.doc(lp)
  need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'],'REAL_FINAL_NATIVE_PHASES')
  need(l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and l['argv'][-3:]==[str(C/'recover.py'),phase,task],'EXACT_ORIGINAL_FINAL_ENTRY_CAP');phases[phase]=E.pin(ep);launches[phase]=E.pin(lp)
 coll=E.doc(C/'COLLECTION.json');need(coll['complete'] and coll['keys']==489677 and len(coll['records'])==525 and len(coll['reused12']['keys'])==12 and not coll['waiting'] and not coll['errors'],'COMPLETE_525_PLUS12_SOURCE_COLLECTION')
 actual=K.lifecycle.complete_terminal(K.OWN,E.doc(C/'SOURCE_OWNER_BINDING.json'));K.lifecycle.bind_collection(actual,coll)
 adoption=E.doc(C/'ROOT_OWN_COLLECTION_ADOPTION.json');need(adoption['status']=='ROOT_ADOPTED_COMPLETE_MOMVOL_OWN_BOUND_COLLECTION_NOT_FACTOR_PASS' and adoption['collection']==E.pin(C/'COLLECTION.json'),'EXACT_OWN_COLLECTION_ADOPTION')
 ready=E.doc(C/'EXPECTED_READY.json');made=E.doc(C/'PRODUCED.json');check=E.doc(C/'CHECK.json')
 need(ready['release']==E.pin(C/'RELEASE.json') and ready['collection']==check['collection']==E.pin(C/'COLLECTION.json') and ready['root_collection_adoption']==E.pin(C/'ROOT_OWN_COLLECTION_ADOPTION.json') and made['expected_ready']==E.pin(C/'EXPECTED_READY.json') and check['output']==made['output'] and check['expected']==ready['expected'],'FROZEN_FINAL_EXPECTED_OUTPUT_SOURCE_CHAIN')
 masks,mp,axis,arrays=F.fullmasks();need(mp==ready['mask_pins'] and len(axis)==21052 and len(masks)==len(arrays)==192,'FULL192_ACTUAL_REFERENCE_AXIS')
 need(set(masks)=={f'{year:04d}-{month:02d}'for year in range(2010,2026)for month in range(1,13)},'EXACT2010_2025_MONTH_AXIS')
 unknowns={m:int((arrays[m]==2).sum())for m in masks}
 for m in masks:
  need(unknowns[m]==masks[m]['unknown'] and unknowns[m]>0 and len(arrays[m])==21052,'FULL192_UNKNOWN_CENSUS_SUFFICIENCY')
  actual_counts=Counter(map(int,arrays[m]));need(set(actual_counts)<={0,1,2} and {k:actual_counts.get(k,0)for k in [0,1,2]}=={int(k):v for k,v in masks[m]['state_counts'].items()},'FULL192_ALL_QUALIFICATION_STATES_RAW_READBACK')
 prepare_native={str(bucket):E.native(K.OWN,E.task(bucket),'prepare')for bucket in range(64)}
 reuse=E.reuse12();need(reuse==coll['reused12'],'ORIGINAL12_NATIVE_AND_VERSION_MAPPING_INHERITED')
 def originals():
  records=[(rec['bucket'],rec['batch'],*[E.doc(E.checked(ref))for ref in rec['artifacts'][:3]],False,rec)for rec in coll['records']]
  records.append((0,'reused12',E.doc(K.FIRST/'PREPARED.json'),E.doc(K.FIRST/'EXPECTED_READY.json'),E.doc(K.FIRST/'PRODUCED.json'),True,None))
  for bucket,batch,pre,w,madeown,reused,record in records:
   if record:
    for ref in record['artifacts']:E.checked(ref)
    for refs in record['native'].values():
     e,l=E.doc(E.checked(refs['exit'])),E.doc(E.checked(refs['launch']));need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['rss_cap']==1<<30,'ORIGINAL_OWN_NATIVE_SOURCE_QA_INHERITANCE')
   expected=E.doc(E.checked(w['expected']))['cases'];scope_ref=None;scope=None
   for line,(bu,answer,candidate) in enumerate(zip(E.rows(pre['inputs']),expected,E.rows(madeown['output']),strict=True)):
    if scope_ref is None:scope_ref=bu['scope'];scope=E.doc(E.checked(scope_ref))
    need(bu['scope']==scope_ref,'FIXED_BATCH_SOURCE_SCOPE');source=E.expected_canonical(bu,answer,scope)
    lineage=dict(bucket=bucket,batch=batch,line=line,own_candidate=madeown['output'],independent_expected=w['expected'],prepared_input=pre['inputs'],old12_reused=reused,new_gate_calls=0)
    yield source,lineage,reused,candidate
 counts=Counter();reasons=Counter();owncounts=Counter();seen=set();months=set();buckets=set();reused_count=0
 for row,w,(source,lineage,reused,candidate) in zip(E.rows(made['output']),E.rows(ready['expected']),originals(),strict=True):
  need(row==w,'FULL_FROZEN_FINAL_EXPECTATION_OUTPUT_MATCH')
  k=row['native'],row['month'];need(k not in seen and k[0]%64==lineage['bucket'],'DISJOINT_CANONICAL_FULL_KEYS');seen.add(k);months.add(k[1]);buckets.add(k[0]%64);owncounts[source['state_candidate']]+=1;reused_count+=int(reused)
  qualification=F.ownmask(*k,row['signal_available_at'],masks,axis,arrays)
  state=final_row(row,source,lineage,reused,candidate,masks[k[1]],mp[1],unknowns[k[1]],qualification,K.DEFINITION_REF,K.DEFINITION);counts[state]+=1;reasons[row['reason']]+=1
 need(len(seen)==489677 and len(months)==192 and len(buckets)==64 and reused_count==12 and dict(owncounts)==coll['counts'],'FULL_OWN_STATE_COUNTS_INCLUDING_HELD_NOT_ZERO')
 need(check['status']=='FULL_MOMVOL_CANONICAL_KEYS_STATES_METADATA_CLOCKS_INDEPENDENT_EXPECTED_MATCH' and check['keys']==489677 and dict(counts)==check['counts'] and check['finite_arithmetic_cases']==check['formal_credit']==0 and check['all_keys_independent_arithmetic'] is False,'ACTUAL_FINAL_COUNTS_NOT_PREDETERMINED')
 result=dict(status='ROOT_MOMVOL_FROZEN489677_CANONICAL_STATE_ADOPTED_NOT_USABLE_FACTOR',keys=489677,months=192,buckets=64,counts=dict(counts),own_input_counts=dict(owncounts),reasons=dict(reasons),old12_reused=12,own_prepare_native=prepare_native,mask_pins=mp,full_key_state_and_canonical_metadata_comparisons=489677,own_qualification_rows_checked=489677,reference_unknown_months=192,reference_axis_security_count=21052,reference_unknown_min=min(unknowns.values()),reference_unknown_max=max(unknowns.values()),check=E.pin(C/'CHECK.json'),produced=E.pin(C/'PRODUCED.json'),expected_ready=E.pin(C/'EXPECTED_READY.json'),collection=E.pin(C/'COLLECTION.json'),code_release=E.pin(C/'RELEASE.json'),readback_release=E.pin(H/'RELEASE.json'),controller_readback_source=E.pin(Path(__file__).absolute()),native_exits=phases,native_launches=launches,output=made['output'],expected=ready['expected'],accepted_usable_factor_definitions=0,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,new_raw_source_numeric_samples=0,source_qa_inherited=True,own_source_qa_inherited=True,project_return_policy='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL',author_fill0_policy_adopted=False,denominator_source_plan=E.pin(K.OWN/'PLAN.json'),CHNR_formal_cutover=False,CHNR_qualification_pending=True,strict_historical_PIT=False,full_reference_pool_confirmed=False,required_reference_leaf_fields_evaluated=False,strict_project_return_policy=True,return_zero_fill_calls=0,full_factor_state_certified=False,formal_posted=False,efficacy_authorized=False)
 E.save(H/'ROOT_ACCEPTANCE.json',result);print(json.dumps({k:result[k]for k in ['status','keys','counts','own_input_counts']},ensure_ascii=False))
if __name__=='__main__':main()
