"""Reuse complete own collection, fullmasks and streaming checker; no own gate/math reruns."""
from pathlib import Path
import importlib.util,sys,json,argparse,hashlib
from collections import Counter
from dependencies import required,producer_state
from oracle import expected_route
import lifecycle
H=Path(__file__).resolve().parent;G=H.parent;OWN=G/'momvol_own_bound_full_v1';FIRST=G/'momvol_own_filter_execution_v2'
PV='PROJECT_NASDAQ_2010_2025_MOMVOL_STRICT_PRICEINDEX6_MEANVOL6_QCUT10_QCUT3_OBS24_FINAL_STATE_v1';CV='REAL_MOMVOL_FULL_OWN_BOUND_FULL_REFERENCE_DEPENDENCY_CONTEXT_V1'
DEFINITION_PATH=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_横截面34共享上下文_v36/exact34_specs.json'
DEFINITION=next(x for x in json.loads(DEFINITION_PATH.read_bytes())if x['source_id']=='OSAP:2026.10:MomVol')
DEFINITION_REF=dict(path=str(DEFINITION_PATH),bytes=DEFINITION_PATH.stat().st_size,sha256=hashlib.sha256(DEFINITION_PATH.read_bytes()).hexdigest())

def load(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def helpers():
 # Fresh context subprocess; source imports use their own existing directory.
 sys.path.insert(0,str(OWN));C=load('_momvol_complete_original_collector',OWN/'collect.py');E=load('_momvol_complete_original_evidence',OWN/'evidence.py');sys.path.remove(str(OWN));F=load('_momvol_final_fullmask_reader',G/'fam_final_state_context_v2/context.py');return C,E,F

def collect_only():
 C,E,F=helpers();actual=lifecycle.complete_terminal(OWN,E.doc(H/'SOURCE_OWNER_BINDING.json'));r=C.collect();E.need(r['complete']and r['keys']==489677 and len(r['records'])==525 and not r['waiting']and not r['errors'],'WAIT_ALL64_NATIVE_CHECKS_AND_ORIGINAL12');lifecycle.bind_collection(actual,r);r.update(source_queue_release=E.pin(OWN/'RELEASE.json'),source_queue_terminal=actual['terminal'],source_queue_started=actual['started'],source_queue_dispatch=actual['dispatch'],source_queue_identity=actual['identity'],source_plan=E.pin(OWN/'PLAN.json'));return E.save(H/'COLLECTION.json',r)

def admitted_collection(E):
 c=E.doc(H/'COLLECTION.json');E.need(c['complete']and c['keys']==489677 and len(c['records'])==525 and len(c['reused12']['keys'])==12,'FULL525_PLUS12_CLOSURE');E.need(c['source_queue_release']==E.pin(OWN/'RELEASE.json')and c['source_plan']==E.pin(OWN/'PLAN.json'),'OWN_SOURCE_RELEASE_AND_TERMINAL')
 actual=lifecycle.complete_terminal(OWN,E.doc(H/'SOURCE_OWNER_BINDING.json'));E.need(c['source_queue_terminal']==actual['terminal']and c['source_queue_started']==actual['started']and c['source_queue_dispatch']==actual['dispatch']and c['source_queue_identity']==actual['identity'],'EXACT_ACTUAL_ATTEMPT_TERMINAL_STARTED_PINS');C,_,_=helpers();fresh=C.collect();lifecycle.bind_collection(actual,fresh);E.need(all(c[k]==v for k,v in fresh.items()),'FRESH_ALL_NATIVE_COLLECTION_CLOSURE_DRIFT')
 approval=E.doc(H/'ROOT_OWN_COLLECTION_ADOPTION.json');E.need(approval['status']=='ROOT_ADOPTED_COMPLETE_MOMVOL_OWN_BOUND_COLLECTION_NOT_FACTOR_PASS'and approval['collection']==E.pin(H/'COLLECTION.json'),'ROOT_ACTUAL_COMPLETE_COLLECTION_BINDING')
 for record in c['records']:
  for ref in record['artifacts']:E.checked(ref)
  for native in record['native'].values():
   for k in ['launch','exit']:E.checked(native[k])
 E.reuse12() # Revalidate original12 native/artifacts/version-only mapping, never recompute gate.
 return c

def batches(c,E):
 for record in c['records']:
  # Original record artifact0 PREPARED,1 EXPECTED_READY,2 PRODUCED,3 CHECK.
  pre=E.doc(E.checked(record['artifacts'][0]));ready=E.doc(E.checked(record['artifacts'][1]));made=E.doc(E.checked(record['artifacts'][2]));yield record['bucket'],record['batch'],pre,ready,made,False
 pre=E.doc(FIRST/'PREPARED.json');ready=E.doc(FIRST/'EXPECTED_READY.json');made=E.doc(FIRST/'PRODUCED.json');yield 0,'reused12',pre,ready,made,True

def canonical(r,route,mask,qualification,lineage,axisref):
 state,reason=route
 if state=='REQUIRES_ORIGINAL_NUMERICAL_BRANCH':raise RuntimeError('COMPLETE_POOL_REQUIRES_ORIGINAL_MOMVOL_NUMERIC_PRODUCER_AND_INDEPENDENT_EXPECTED_NOT_IMPLEMENTED_NO_HELD_SUBSTITUTE')
 assert r['source_id']=='OSAP:2026.10:MomVol'and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'and r['origin']=='REAL'and r['value']is r['actual_available_at']is r['actual_published_at']is None
 assert r['reference_membership_changed']is False and r['source_obs24_after_qcut']is True and r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0
 assert r['own_qualification']['state']==1 and r['own_qualification']['known_at']==qualification['known_at']
 if r['state_candidate']=='SOURCE_NULL':assert r['reason']=='ADOPTED_PROJECT_OBSERVED_MONTH_UPPER_LT24'and r['upper_proof']['upper']<24
 out=dict(r);out.pop('state_candidate');out.update(input_project_version=r['project_version'],input_context_version=r['context_version'],input_reason=r['reason'],unit='MOMENTUM_DECILE_INDEX_1_TO10_WHEN_VOLUME_TERCILE3',source_definition=DEFINITION_REF,definition_project_version=DEFINITION['binding']['project_version'],parameters=DEFINITION['binding']['parameters'],variant_key=DEFINITION['binding']['variant_key'],author_ret_null_policy='FILL0_IN_SOURCE_AUTHOR_ONLY',project_return_policy='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL',input_state_candidate=r['state_candidate'],project_version=PV,context_version=CV,state=state,reason=reason,state_source_lineage=lineage,latest_required_at=qualification['known_at'],finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,full_structure_state_only=True,factor_usable=False,full_factor_state_certified=False,formal_credit=0)
 if reason=='INCOMPLETE_FULL_REFERENCE_QUALIFICATION':
  assert mask['unknown']>0
  out['full_reference_pool_evidence']=dict(node=mask['node'],axis=axisref,raster=mask['raster'],row_index=mask['index'],namespace_count=21052,state_counts=mask['state_counts'],unknown=mask['unknown'],qualification_node=mask['qualification_node'],rank_node_labels=['MomVol_Q10_short','MomVol_Q3_meanvol6_min5'])
  out['required_field_dependency_plan']=required(r['month']);out['required_reference_leaf_fields_evaluated']=False;out['state_proof']='SUFFICIENT_CURRENT_FULLMASK_UNKNOWN_NOT_A_FULLPOOL_HISTORICAL_FIELD_AUDIT';out['whole_reference_pool_used']=True
 else:
  assert state=='SOURCE_NULL';out['whole_reference_pool_used']=False;out['state_proof']='SUFFICIENT_ADOPTED_OWN_UPPER_LT24_NO_UNRELATED_POOL_OR_FIELD_REQUIRED'
 out['clock_validation']='INHERITED_ACCEPTED_OWN_CLOCKS_AND_RECHECKED_FULLMASK_MODEL_CLOCK_NOT_RAW_LEAF_REAUDIT';return out

def generated(c,expected,E,F,masks,axis,arrays,axisref):
 seen=set();months=set();buckets=set()
 for bucket,batch,pre,ready,made,reused in batches(c,E):
  bundle_rows=E.rows(pre['inputs']);answers=E.doc(E.checked(ready['expected']))['cases']if expected else E.rows(made['output'])
  for line,(bu,answer)in enumerate(zip(bundle_rows,answers,strict=True)):
   scope=E.doc(E.checked(bu['scope']))
   if expected:r=E.expected_canonical(bu,answer,scope) # Independent original metadata law, no producer classifier.
   elif reused:r=E.canonical(bu['fact'],dict(answer,latest_required_at=answer['latest_input_available_at']),bu) # Original accepted12 mapping only.
   else:r=answer
   k=r['native'],r['month'];E.need(k not in seen and k[0]%64==bucket,'DISJOINT_FULL_KEYS');seen.add(k);months.add(k[1]);buckets.add(bucket);q=F.ownmask(*k,r['signal_available_at'],masks,axis,arrays);assert F.clock(q['known_at'])==F.clock(r['signal_available_at'])and F.clock(r['latest_input_available_at'])<=F.clock(r['signal_available_at'])
   route=expected_route(r['state_candidate'],masks[k[1]]['unknown'])if expected else producer_state(r['state_candidate'],masks[k[1]]['unknown']);lineage=dict(bucket=bucket,batch=batch,line=line,own_candidate=made['output'],independent_expected=ready['expected'],prepared_input=pre['inputs'],old12_reused=reused,new_gate_calls=0);yield canonical(r,route,masks[k[1]],q,lineage,axisref)
 E.need(len(seen)==489677 and len(months)==192 and len(buckets)==64,'FULL489677_192_64')

def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['collect','expected','produce','check']);phase=p.parse_args().phase
 C,E,F=helpers()
 for ref in E.doc(H/'RELEASE.json')['pins']:E.checked(ref)
 if phase=='collect':print(json.dumps(collect_only()));return
 c=admitted_collection(E);masks,pins,axis,arrays=F.fullmasks();axisref=pins[1]
 if phase=='expected':
  E.need(not(H/'PRODUCED.json').exists(),'EXPECTED_BEFORE_PRODUCTION');ref=F.V.write_rows(H/'EXPECTED.jsonl.gz',generated(c,True,E,F,masks,axis,arrays,axisref));E.save(H/'EXPECTED_READY.json',dict(expected=ref,collection=E.pin(H/'COLLECTION.json'),release=E.pin(H/'RELEASE.json'),root_collection_adoption=E.pin(H/'ROOT_OWN_COLLECTION_ADOPTION.json'),mask_pins=pins,effects=False));return
 ready=E.doc(H/'EXPECTED_READY.json');assert ready['collection']==E.pin(H/'COLLECTION.json')and ready['release']==E.pin(H/'RELEASE.json')and ready['mask_pins']==pins and ready['root_collection_adoption']==E.pin(H/'ROOT_OWN_COLLECTION_ADOPTION.json')
 if phase=='produce':
  ref=F.V.write_rows(H/'MOMVOL_STATES.jsonl.gz',generated(c,False,E,F,masks,axis,arrays,axisref));E.save(H/'PRODUCED.json',dict(output=ref,expected_ready=E.pin(H/'EXPECTED_READY.json'),effects=False));return
 made=E.doc(H/'PRODUCED.json');assert made['expected_ready']==E.pin(H/'EXPECTED_READY.json');counts=Counter();seen=set()
 for r,w in zip(E.rows(made['output']),E.rows(ready['expected']),strict=True):assert r==w;k=r['native'],r['month'];assert k not in seen;seen.add(k);counts[r['state']]+=1
 assert len(seen)==489677;E.save(H/'CHECK.json',dict(status='FULL_MOMVOL_CANONICAL_KEYS_STATES_METADATA_CLOCKS_INDEPENDENT_EXPECTED_MATCH',keys=len(seen),counts=dict(counts),output=made['output'],expected=ready['expected'],collection=E.pin(H/'COLLECTION.json'),finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,formal_credit=0,efficacy_authorized=False,effects=False))
if __name__=='__main__':main()
