"""Final state only on proven branches; numerical branch is never hidden."""
from collections import Counter
import argparse,copy
from final_common import *
import oracle

def production_state(own,unknown):
 if own=='SOURCE_NULL':return 'SOURCE_NULL','OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID'
 if own=='HELD':return 'HELD','OWN_REQUIRED_STRICT_INDEX_EVIDENCE_UNKNOWN'
 need(own=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH','UNKNOWN_INPUT_STATE')
 if unknown>0:return 'HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION'
 raise RuntimeError('COMPLETE_REFERENCE_REQUIRES_ORIGINAL_MOMREV_NUMERICAL_BRANCH')

def canonical(r,state,reason,mask,axis,arrays,axisref,lineage):
 n,m=r['native'],r['month'];need(r['source_id']==SOURCE and r['source_version']==SV and r['project_version']==INPUT_PV and r['context_version']=='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2','EXACT_ORIGINAL_SOURCE_VERSION')
 need(r['origin']=='REAL'and r['actual_available_at']is r['actual_published_at']is r['value']is None,'REAL_NULL_VALUE_AND_ACTUAL_CLOCK')
 own=F.ownmask(n,m,r['signal_available_at'],mask,axis,arrays);need(own==r['own_qualification'],'ACTUAL_FULLMASK_OWN_IDENTITY')
 need(F.clock(r['latest_input_available_at'])==F.clock(own['known_at'])==F.clock(r['signal_available_at']),'INHERITED_OWN_CLOCK')
 need(r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0,'NO_MATH_OR_ZERO_FILL')
 incoming=r['state_candidate']
 if incoming=='SOURCE_NULL':
  need(len(r['necessary_own_index_dependencies'])==1 and r['witness_lag']in LAGS and r['endpoint_states'][LAGS.index(r['witness_lag'])]=='KNOWN_DOMAIN_INVALID','SUFFICIENT_OWN_NULL_WITNESS')
 if incoming=='HELD':need('KNOWN_DOMAIN_INVALID'not in r['endpoint_states']and any(v!='VALID'for v in r['endpoint_states']),'OWN_UNKNOWN_NOT_MASKED_NULL')
 if incoming=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH':need(r['endpoint_states']==['VALID']*31,'COMPLETE_OWN_CHAIN_BEFORE_POOL')
 result=dict(r);result.pop('state_candidate');result.update(state=state,reason=reason,input_state_candidate=incoming,input_project_version=INPUT_PV,input_context_version=r['context_version'],project_version=PV,context_version=CV,scope_version=SCOPE_VERSION,state_source_lineage=lineage,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,factor_usable=False,full_factor_state_certified=False,full_structure_state_only=True,formal_credit=0,reference_pool_confirmed=False,clock_validation=r['clock_validation']+';FINAL_FULLMASK_OWN_LOOKUP_RECHECKED_NOT_RAW_CLOCK_RECOMPUTATION')
 if reason=='INCOMPLETE_FULL_REFERENCE_QUALIFICATION':
  p=mask[m];need(p['unknown']>0,'FULL_POOL_UNKNOWN_REQUIRED')
  result['full_reference_pool_evidence']=dict(node=p['node'],namespace_count=21052,axis=axisref,raster=p['raster'],row_index=p['index'],state_counts=p['state_counts'],unknown=p['unknown'],qualification_node=p['qualification_node'])
  result['whole_reference_pool_used']=True
 else:
  need('full_reference_pool_evidence'not in result,'UNRELATED_POOL_MUST_NOT_AFFECT_OWN_NULL_OR_OWN_UNKNOWN')
  result['whole_reference_pool_used']=False
 return result

def generated(collection,expected,masks,axis,arrays,axisref):
 seen=set();counts=Counter()
 for rec in collection['records']:
  ref=rec['expected']if expected else rec['candidate'];local=0
  for line,r in enumerate(rows(ref)):
   k=r['native'],r['month'];need(k not in seen and k[0]%64==rec['bucket'],'EXACT_DISJOINT_FULL_KEYS');seen.add(k);local+=1
   answer=oracle.final_expected(r['state_candidate'],masks[k[1]]['unknown'])if expected else production_state(r['state_candidate'],masks[k[1]]['unknown'])
   lineage=dict(bucket=rec['bucket'],batch=rec['batch'],line=line,independent_expected=rec['expected'],own_candidate=rec['candidate'],prepared_input=rec['inputs'])
   final=canonical(r,*answer,masks,axis,arrays,axisref,lineage);counts[final['state']]+=1;yield final
  need(local==rec['keys'],'EXACT_BATCH_KEYS')
 need(len(seen)==489677,'FULL489677_KEYS')

def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['expected','produce','check']);a=p.parse_args();verify();coll=collection();masks,mp,axis,arrays=F.fullmasks();axisref=mp[1];need(axisref['path'].endswith('/axis.npz'),'FULL_NAMESPACE_AXIS_PIN')
 if a.phase=='expected':
  need(not(H/'PRODUCED.json').exists(),'EXPECTED_MUST_PRECEDE_PRODUCTION')
  ref=stream(H/'EXPECTED.jsonl.gz',generated(coll,True,masks,axis,arrays,axisref));save(H/'EXPECTED_READY.json',dict(expected=ref,collection=pin(H/'COLLECTION.json'),release=pin(H/'RELEASE.json'),mask_pins=mp,expected_source='ONLY_FROZEN_INDEPENDENT_EXPECTED_ROWS;CANDIDATE_BYTES_HASHED_NOT_DECODED_AS_ANSWERS',finite_arithmetic_cases=0,formal_credit=0));return
 ready=doc(H/'EXPECTED_READY.json');need(ready['collection']==pin(H/'COLLECTION.json')and ready['release']==pin(H/'RELEASE.json')and ready['mask_pins']==mp,'FROZEN_EXPECTATION_SOURCE_BINDING')
 if a.phase=='produce':
  ref=stream(H/'MOMREV_STATES.jsonl.gz',generated(coll,False,masks,axis,arrays,axisref));save(H/'PRODUCED.json',dict(output=ref,expected_ready=pin(H/'EXPECTED_READY.json'),formal_credit=0));return
 made=doc(H/'PRODUCED.json');need(made['expected_ready']==pin(H/'EXPECTED_READY.json'),'PRODUCTION_EXPECTATION_BINDING');counts=Counter();seen=set();months=set();buckets=set()
 for r,w in zip(rows(made['output']),rows(ready['expected']),strict=True):
  need(r==w,'FULL_CANONICAL_STATE_METADATA_EXPECTED_MISMATCH');k=r['native'],r['month'];need(k not in seen,'DUPLICATE_FULL_KEY');seen.add(k);months.add(k[1]);buckets.add(k[0]%64);counts[r['state']]+=1
 need(len(seen)==489677 and len(months)==192 and len(buckets)==64,'FULL_HISTORICAL_SCOPE')
 save(H/'CHECK.json',dict(status='FULL_MOMREV_CANONICAL_KEYS_STATES_CLOCK_METADATA_FROZEN_EXPECTED_MATCH',keys=len(seen),months=192,buckets=64,counts=dict(counts),output=made['output'],expected=ready['expected'],collection=pin(H/'COLLECTION.json'),finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,accepted_usable_factor_definitions=0,raw_source_samples_newly_recomputed=0,formal_credit=0,efficacy_authorized=False))
if __name__=='__main__':main()
