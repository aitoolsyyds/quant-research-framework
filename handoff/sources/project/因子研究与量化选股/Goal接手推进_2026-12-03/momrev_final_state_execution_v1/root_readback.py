"""Controller readback: real native phases, every final key and raw own mask."""
from pathlib import Path
from collections import Counter
import json,gzip,sys
H=Path(__file__).resolve().parent;C=H.parent/'momrev_final_state_context_v1';sys.path.insert(0,str(C))
from final_common import *
H=Path(__file__).resolve().parent;C=H.parent/'momrev_final_state_context_v1'
def main():
 verify()
 for code_pin in doc(H/'RELEASE.json')['pins']:checked(code_pin)
 need(doc(H/'TERMINAL.json')['status']=='FULL489677_MOMREV_CANONICAL_STATE_PHASES_NATIVE0_PENDING_ROOT_ADOPTION','COMPLETE_EXECUTION_TERMINAL')
 phases={};launches={};task='momrev.final.state.full489677'
 for phase in ['collect','expected','produce','check']:
  ep=H/'native'/task/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');e,l=doc(ep),doc(lp)
  need(e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity'],'ACTUAL_NATIVE_PHASE_PID_WAIT')
  need(l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and l['argv'][-3:]==[str(H/'recover.py'),phase,task],'EXACT_NATIVE_LIMIT_AND_ENTRY');phases[phase]=pin(ep);launches[phase]=pin(lp)
 ready=doc(C/'EXPECTED_READY.json');made=doc(C/'PRODUCED.json');check=doc(C/'CHECK.json');coll=collection()
 need(coll['counts'].get('HELD',0)==0,'THIS_COLLECTION_HAS_NO_OWN_UNKNOWN_BRANCH');need(ready['release']==pin(C/'RELEASE.json')and made['expected_ready']==pin(C/'EXPECTED_READY.json')and check['collection']==ready['collection']==pin(C/'COLLECTION.json'),'FROZEN_FULL_SOURCE_CHAIN')
 need(check['output']==made['output']and check['expected']==ready['expected'],'FULL_EXPECTATION_OUTPUT_CHAIN')
 masks,mp,axis,arrays=F.fullmasks();need(mp==ready['mask_pins']and len(axis)==21052 and len(masks)==192,'ACTUAL_FULL_REFERENCE_AXIS');counts=Counter();reasons=Counter();seen=set();months=set();buckets=set();unknowns={}
 def original_rows():
  for rec in coll['records']:
   for line,source in enumerate(rows(rec['expected'])):yield source,dict(bucket=rec['bucket'],batch=rec['batch'],line=line,independent_expected=rec['expected'],own_candidate=rec['candidate'],prepared_input=rec['inputs'])
 for r,w,(source,lineage) in zip(rows(made['output']),rows(ready['expected']),original_rows(),strict=True):
  need(r==w,'FULL_FINAL_KEY_STATE_METADATA_COMPARISON');n,m=r['native'],r['month'];key=n,m;need(key not in seen,'UNIQUE_FINAL_KEY');seen.add(key);months.add(m);buckets.add(n%64)
  need(r['source_id']==SOURCE and r['source_version']==SV and r['project_version']==PV and r['context_version']==CV and r['scope_version']==SCOPE_VERSION,'EXACT_HISTORICAL_VERSION')
  need(r['origin']=='REAL'and r['period']==m.replace('-','')and r['component']=='value'and len(r['snapshot_id'])==64,'CANONICAL_KEY_ORIGIN')
  need(r['value']is r['actual_available_at']is r['actual_published_at']is None and r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0,'NULL_NOT_ZERO_NO_UNAUTHORIZED_MATH')
  need(not r['factor_usable']and not r['all_keys_independent_arithmetic']and not r['full_factor_state_certified']and r['finite_arithmetic_cases']==0 and r['raw_kind']=='float64'and r['input_project_version']==INPUT_PV and r['input_context_version']=='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2','HONEST_STATE_ONLY_BOUNDARY')
  need((n,m)==(source['native'],source['month'])and r['input_state_candidate']==source['state_candidate']and r['state_source_lineage']==lineage,'ACTUAL_FROZEN_INDEPENDENT_SOURCE_LINEAGE')
  for name in ['snapshot_id','source_fact','source_inputs','input_ready','necessary_own_index_dependencies','endpoint_states','witness_lag']:need(r[name]==source[name],'ORIGINAL_SOURCE_FIELD:'+name)
  own=F.ownmask(n,m,r['signal_available_at'],masks,axis,arrays);need(own==r['own_qualification']and F.clock(r['latest_input_available_at'])==F.clock(own['known_at'])==F.clock(r['signal_available_at']),'RAW_OWN_RASTER_AND_CLOCK')
  for dep in r['necessary_own_index_dependencies']:need(F.clock(dep['event_ready_at'])<=F.clock(r['signal_available_at']),'NECESSARY_OWN_CLOCK')
  if m not in unknowns:unknowns[m]=int((arrays[m]==2).sum())
  unknown=unknowns[m];need(unknown==masks[m]['unknown']and unknown>0,'ACTUAL_FULL_REFERENCE_UNKNOWN')
  if r['state']=='SOURCE_NULL':
   need(len(r['necessary_own_index_dependencies'])==1 and r['witness_lag']in LAGS and r['endpoint_states'][LAGS.index(r['witness_lag'])]=='KNOWN_DOMAIN_INVALID'and not r['whole_reference_pool_used']and 'full_reference_pool_evidence'not in r,'SUFFICIENT_OWN_NULL_NO_IRRELEVANT_POOL')
  else:
   need(r['state']=='HELD'and r['whole_reference_pool_used']and r['input_state_candidate']=='PENDING_REFERENCE_AND_NUMERICAL_BRANCH','EXPECTED_FULL_POOL_HELD_BRANCH')
   pool=r['full_reference_pool_evidence'];ref=masks[m];need(pool==dict(node=ref['node'],namespace_count=21052,axis=mp[1],raster=ref['raster'],row_index=ref['index'],state_counts={str(k):v for k,v in ref['state_counts'].items()},unknown=unknown,qualification_node=ref['qualification_node']),'COMPLETE_POOL_EVIDENCE_NOT_SUBPOOL')
  counts[r['state']]+=1;reasons[r['reason']]+=1
 need(len(seen)==489677 and len(months)==192 and len(buckets)==64 and dict(counts)==check['counts']==dict(SOURCE_NULL=97072,HELD=392605),'EXACT_FULL_HISTORY_STATE_COVERAGE')
 result=dict(status='ROOT_MOMREV_CANONICAL_FULL_HISTORY_STATE_ADOPTED_NOT_USABLE_FACTOR',keys=489677,months=192,buckets=64,counts=dict(counts),reasons=dict(reasons),full_key_state_and_canonical_metadata_comparisons=489677,own_qualification_rows_checked=489677,check=pin(C/'CHECK.json'),produced=pin(C/'PRODUCED.json'),expected_ready=pin(C/'EXPECTED_READY.json'),collection=pin(C/'COLLECTION.json'),code_release=pin(C/'RELEASE.json'),execution_release=pin(H/'RELEASE.json'),controller_readback_source=pin(Path(__file__).resolve()),native_exits=phases,native_launches=launches,output=made['output'],expected=ready['expected'],accepted_usable_factor_definitions=0,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,new_raw_source_numeric_samples=0,full_reference_pool_confirmed=False,reference_unknown_months=192,reference_unknown_min=min(unknowns.values()),reference_unknown_max=max(unknowns.values()),strict_historical_PIT=False,reference_axis_security_count=21052,efficacy_authorized=False,formal_posted=False)
 save(H/'ROOT_ACCEPTANCE.json',result);print(json.dumps({k:result[k]for k in ['status','keys','counts','months','buckets']},ensure_ascii=False))
if __name__=='__main__':main()
