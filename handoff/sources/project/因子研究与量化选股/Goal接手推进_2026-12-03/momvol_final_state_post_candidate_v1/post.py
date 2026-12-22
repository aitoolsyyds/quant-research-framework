"""MomVol parameter bridge over existing atomic state writer. No automatic post CLI."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momvol_final_state_context_candidate_v2';X=G/'momvol_final_state_finish_v2';R=G/'momvol_root_readback_execution_v1';OWN=G/'momvol_own_bound_full_v1';SOURCE=G/'momrev_final_state_post_v1/post.py'
s=importlib.util.spec_from_file_location('_momvol_original_state_post_bridge',SOURCE);base=importlib.util.module_from_spec(s);s.loader.exec_module(base)
need,pin,doc,Audit,S,L=base.need,base.pin,base.doc,base.Audit,base.S,base.L
AXIS='OTHER39_MomVol_formal_state_axis_current';EVENT='OTHER39_MOMVOL_FROZEN489677_CANONICAL_STATE_ACCEPTED_V1';TASK='momvol.final.state.full489677';TOTAL=489677
RETURN_POLICY='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL'
def metric(record):
 return dict(accepted_keys=TOTAL,planned_keys=TOTAL,percent=None,percent_status='WITHHELD_PENDING_CHNR_QUALIFICATION_CUTOVER_REVIEW',accepted_months=192,planned_months=192,accepted_buckets=64,planned_buckets=64,source_definitions=1,output_components=1,accepted_usable_factor_definitions=0,finite_arithmetic_sample_cases=0,all_keys_independent_arithmetic=False,states=record['states'],accepted_task=record,validation='FULL_CANONICAL_KEYS_STATES_CLOCK_METADATA_AND_FROZEN_EXPECTED_PLUS_INHERITED_OWN_SOURCE_QA',source_own_qa_inherited=True,new_raw_source_numeric_samples=0,new_finite_factor_numeric_samples=0,reference_pool_unresolved=True,project_return_policy=RETURN_POLICY,project_return_policy_adopted=True,return_zero_fill_calls=0,author_fill0_policy_adopted=False,return_policy_unresolved=False,frozen_489677_state_axis_complete=True,full_state_axis_complete=False,current_expanded_qualification_axis_complete=False,denominator_source_plan=record['denominator_source_plan'],CHNR_qualification_pending=True,CHNR_formal_cutover=False,strict_historical_PIT=False,factor_usable=False,efficacy_authorized=False,effects=False)

def changes(ctl,state,records):
 # Reuse exact original event/axis reconciliation/idempotence mutation code.
 progress=json.loads(state['raw'][L.PROGRESS]);counts=records[0]['states']if records else progress.get(AXIS,{}).get('states',{})
 need(set(counts)<=set(['SOURCE_NULL','HELD'])and(not counts or sum(counts.values())==TOTAL),'MOMVOL_STATE_ONLY_COUNTS_NO_FINITE')
 fn=FunctionType(base.changes.__code__,dict(base.changes.__globals__,AXIS=AXIS,EVENT=EVENT,TASK=TASK,TOTAL=TOTAL,COUNTS=counts,metric=metric),base.changes.__name__,base.changes.__defaults__,base.changes.__closure__)
 return fn(ctl,state,records)

def collect():
 a=Audit();a.closure(doc(H/'RELEASE.json'));binding=H/'ROOT_BINDING.json'
 if not binding.exists():return None
 b=doc(binding);need(Path(b['root']['path'])==X/'ROOT_FINAL_STATE_ACCEPTANCE.json','EXACT_NEW_FINAL_ROOT_PATH');root=doc(a.checked(b['root']));need(root==b['root_document'],'ROOT_FINAL_DOCUMENT_DRIFT');a.closure(root)
 need(root['status']=='ROOT_MOMVOL_FROZEN489677_CANONICAL_STATE_ADOPTED_NOT_USABLE_FACTOR'and(root['keys'],root['months'],root['buckets'])==(TOTAL,192,64),'REAL_FINAL_ROOT_SCOPE_NOT_OWN_ONLY')
 need(root['full_key_state_and_canonical_metadata_comparisons']==root['own_qualification_rows_checked']==TOTAL and root['finite_arithmetic_cases']==root['accepted_usable_factor_definitions']==root['new_raw_source_numeric_samples']==0 and root['all_keys_independent_arithmetic']is False,'HONEST_FULL_STATE_NOT_NEW_FINITE_ARITHMETIC')
 need(root['own_source_qa_inherited']is True and root['full_reference_pool_confirmed']is False and root['reference_unknown_months']==192 and root['strict_historical_PIT']is False and root['project_return_policy']==RETURN_POLICY and root['return_zero_fill_calls']==0 and root['author_fill0_policy_adopted']is False and root['efficacy_authorized']is False,'INHERITED_QA_REFERENCE_AND_RETURN_BOUNDARIES')
 need(root['denominator_source_plan']==pin(OWN/'PLAN.json')and root['CHNR_formal_cutover']is False and root['CHNR_qualification_pending']is True,'OLD_FROZEN_AXIS_ONLY_NO_DENOMINATOR_SWITCH')
 for release in[C/'RELEASE.json',X/'RELEASE.json']:a.closure(doc(release))
 for phase in['collect','expected','produce','check']:
  ep=C/'native'/TASK/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');e,l=doc(ep),doc(lp);need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ORIGINAL_REAL_PHASE_WAIT_IDENTITY_BUDGET');need(l['argv'][-3:]==[str(C/'recover.py'),phase,TASK]and root['native_exits'][phase]==pin(ep)and root['native_launches'][phase]==pin(lp),'ORIGINAL_REAL_PHASE_ARGV_PINS')
 need(doc(C/'TERMINAL.json')['status']=='FULL489677_MOMVOL_CANONICAL_STATE_NATIVE0_WAIT_ROOT_NO_POST'and doc(X/'TERMINAL.json')['status']=='ORIGINAL_MOMVOL_FINAL_STATE_PHASES_NATIVE0_AND_EVIDENCE_CLOSED_NOT_FORMAL_POST','REAL_FINAL_TERMINALS')
 check,made,ready=doc(C/'CHECK.json'),doc(C/'PRODUCED.json'),doc(C/'EXPECTED_READY.json');counts=check['counts'];need(sum(counts.values())==TOTAL and set(counts)<=set(['SOURCE_NULL','HELD'])and root['counts']==counts,'EXACT_ROOT_FINAL_STATE_COUNTS_NOT_PREDICTED')
 need(check['status']=='FULL_MOMVOL_CANONICAL_KEYS_STATES_METADATA_CLOCKS_INDEPENDENT_EXPECTED_MATCH'and check['keys']==TOTAL and check['finite_arithmetic_cases']==check['formal_credit']==0 and check['all_keys_independent_arithmetic']is False and check['efficacy_authorized']is False,'EXACT_FINAL_NATIVE_CHECK')
 for name in['CHECK.json','PRODUCED.json','EXPECTED_READY.json','COLLECTION.json','ROOT_OWN_COLLECTION_ADOPTION.json']:a.closure(doc(C/name))
 need(root['check']==pin(C/'CHECK.json')and root['produced']==pin(C/'PRODUCED.json')and root['expected_ready']==pin(C/'EXPECTED_READY.json')and root['collection']==pin(C/'COLLECTION.json')and root['output']==check['output']==made['output']and root['expected']==check['expected']==ready['expected']and made['expected_ready']==pin(C/'EXPECTED_READY.json'),'REAL_FINAL_CHAIN')
 # Same original workflow requires a new actual ROOT full-readback native proof.
 rp=R/'native/momvol.root.readback.full489677/check.exit.json';lp=rp.with_name('check.launch.json');e,l=doc(rp),doc(lp);need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_NEW_ROOT_READBACK_WAIT_BUDGET');need(l['argv'][-3:]==[str(R/'recover.py'),'check','momvol.root.readback.full489677']and root['readback_exit']==pin(rp)and root['readback_launch']==pin(lp),'EXACT_NEW_READBACK_PINS');a.checked(root['controller_readback_source'])
 return dict(task=TASK,evidence=b['root'],binding=pin(binding),check=pin(C/'CHECK.json'),output=made['output'],states=counts,keys=TOTAL,denominator_source_plan=root['denominator_source_plan'])

# Reuse the original plan + shared lock/recover/three-ledger atomic transaction
# code, changing only collect/changes/metric parameter functions and plan label.
def plan():
 f=FunctionType(base.plan.__code__,dict(base.plan.__globals__,collect=collect,changes=changes),base.plan.__name__,base.plan.__defaults__,base.plan.__closure__);r=f();r['status']='READONLY_MOMVOL_FROZEN_STATE_AXIS_POST_PLAN';return r
post_for_controller=FunctionType(base.post_for_controller.__code__,dict(base.post_for_controller.__globals__,collect=collect,changes=changes,AXIS=AXIS),base.post_for_controller.__name__,base.post_for_controller.__defaults__,base.post_for_controller.__closure__)
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'READONLY_PLAN_ONLY_NO_AUTOMATIC_POST');r=plan();(H/'PLAN_RESULT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r,ensure_ascii=False))
