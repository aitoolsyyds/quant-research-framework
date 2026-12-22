"""MomRev final STATE axis; reuse original single-event atomic transaction."""
from pathlib import Path
from types import FunctionType
import importlib.util,ast,json,sys
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momrev_final_state_context_v1';X=G/'momrev_final_state_execution_v1';R=G/'momrev_root_readback_execution_v1';SOURCE=G/'fam_final_state_post_v2/post.py'
s=importlib.util.spec_from_file_location('_original_single_state_axis_writer',SOURCE);base=importlib.util.module_from_spec(s);s.loader.exec_module(base)
need,pin,doc,Audit,S,L=base.need,base.pin,base.doc,base.Audit,base.S,base.L
AXIS='OTHER39_MomRev_formal_state_axis_current';EVENT='OTHER39_MOMREV_FULL489677_CANONICAL_STATE_ACCEPTED_V1';TASK='momrev.final.state.full489677';TOTAL=489677;COUNTS=dict(SOURCE_NULL=97072,HELD=392605)
def metric(record):
 return dict(accepted_keys=TOTAL,planned_keys=TOTAL,percent=100.0,accepted_months=192,planned_months=192,accepted_buckets=64,planned_buckets=64,source_definitions=1,output_components=1,accepted_usable_factor_definitions=0,finite_arithmetic_sample_cases=0,all_keys_independent_arithmetic=False,states=COUNTS,accepted_task=record,validation='FULL_FINAL_KEYS_STATES_CLOCK_METADATA_AND_ORIGINAL_FROZEN_EXPECTATION_LINEAGE',new_raw_source_numeric_samples=0,reference_pool_unresolved=True,full_state_axis_complete=True,strict_historical_PIT=False,factor_usable=False,efficacy_authorized=False,effects=False)
# Original event/axis reconciliation, duplicates, idempotence and three-ledger
# mutation code stays exact except no unrelated FAM return-policy issue is added.
raw=SOURCE.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='changes');code=ast.get_source_segment(raw,node);need(code.count('return_policy_unresolved=True')==1,'EXACT_UNRELATED_RETURN_POLICY_FIELD');code=code.replace('return_policy_unresolved=True','return_policy_unresolved=False');ns=dict(vars(base),AXIS=AXIS,EVENT=EVENT,TASK=TASK,TOTAL=TOTAL,COUNTS=COUNTS,metric=metric);exec(compile(code,str(SOURCE)+':MomRev_axis_contract_only','exec'),ns);changes=ns['changes']
def collect():
 a=Audit();a.closure(doc(H/'RELEASE.json'));binding=H/'ROOT_BINDING.json'
 if not binding.exists():return None
 b=doc(binding);root=doc(a.checked(b['root']));need(root==b['root_document']and Path(b['root']['path'])==X/'ROOT_ACCEPTANCE.json','EXACT_REAL_ROOT_BINDING');a.closure(root)
 need(root['status']=='ROOT_MOMREV_CANONICAL_FULL_HISTORY_STATE_ADOPTED_NOT_USABLE_FACTOR'and(root['keys'],root['months'],root['buckets'])==(TOTAL,192,64)and root['counts']==COUNTS,'FULL_CANONICAL_STATE_ROOT')
 need(root['full_key_state_and_canonical_metadata_comparisons']==root['own_qualification_rows_checked']==TOTAL and root['finite_arithmetic_cases']==root['accepted_usable_factor_definitions']==root['new_raw_source_numeric_samples']==0 and root['all_keys_independent_arithmetic']is False,'HONEST_STATE_VALIDATION_COVERAGE')
 need(root['full_reference_pool_confirmed']is False and root['reference_unknown_months']==192 and root['strict_historical_PIT']is False and root['efficacy_authorized']is False,'UNRESOLVED_REFERENCE_SCOPE')
 for release in [C/'RELEASE.json',X/'RELEASE.json',R/'RELEASE.json']:a.closure(doc(release))
 for phase in ['collect','expected','produce','check']:
  ep=X/'native'/TASK/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');e,l=doc(ep),doc(lp);need(e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ORIGINAL_PHASE_IDENTITY_WAIT_BUDGET')
  need(l['argv'][-3:]==[str(X/'recover.py'),phase,TASK]and root['native_exits'][phase]==pin(ep)and root['native_launches'][phase]==pin(lp),'ORIGINAL_PHASE_ARGV_PIN')
 rp=R/'native/momrev.root.readback.full489677/check.exit.json';lp=rp.with_name('check.launch.json');e,l=doc(rp),doc(lp)
 need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_ROOT_READBACK_WAIT_AND_IDENTITY');need(l['argv'][-3:]==[str(R/'recover.py'),'check','momrev.root.readback.full489677'],'EXACT_ROOT_READBACK_ENTRY');a.checked(b['readback_exit']);a.checked(b['readback_launch']);need(b['readback_exit']==pin(rp)and b['readback_launch']==pin(lp),'ROOT_READBACK_PIN_BINDING')
 need(doc(R/'TERMINAL.json')['status']=='ROOT_MOMREV_READBACK_NATIVE0_PENDING_PUBLICATION'and doc(X/'TERMINAL.json')['status']=='FULL489677_MOMREV_CANONICAL_STATE_PHASES_NATIVE0_PENDING_ROOT_ADOPTION','REAL_TERMINAL_CHAIN')
 check,made,ready=doc(C/'CHECK.json'),doc(C/'PRODUCED.json'),doc(C/'EXPECTED_READY.json')
 need(check['status']=='FULL_MOMREV_CANONICAL_KEYS_STATES_CLOCK_METADATA_FROZEN_EXPECTED_MATCH'and check['keys']==TOTAL and check['counts']==COUNTS and check['finite_arithmetic_cases']==check['accepted_usable_factor_definitions']==check['raw_source_samples_newly_recomputed']==0,'EXACT_FINAL_CHECK_AND_SAMPLE_BOUNDARY')
 for name in ['CHECK.json','PRODUCED.json','EXPECTED_READY.json','COLLECTION.json']:a.closure(doc(C/name))
 need(root['check']==pin(C/'CHECK.json')and root['produced']==pin(C/'PRODUCED.json')and root['expected_ready']==pin(C/'EXPECTED_READY.json')and root['collection']==pin(C/'COLLECTION.json')and root['output']==check['output']==made['output']and root['expected']==check['expected']==ready['expected']and made['expected_ready']==pin(C/'EXPECTED_READY.json'),'EXACT_SOURCE_AND_EXPECTATION_CHAIN')
 need(root['controller_readback_source']==pin(X/'root_readback.py'),'EXACT_CONTROLLER_SOURCE')
 return dict(task=TASK,evidence=b['root'],binding=pin(binding),check=pin(C/'CHECK.json'),output=made['output'],states=COUNTS,keys=TOTAL)
def plan():
 r=collect();before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[r]if r else[])
 if added:need(changes(S.CTL,{'raw':after},[r])==([],{}),'IDEMPOTENT_REPLAY')
 return dict(status='READONLY_MOMREV_STATE_POST_PLAN',waiting_root_binding=r is None,eligible=added,record=r,official_write=False)
def post_for_controller():
 with L.writer(S.WORK):
  recovered=L.recover(S.CTL,S.WORK);r=collect();need(r is not None,'ROOT_BINDING_REQUIRED');before=S.snapshot(S.CTL);tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});added=tx(S.CTL,S.WORK,before,[r],before_replace=lambda _:None);after=S.snapshot(S.CTL);need(after['raw'][L.INDEX]==before['raw'][L.INDEX]and changes(S.CTL,after,[r])==([],{}),'FISCAL_INDEX_OR_REPLAY_DRIFT')
  return dict(added=added,recovered=recovered or[],axis=json.loads(after['raw'][L.PROGRESS])[AXIS],fiscal_index_unchanged=True,goal_complete=False)
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'READONLY_PLAN_CLI_ONLY');x=plan();(H/'PLAN_RESULT.json').write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');print(json.dumps(x,ensure_ascii=False))
