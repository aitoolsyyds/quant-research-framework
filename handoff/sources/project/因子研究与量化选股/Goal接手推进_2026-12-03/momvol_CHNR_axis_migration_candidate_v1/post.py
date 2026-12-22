"""Single existing axis version migration via original shared lock/recover/commit; plan-only CLI."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,json
H=Path(__file__).resolve().parent;G=H.parent;C=G/'momvol_CHNR_fullstate_candidate_v2';R=G/'momvol_CHNR_full_readback_v1'
s=importlib.util.spec_from_file_location('_momvol_original_post_contract',G/'momvol_final_state_post_candidate_v1/post.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O)
S,L,AXIS=O.S,O.L,O.AXIS;pin,need=O.pin,O.need
def doc(ref):return O.doc(O.Audit().checked(ref)if isinstance(ref,dict)else ref)
EVENT='OTHER39_MOMVOL_AXIS_VERSION_CHNR_V4_489869_STATE_MIGRATED_V1';TASK='momvol.final.state.CHNRv4.full489869';VERSION='MOMVOL_ISOLATED_CHNR_QUALIFICATION_V4_STATE489869_V2';COUNTS={'HELD':425946,'SOURCE_NULL':63923}
def collect():
 a=O.Audit()
 if(H/'RELEASE.json').exists():a.closure(doc(H/'RELEASE.json'))
 rootref=pin(R/'ROOT_FULL_STATE_ACCEPTANCE.json');root=doc(rootref);need(root['status']=='ROOT_CHNR_MOMVOL_ISOLATED_FULL489869_STATE_ADOPTED_WAIT_FORMAL_MIGRATION'and root['keys']==489869 and root['states']==COUNTS and root['global_qualification_deployed']is False,'EXACT_ROOT_ISOLATED_FULL_AXIS_ADOPTION')
 for d in [C,R]:a.closure(doc(d/'RELEASE.json'))
 for d,phases,task in [(C,['prepare','expected','produce','check'],'momvol.CHNR.full489869'),(R,['check'],'momvol.CHNR.full489869.readback')]:
  for p in phases:
   native=d/'native'/task;e,l=doc(native/(p+'.exit.json')),doc(native/(p+'.launch.json'));need(type(e['native_exit'])is int and e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_NATIVE_WAIT_AND_BUDGET');need(l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(d/'recover.py'),p,task],'EXACT_NATIVE_ENTRY')
 check,read=doc(C/'CHECK.json'),doc(R/'READBACK.json');need(check['keys']==read['keys']==489869 and check['counts']==read['counts']==COUNTS and check['old_counts']==read['old_counts']=={'HELD':425754,'SOURCE_NULL':63923}and check['new_counts']==read['new_counts']=={'HELD':192},'EXACT_OLD_NEW_DISJOINT_STATE_COVERAGE')
 need(check['output']==read['output']==doc(C/'PRODUCED.json')['output']and check['expected']==doc(C/'EXPECTED_READY.json')['output'],'OUTPUT_EXPECTED_READBACK_CHAIN');need(check['finite_arithmetic_cases']==check['usable_factors']==read['finite_arithmetic_cases']==0 and check['full_reference_pool_confirmed']is False and read['qualification_globally_deployed']is False,'STATE_ONLY_NOT_USABLE_OR_GLOBAL_CUTOVER')
 prior=O.collect();need(prior is not None and prior['keys']==489677,'EXACT_OLD_ACCEPTED_ROOT_RECORD')
 return dict(task=TASK,evidence=rootref,keys=489869,states=COUNTS,axis_version=VERSION,output=check['output'],expected=check['expected'],readback=pin(R/'READBACK.json'),prior_record=prior,qualification_scope='MOMVOL_AXIS_ONLY_ISOLATED_V4',global_qualification_deployed=False)

def metric(r,oldmetric):
 return dict(accepted_keys=489869,planned_keys=489869,percent=100.0,percent_meaning='COMPLETE_STATE_COVERAGE_OF_THIS_ISOLATED_AXIS_VERSION_ONLY',accepted_months=192,planned_months=192,accepted_buckets=64,planned_buckets=64,source_definitions=1,output_components=1,axis_version=VERSION,states=COUNTS,accepted_task=r,prior_axis_version_preserved=dict(metric=oldmetric,record=r['prior_record'],historical_event=O.EVENT),accepted_usable_factor_definitions=0,finite_arithmetic_sample_cases=0,all_keys_independent_arithmetic=False,reference_pool_unresolved=True,full_reference_pool_confirmed=False,strict_historical_PIT=False,factor_usable=False,efficacy_authorized=False,full_state_axis_complete=True,current_expanded_qualification_axis_complete=True,qualification_scope='MOMVOL_AXIS_ONLY_ISOLATED_V4',qualification_globally_deployed=False,CHNR_axis_cutover=True,global_qualification_cutover_pending=True,project_return_policy=O.RETURN_POLICY,return_zero_fill_calls=0,author_fill0_policy_adopted=False,effects=False)

def changes(ctl,state,records):
 need(len(records)<=1,'ONE_AXIS_MIGRATION');raw=state['raw'];progress=json.loads(raw[L.PROGRESS]);events=[json.loads(x)for x in raw[L.EVENTS].splitlines()];old=[e for e in events if e.get('event')==O.EVENT];new=[e for e in events if e.get('event')==EVENT];need(len(old)==1 and len(new)<=1,'EXACT_OLD_EVENT_AND_SINGLE_MIGRATION');need(old[0]['task']==O.TASK and old[0]['record']['keys']==489677,'EXACT_LEGACY_TASK');prior=progress[AXIS];legacy=O.metric(old[0]['record']);need(all(e.get('event')==EVENT for e in events if e.get('task')==TASK or TASK in e.get('slots',[])),'MIGRATION_TASK_COLLISION')
 if new:
  need(new[0]['record']['prior_record']==old[0]['record']and prior==metric(new[0]['record'],legacy),'MIGRATED_AXIS_RECONCILIATION')
  if records:need(records[0]==new[0]['record'],'MIGRATION_EVIDENCE_DRIFT')
  return [],{}
 need(prior==legacy,'OLD_AXIS_OR_EVIDENCE_DRIFT')
 if not records:return [],{}
 r=records[0];need(r['task']==TASK and r['keys']==489869 and r['states']==COUNTS and r['prior_record']==old[0]['record']and r['axis_version']==VERSION and r['qualification_scope']=='MOMVOL_AXIS_ONLY_ISOLATED_V4'and r['global_qualification_deployed']is False and r['evidence']==pin(R/'ROOT_FULL_STATE_ACCEPTANCE.json')and r['output']==doc(C/'CHECK.json')['output'],'EXACT_MIGRATION_RECORD');progress[AXIS]=metric(r,legacy)
 event=dict(event=EVENT,at=L.now(),task=TASK,slots=[TASK],record=r,replaces_axis_version_only=True,retains_prior_event=O.EVENT,global_qualification_deployed=False,usable_factor_definitions_certified=0,efficacy_authorized=False,effects=False)
 after=raw|{L.PROGRESS:L.wire(progress),L.EVENTS:raw[L.EVENTS]+(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()};need(after[L.INDEX]==raw[L.INDEX]and after[L.EVENTS].startswith(raw[L.EVENTS]),'OLD_EVENT_OR_FISCAL_INDEX_MUTATED');beforeother=json.loads(raw[L.PROGRESS]);afterother=json.loads(after[L.PROGRESS]);beforeother.pop(AXIS);afterother.pop(AXIS);need(L.wire(beforeother)==L.wire(afterother)and all(len(v)<=16<<20 for v in after.values()),'NON_TARGET_FIELD_BYTES_OR_CONTROL_CAP');return [TASK],after

def plan():
 r=collect();before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[r]);need(not added or changes(S.CTL,{'raw':after},[r])==([],{}),'IDEMPOTENT_MIGRATION_REPLAY');return dict(status='READONLY_SINGLE_MOMVOL_AXIS_VERSION_MIGRATION',eligible=added,official_write=False,global_qualification_deployed=False,state_coverage_percent=100.0,usable0=True)
post_for_controller=FunctionType(O.post_for_controller.__code__,O.post_for_controller.__globals__|dict(collect=collect,changes=changes,AXIS=AXIS))
if __name__=='__main__':need(sys.argv[1:]==['plan'],'READONLY_PLAN_CLI_ONLY');print(json.dumps(plan()))
