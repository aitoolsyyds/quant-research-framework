"""One immutable FAM state-axis event; original shared atomic three-ledger writer."""
from pathlib import Path
from types import FunctionType
from copy import deepcopy
import importlib.util,json,hashlib,sys
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent;PIPE=B/'本地自动流水线_2026-12-03';CTX=G/'fam_final_state_context_v2';EXE=G/'fam_final_state_execution_v2'
AXIS='OTHER39_FirmAgeMom_formal_state_axis_current';EVENT='OTHER39_FAM_FULL489677_CANONICAL_STATE_ACCEPTED_V2';TASK='fam.final.state.full489677';TOTAL=489677
COUNTS=dict(SOURCE_NULL=191294,HELD=298383)
def need(v,msg):
 if not v:raise ValueError(msg)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
class Audit:
 def __init__(self):self.cache={}
 def checked(self,r):
  p=Path(r['path']);st=p.stat();k=str(p);stamp=(st.st_ino,st.st_size,st.st_mtime_ns)
  if k in self.cache:need(self.cache[k]==(stamp,r),'IMMUTABLE_PIN_DRIFT')
  else:need(pin(p)==r,'EVIDENCE_HASH_DRIFT');self.cache[k]=(stamp,r)
  return p
 def closure(self,o):
  if isinstance(o,dict):
   if {'path','bytes','sha256'}<=set(o):self.checked({k:o[k]for k in ['path','bytes','sha256']})
   else:
    for v in o.values():self.closure(v)
  elif isinstance(o,list):
   for v in o:self.closure(v)
source=PIPE/'validation/month61_annual_posting_v2/post.py';need(pin(source)['sha256']=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','ORIGINAL_SHARED_WRITER_PIN')
s=importlib.util.spec_from_file_location('_fam_v2_original_atomic_writer',source);M=importlib.util.module_from_spec(s);s.loader.exec_module(M);S=M.shared;L=M.L

def collect():
 a=Audit();a.closure(doc(H/'RELEASE.json'))
 binding=H/'ROOT_BINDING.json'
 if not binding.exists():return None
 bound=doc(binding);need(Path(bound['root']['path'])==EXE/'ROOT_ACCEPTANCE.json','EXACT_ROOT_PATH');root=doc(a.checked(bound['root']));a.closure(root)
 # Release binds exact ROOT bytes; no model-authored placeholder can substitute.
 need(root==bound['root_document'],'ROOT_ADOPTION_DOCUMENT_DRIFT')
 need(root['status']=='ROOT_FAM_CANONICAL_FULL_HISTORY_STATE_CONTEXT_V2_ADOPTED_NOT_USABLE_FACTOR' and (root['keys'],root['months'],root['buckets'])==(TOTAL,192,64) and root['counts']==COUNTS,'REAL_ROOT_ADOPTION_SCOPE')
 need(root['full_key_state_and_canonical_metadata_comparisons']==root['own_qualification_rows_checked']==TOTAL and root['accepted_usable_factor_definitions']==root['finite_arithmetic_cases']==0 and root['all_keys_independent_arithmetic']is False,'ROOT_FULL_STATE_NOT_USABLE')
 need(root['full_reference_pool_confirmed']is False and root['reference_unknown_months']==192 and root['return_policy_adopted']is False and root['old_D53_allHELD_preserved']is True and root['efficacy_authorized']is False,'ROOT_UNRESOLVED_BOUNDARIES')
 for name in ['code_release','execution_release']:a.closure(doc(a.checked(root[name])))
 for phase,pid in [('expected',20336),('produce',21880),('check',25582)]:
  ep=EXE/'native'/TASK/(phase+'.exit.json');lp=ep.with_name(phase+'.launch.json');exit,launch=doc(ep),doc(lp)
  need(exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None,'REAL_PHASE_EXIT0')
  need(exit['pid']==launch['pid']==pid and exit['identity']==launch['identity']and launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=1<<30,'PHASE_IDENTITY_OR_RESOURCE')
  need(launch['argv'][-3:]==[str(EXE/'recover.py'),phase,TASK],'EXACT_PHASE_COMMAND')
  need(root['native_exits'][phase]==bound['phase_pins'][phase]['exit'] and root['native_launches'][phase]==bound['phase_pins'][phase]['launch'],'ROOT_NATIVE_BINDING');a.checked(bound['phase_pins'][phase]['exit']);a.checked(bound['phase_pins'][phase]['launch'])
 need(doc(EXE/'TERMINAL.json')['status']=='FULL489677_FAM_CANONICAL_STATE_PHASES_NATIVE0_PENDING_ROOT_ADOPTION','REAL_EXECUTION_TERMINAL')
 check=doc(CTX/'CHECK.json');made=doc(CTX/'PRODUCED.json');ready=doc(CTX/'EXPECTED_READY.json')
 for name in ['CHECK.json','PRODUCED.json','EXPECTED_READY.json']:
  need(pin(CTX/name)==bound['artifact_pins'][name],'EXACT_ARTIFACT_BINDING');a.closure(doc(CTX/name))
 need(check['status']=='CANONICAL_FULL_KEY_STATE_CLOCK_METADATA_EXPECTATION_MATCH'and check['keys']==TOTAL and check['counts']==COUNTS,'EXACT_CANONICAL_FULL_STATE_CHECK')
 need(root['check']==pin(CTX/'CHECK.json') and root['produced']==pin(CTX/'PRODUCED.json') and root['expected_ready']==pin(CTX/'EXPECTED_READY.json') and root['output']==made['output'] and root['expected']==ready['expected'],'ROOT_ARTIFACT_CHAIN')
 need(check['output']==made['output']and check['expected']==ready['expected']and made['expected_ready']==pin(CTX/'EXPECTED_READY.json'),'EXPECTATION_PRODUCTION_CHAIN')
 need(check['finite_arithmetic_cases']==0 and check['all_keys_independent_arithmetic']is False and check['formal_credit']==0,'NOT_FINITE_FACTOR_ARITHMETIC')
 qa=doc(a.checked(check['original_source_qa']));need(qa['source_sample_targets']==726 and qa['source_lag_coordinates']==3630,'INHERITED_SOURCE_QA_COUNTS')
 need(bound['adopted_contract']==dict(keys=TOTAL,states=COUNTS,usable_factor_definitions=0,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,reference_pool_unresolved=True,return_policy_unresolved=True),'ROOT_ADOPTION_CONTRACT')
 return dict(task=TASK,evidence=bound['root'],binding=pin(binding),check=pin(CTX/'CHECK.json'),output=made['output'],states=COUNTS,keys=TOTAL)

def metric(record):
 return dict(accepted_keys=TOTAL,planned_keys=TOTAL,percent=100.0,accepted_months=192,planned_months=192,accepted_buckets=64,planned_buckets=64,source_definitions=1,output_components=1,accepted_usable_factor_definitions=0,finite_arithmetic_sample_cases=0,all_keys_independent_arithmetic=False,states=COUNTS,accepted_task=record,validation='FULL_CANONICAL_KEYS_STATES_CLOCK_METADATA_PLUS_INHERITED_SOURCE_QA',inherited_source_sample_targets=726,inherited_source_lag_coordinates=3630,new_finite_factor_numeric_samples=0,reference_pool_unresolved=True,return_policy_unresolved=True,full_state_axis_complete=True,strict_historical_PIT=False,factor_usable=False,efficacy_authorized=False,effects=False)

def changes(ctl,state,records):
 need(len(records)<=1,'ONE_FAM_EVENT_ONLY');progress=json.loads(state['raw'][L.PROGRESS]);events=[json.loads(s)for s in state['raw'][L.EVENTS].splitlines()];old=[e for e in events if e.get('event')==EVENT]
 need(len(old)<=1,'DUPLICATE_FAM_EVENT');need(all(e.get('event')==EVENT for e in events if e.get('task')==TASK or TASK in e.get('slots',[])),'TASK_ALREADY_USED_BY_DIFFERENT_EVENT');prior=progress.get(AXIS)
 need(bool(old)==(prior is not None),'FAM_AXIS_EVENT_RECONCILIATION')
 if prior is not None:
  need(prior==metric(old[0]['record'])and old[0]['task']==TASK,'PRIOR_FAM_AXIS_DRIFT')
 if not records:return [],{}
 record=records[0];need(record['task']==TASK and record['keys']==TOTAL and record['states']==COUNTS,'EXACT_FAM_POSTING_RECORD')
 if prior is not None:need(old[0]['record']==record,'ALREADY_ACCEPTED_FAM_EVIDENCE_DRIFT');return [],{}
 progress[AXIS]=metric(record);event=dict(event=EVENT,at=L.now(),task=TASK,slots=[TASK],record=record,keys=TOTAL,states=COUNTS,usable_factor_definitions_certified=0,all_keys_independent_arithmetic=False,reference_pool_unresolved=True,return_policy_unresolved=True,efficacy_authorized=False,effects=False)
 after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()}
 need(after[L.INDEX]==state['raw'][L.INDEX]and all(len(v)<=16<<20 for v in after.values()),'FISCAL_INDEX_BYTES_OR_CONTROL_CAP')
 return [TASK],after

def plan():
 r=collect();before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[r]if r else[])
 if added:need(changes(S.CTL,{'raw':after},[r])==([],{}),'IDEMPOTENT_REPLAY')
 return dict(status='READONLY_FAM_STATE_POSTING_PLAN',waiting_root_binding=r is None,eligible=added,record=r,fiscal_index_unchanged=not after or before['raw'][L.INDEX]==after[L.INDEX],official_write=False)

def post_for_controller():
 with L.writer(S.WORK):
  recovered=L.recover(S.CTL,S.WORK);record=collect();need(record is not None,'ROOT_BINDING_NOT_READY');before=S.snapshot(S.CTL)
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});added=tx(S.CTL,S.WORK,before,[record],before_replace=lambda _:None);after=S.snapshot(S.CTL)
  need(after['raw'][L.INDEX]==before['raw'][L.INDEX],'FISCAL_INDEX_CHANGED');need(changes(S.CTL,after,[record])==([],{}),'POST_READBACK_REPLAY')
  return dict(added=added,recovered=recovered or[],axis=json.loads(after['raw'][L.PROGRESS])[AXIS],fiscal_index_unchanged=True,goal_complete=False)
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'ONLY_READONLY_PLAN_CLI');r=plan();(H/'PLAN_RESULT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r,ensure_ascii=False))
