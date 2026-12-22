"""Use the existing shared three-file transaction for disjoint accepted state scopes."""
from pathlib import Path
from types import FunctionType
from copy import deepcopy
import json,hashlib,importlib.util,sys
from collect import HERE,PIPE,need,pin,checked,collect
source=PIPE/'validation/month61_annual_posting_v2/post.py'
need(hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','ORIGINAL_SHARED_TRANSACTION_PIN')
spec=importlib.util.spec_from_file_location('_cross26_2010_original_shared_transaction',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
AXIS='OTHER39_cross26_formal_state_axis_current';EVENT='OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1';TOTAL=266858670

def metric(scopes):
 keys=sum(r['keys'] for r in scopes.values());need(keys<=TOTAL,'FORMAL_AXIS_KEY_LIMIT');states={}
 for row in scopes.values():
  need(row['prespecified_cases']==312 and row['finite_arithmetic_cases']==0 and sum(row['states'].values())==row['keys'],'SCOPED_STATE_COUNTS')
  for state,n in row['states'].items():states[state]=states.get(state,0)+n
 return dict(accepted_keys=keys,planned_keys=TOTAL,percent=100*keys/TOTAL,accepted_bucket_years=len(scopes),planned_bucket_years=1024,source_definitions=26,accepted_full_historical_definitions=0,accepted_usable_factor_definitions=0,prespecified_state_cases=sum(r['prespecified_cases'] for r in scopes.values()),finite_arithmetic_sample_cases=0,states=states,accepted_scopes=scopes,all_keys_independent_arithmetic=False,full_reference_pool_confirmed=False,scope='Disjoint real bucket-year original-program structure/state/clock/DAG and prespecified cases only;not complete factor history,finite efficacy or strictPIT',efficacy_authorized=False,effects=False)

def verify_record(record):
 root=json.loads(checked(record['evidence']).read_bytes());task=record['task_id'];need(task==f"cross26.{root['scope']['bucket']:02d}.2010" and root['scope']['year']=='2010','EXACT_ROOT_TASK_SCOPE')
 need(root['status']=='CROSS26_2010_NATIVE_FULL_STRUCTURE_STATE_CLOCK_DAG_AND312_CASES_ACCEPTED' and root['task']==task and root['keys']==record['keys'] and root['prespecified_state_samples']==record['prespecified_cases']==312 and root['finite_arithmetic_sample_cases']==record['finite_arithmetic_cases']==0 and root['states']==record['states'],'EXACT_ROOT_RECORD')
 need(root['all_keys_independent_arithmetic'] is False and root['usable_factors_certified']==0 and root['full_reference_pool_confirmed'] is False and root['full_history_complete'] is False and root['efficacy_authorized'] is False and root['effects'] is False,'HONEST_ROOT_BOUNDARY')
 need(Path(record['evidence']['path'])==HERE/'accepted'/(task+'.json'),'OWNED_ACCEPTANCE_PATH')

def changes(ctl,state,records):
 progress=json.loads(state['raw'][L.PROGRESS]);events=[json.loads(x) for x in state['raw'][L.EVENTS].splitlines()]
 axis=progress.get(AXIS,{});scopes=deepcopy(axis.get('accepted_scopes',{}));by_task={}
 for e in events:
  if e.get('event')==EVENT:
   task=e['task_id'];need(task not in by_task,'DUPLICATE_CROSS26_FORMAL_EVENT');by_task[task]=e
 need(set(by_task)==set(scopes),'EXISTING_SCOPE_EVENT_DISAGREEMENT')
 for task,row in scopes.items():
  e=by_task[task];need(e['evidence']==row['evidence'] and e['keys']==row['keys'] and e['samples']==row['prespecified_cases'] and e['states']==row['states'] and e['finite_arithmetic_samples']==row['finite_arithmetic_cases']==0,'PRIOR_CROSS26_EVENT_EVIDENCE_DRIFT')
 if axis:
  expected=metric(scopes);need(all(axis[k]==expected[k] for k in expected if k!='scope'),'EXISTING_CROSS26_ROLLUP_DRIFT')
 need(len(records)==len({r['task_id'] for r in records}),'DUPLICATE_NEW_SCOPE_INPUT');added=[];suffix=b''
 for record in sorted(records,key=lambda r:r['task_id']):
  verify_record(record);task=record['task_id'];row={k:record[k] for k in ['keys','prespecified_cases','finite_arithmetic_cases','states','evidence']}
  if task in scopes:need(scopes[task]==row,'PREVIOUS_ACCEPTANCE_DRIFT');continue
  need(task not in by_task,'UNRECONCILED_CROSS26_SLOT');scopes[task]=row;added.append(task)
  e=dict(event=EVENT,at=L.now(),task_id=task,slots=[task],keys=row['keys'],samples=312,finite_arithmetic_samples=0,states=row['states'],evidence=row['evidence'],usable_factor_definitions_certified=0,efficacy_authorized=False,effects=False)
  suffix+=(json.dumps(e,ensure_ascii=False,sort_keys=True)+'\n').encode()
 if not added:return [],{}
 progress[AXIS]=metric(scopes);after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+suffix}
 need(after[L.INDEX]==state['raw'][L.INDEX] and all(len(v)<=16<<20 for v in after.values()),'FISCAL_INDEX_OR_FILE_CAP')
 return added,after

def plan():
 found=collect();state=S.snapshot(S.CTL);added,after=changes(S.CTL,state,found['verified'])
 if added:need(changes(S.CTL,{'raw':after},found['verified'])==([],{}),'REPLAY_NOT_IDEMPOTENT')
 return dict(status='READONLY_CROSS26_COLLECTION_TRANSACTION_PLAN',eligible=added,verified=len(found['verified']),waiting=found['waiting'],errors=found['errors'],verified_keys=found['verified_keys'],fiscal_index_unchanged=not after or after[L.INDEX]==state['raw'][L.INDEX],official_write=False)

def post_for_controller():
 """Execution API only; this preparation never calls it."""
 with L.writer(S.WORK):
  recovered=L.recover(S.CTL,S.WORK);found=collect();before=S.snapshot(S.CTL)
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes})
  added=tx(S.CTL,S.WORK,before,found['verified'],before_replace=lambda _:None)
  final=S.snapshot(S.CTL);need(final['raw'][L.INDEX]==before['raw'][L.INDEX],'FISCAL_INDEX_CHANGED')
  need(changes(S.CTL,final,found['verified'])==([],{}),'POSTED_REPLAY_DRIFT')
  return dict(added=added,recovered=recovered or [],progress=json.loads(final['raw'][L.PROGRESS]).get(AXIS),waiting=found['waiting'],errors=found['errors'],fiscal_index_unchanged=True,finite_arithmetic_cases=0,usable_factors_certified=0,effects=False)
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'ONLY_READONLY_PLAN_CLI');result=plan();(HERE/'PLAN_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(dict(eligible=result['eligible'],verified=result['verified'],waiting=len(result['waiting']),errors=result['errors'],official_write=False)))
