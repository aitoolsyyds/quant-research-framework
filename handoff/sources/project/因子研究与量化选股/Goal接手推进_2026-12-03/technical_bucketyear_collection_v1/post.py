"""Whole technical bucket-years only, using the original shared atomic ledger writer."""
from pathlib import Path
from types import FunctionType
from copy import deepcopy
import json,hashlib,importlib.util,sys
from collect import HERE,PIPE,FULL,TOTAL,need,pin,checked,digest,collect
source=PIPE/'validation/month61_annual_posting_v2/post.py'
need(hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','FROZEN_ORIGINAL_SHARED_TRANSACTION')
spec=importlib.util.spec_from_file_location('_technical_bucketyear_shared_atomic_writer',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
AXIS='PRICE265_formal_axis_current';EVENT='PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1'

def metric(scopes):
 keys=sum(r['keys'] for r in scopes.values());need(keys<=TOTAL and len(scopes)<=1024,'TECHNICAL_DENOMINATOR_LIMIT');states={}
 for row in scopes.values():
  need(sum(row['states'].values())==row['keys'] and 0<=row['finite_arithmetic_cases']<=row['prespecified_cases'],'EXACT_SCOPE_STATES_AND_SAMPLES')
  for state,n in row['states'].items():states[state]=states.get(state,0)+n
 return dict(accepted_keys=keys,planned_keys=TOTAL,percent=100*keys/TOTAL,accepted_bucket_years=len(scopes),planned_bucket_years=1024,source_definitions=265,output_components=316,accepted_full_historical_definitions=0,accepted_usable_factor_definitions=0,prespecified_independent_cases=sum(r['prespecified_cases'] for r in scopes.values()),finite_arithmetic_sample_cases=sum(r['finite_arithmetic_cases'] for r in scopes.values()),states=states,accepted_scopes=scopes,full_scope_manifest=pin(FULL/'BUCKET_YEAR_SCOPE.json'),all_keys_independent_arithmetic=False,scope='Disjoint complete bucket-year component keys; original full structure/clock/state/commit readback plus predeclared independent samples. Not all-key arithmetic,265 effective factors,efficacy or complete history.',efficacy_authorized=False,effects=False)

def verify_record(record):
 root=json.loads(checked(record['evidence']).read_bytes());scope=record['scope_id'];need(scope==f"tech265.{record['bucket']:02d}.{record['year']}" and Path(record['evidence']['path'])==HERE/'accepted'/(scope+'.json'),'EXACT_ACCEPTANCE_SCOPE_PATH')
 need(root['status']=='COMPLETE_TECH265_BUCKETYEAR_STRUCTURE_AND_PRESPECIFIED_SAMPLES_VERIFIED' and root['scope_id']==scope and root['year']==record['year'] and root['bucket']==record['bucket'],'FULL_BUCKETYEAR_ROOT_REQUIRED')
 for key in ['keys','natives','prespecified_cases','finite_arithmetic_cases','states']:need(root[key]==record[key],'ROOT_RECORD_'+key)
 need(root['all_keys_independent_arithmetic'] is False and root['accepted_usable_factor_definitions']==0 and root['full_history_complete'] is False and root['efficacy_authorized'] is False and root['effects'] is False,'HONEST_TECHNICAL_ROOT_BOUNDARY')
 full=json.loads((FULL/'BUCKET_YEAR_SCOPE.json').read_bytes());row,=[r for r in full['rows'] if r['scope_id']==scope]
 need(full['keys']==TOTAL and full['partitions']==1024 and row['keys']==record['keys'] and row['native_years']==record['natives'] and digest(row)==record['full_scope_partition_sha256'] and row==root['full_scope_partition'] and root['full_scope_manifest']==pin(FULL/'BUCKET_YEAR_SCOPE.json'),'EXACT_FULLSCOPE_PARTITION_BINDING')

def changes(ctl,state,records):
 progress=json.loads(state['raw'][L.PROGRESS]);axis=progress.get(AXIS,{});scopes=deepcopy(axis.get('accepted_scopes',{}));events=[json.loads(line) for line in state['raw'][L.EVENTS].splitlines()];by_scope={}
 for e in events:
  if e.get('event')==EVENT:need(e['scope_id'] not in by_scope,'DUPLICATE_COMPLETE_BUCKETYEAR_EVENT');by_scope[e['scope_id']]=e
 need(set(scopes)==set(by_scope),'TECHNICAL_SCOPE_EVENT_MISMATCH')
 for scope,row in scopes.items():
  e=by_scope[scope];need(e['evidence']==row['evidence'] and e['keys']==row['keys'] and e['prespecified_cases']==row['prespecified_cases'] and e['full_scope_partition_sha256']==row['full_scope_partition_sha256'],'PRIOR_TECHNICAL_EVIDENCE_DRIFT')
 if axis:need(axis==metric(scopes),'PRIOR_TECHNICAL_PROGRESS_DRIFT')
 need(len(records)==len({r['scope_id'] for r in records}),'DUPLICATE_SCOPE_INPUT');added=[];suffix=b''
 for record in sorted(records,key=lambda r:r['scope_id']):
  verify_record(record);scope=record['scope_id'];row={k:record[k] for k in ['year','bucket','keys','natives','prespecified_cases','finite_arithmetic_cases','states','full_scope_partition_sha256','evidence']}
  if scope in scopes:need(scopes[scope]==row,'ALREADY_ACCEPTED_SCOPE_DRIFT');continue
  need(scope not in by_scope,'UNRECONCILED_SCOPE');scopes[scope]=row;added.append(scope)
  event=dict(event=EVENT,at=L.now(),scope_id=scope,slots=[scope],keys=row['keys'],prespecified_cases=row['prespecified_cases'],finite_arithmetic_cases=row['finite_arithmetic_cases'],states=row['states'],full_scope_partition_sha256=row['full_scope_partition_sha256'],evidence=row['evidence'],all_keys_independent_arithmetic=False,usable_factor_definitions_certified=0,efficacy_authorized=False,effects=False)
  suffix+=(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()
 if not added:return [],{}
 progress[AXIS]=metric(scopes);after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+suffix}
 need(after[L.INDEX]==state['raw'][L.INDEX] and all(len(v)<=16<<20 for v in after.values()),'FISCAL_INDEX_BYTE_OR_CONTROL_CAP')
 return added,after

def plan():
 found=collect();before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,found['verified'])
 if added:need(changes(S.CTL,{'raw':after},found['verified'])==([],{}),'DUPLICATE_REPLAY_NOT_NOOP')
 return dict(status='READONLY_COMPLETE_TECHNICAL_BUCKETYEAR_POSTING_PLAN',eligible=added,verified=found['verified'],waiting=found['waiting'],errors=found['errors'],fiscal_index_unchanged=not after or after[L.INDEX]==before['raw'][L.INDEX],official_write=False)

def post_for_controller():
 """Not called in preparation; exact original shared writer and before_replace hook."""
 with L.writer(S.WORK):
  recovered=L.recover(S.CTL,S.WORK);found=collect();before=S.snapshot(S.CTL);tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes})
  added=tx(S.CTL,S.WORK,before,found['verified'],before_replace=lambda _:None);after=S.snapshot(S.CTL);need(after['raw'][L.INDEX]==before['raw'][L.INDEX],'FISCAL_INDEX_CHANGED')
  need(changes(S.CTL,after,found['verified'])==([],{}),'FINAL_SCOPE_EVENT_OR_REPLAY_DRIFT')
  return dict(added=added,recovered=recovered or [],progress=json.loads(after['raw'][L.PROGRESS]).get(AXIS),waiting=found['waiting'],errors=found['errors'],fiscal_index_unchanged=True,all_keys_independent_arithmetic=False,effects=False)
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'ONLY_READONLY_PLAN_CLI');result=plan();(HERE/'PLAN_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(dict(eligible=result['eligible'],verified=len(result['verified']),waiting=len(result['waiting']),errors=result['errors'],official_write=False)))
