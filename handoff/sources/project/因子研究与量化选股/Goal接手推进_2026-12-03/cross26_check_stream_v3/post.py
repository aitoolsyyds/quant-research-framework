from pathlib import Path
from types import FunctionType
import json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parent.parent/'本地自动流水线_2026-12-03';source=PIPE/'validation/month61_annual_posting_v2/post.py';assert hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f';spec=importlib.util.spec_from_file_location('_cross26_original_shared_transaction',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
AXIS='OTHER39_cross26_formal_state_axis_current';EVENT='OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1';TASK='cross26.44.2010';TOTAL=266858670
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 root=json.loads((HERE/'ROOT_ACCEPTANCE.json').read_text());assert root['keys']==263952 and root['prespecified_state_samples']==312 and root['finite_arithmetic_sample_cases']==0 and root['states']=={'HELD':263952};evidence=pin(HERE/'ROOT_ACCEPTANCE.json')
 def changes(ctl,state,records):
  progress=json.loads(state['raw'][L.PROGRESS]);events=[json.loads(x) for x in state['raw'][L.EVENTS].splitlines()];prior=[x for x in events if x.get('event')==EVENT and x.get('task_id')==TASK]
  if prior:assert len(prior)==1 and prior[0]['evidence']==evidence;return [],{}
  axis=progress.get(AXIS,{});scopes=axis.get('accepted_scopes',{}).copy();assert TASK not in scopes,'UNRECONCILED_CROSS26_SLOT'
  scopes[TASK]=dict(keys=root['keys'],prespecified_cases=312,finite_arithmetic_cases=0,states=root['states'],evidence=evidence)
  keys=sum(r['keys'] for r in scopes.values());assert keys<=TOTAL
  states={}
  for row in scopes.values():
   for status,n in row['states'].items():states[status]=states.get(status,0)+n
  progress[AXIS]=dict(accepted_keys=keys,planned_keys=TOTAL,percent=100*keys/TOTAL,accepted_bucket_years=len(scopes),planned_bucket_years=1024,source_definitions=26,accepted_full_historical_definitions=0,accepted_usable_factor_definitions=0,prespecified_state_cases=sum(r['prespecified_cases'] for r in scopes.values()),finite_arithmetic_sample_cases=sum(r['finite_arithmetic_cases'] for r in scopes.values()),states=states,accepted_scopes=scopes,all_keys_independent_arithmetic=False,full_reference_pool_confirmed=False,scope='Disjoint real bucket-year original-program structure/state/clock/DAG and prespecified cases only;not complete factor history,finite efficacy or strictPIT',efficacy_authorized=False,effects=False)
  event=dict(event=EVENT,at=L.now(),task_id=TASK,slots=[TASK],keys=root['keys'],samples=312,finite_arithmetic_samples=0,states=root['states'],evidence=evidence,usable_factor_definitions_certified=0,efficacy_authorized=False,effects=False)
  after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()};assert after[L.INDEX]==state['raw'][L.INDEX];return [TASK],after
 with L.writer(S.WORK):
  L.recover(S.CTL,S.WORK);before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[])
  if added:assert changes(S.CTL,{'raw':after},[])==([],{})
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});posted=tx(S.CTL,S.WORK,before,[],before_replace=lambda _:None);final=S.snapshot(S.CTL);assert final['raw'][L.INDEX]==before['raw'][L.INDEX];metric=json.loads(final['raw'][L.PROGRESS])[AXIS];matches=[json.loads(x) for x in final['raw'][L.EVENTS].splitlines() if json.loads(x).get('event')==EVENT and json.loads(x).get('task_id')==TASK];assert len(matches)==1 and matches[0]['evidence']==evidence
 result=dict(added=posted,progress=metric,fiscal_index_unchanged=True,unique_formal_event_verified=True,efficacy_authorized=False,effects=False);(HERE/'POSTED.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(added=posted,keys=metric['accepted_keys'],percent=metric['percent'],finite_arithmetic_cases=0,usable_factors=0,fiscal_index_unchanged=True),ensure_ascii=False))
if __name__=='__main__':main()
