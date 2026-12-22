from pathlib import Path
from types import FunctionType
import json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parent.parent/'本地自动流水线_2026-12-03';source=PIPE/'validation/month61_annual_posting_v2/post.py';assert hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f';spec=importlib.util.spec_from_file_location('_history2_shared_transaction',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
AXIS='OTHER39_History2_formal_state_axis_current';EVENT='OTHER39_HISTORY2_FULL192_MONTH_STATE_OUTPUT_ACCEPTED_V1';TASK='other39-history2.full2010-2025.strict_fixed_snapshot_state_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 root=json.loads((HERE/'FULL_ROOT_ACCEPTANCE.json').read_bytes());versions=json.loads((HERE/'SOURCE_VERSION_READBACK.json').read_bytes());assert root['months']==192 and root['keys']==versions['keys']==979354 and root['samples']==9216 and root['finite_arithmetic_samples_from_original_checkers']==52;assert versions['full_readback']==pin(HERE/'FULL_ROOT_ACCEPTANCE.json')
 record=dict(status='FULL_HISTORY2_STATE_OUTPUT_AND_LIMITED_NUMERIC_SAMPLE_ACCEPTANCE',months=192,keys=979354,samples=9216,finite_arithmetic_samples=52,states=root['states'],versions=versions['versions'],evidence=[pin(HERE/'FULL_ROOT_ACCEPTANCE.json'),pin(HERE/'SOURCE_VERSION_READBACK.json')],full_reference_pool_confirmed=False,usable_factor_definitions_not_certified=True,all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False);p=HERE/'FINAL_ROOT_ACCEPTANCE.json';wire=json.dumps(record,ensure_ascii=False,indent=2)+'\n'
 if p.exists():assert p.read_text()==wire
 else:p.write_text(wire)
 evidence=pin(p)
 def changes(ctl,state,records):
  progress=json.loads(state['raw'][L.PROGRESS]);rows=[json.loads(x) for x in state['raw'][L.EVENTS].splitlines()];prior=[x for x in rows if x.get('event')==EVENT and x.get('task_id')==TASK]
  if prior:assert len(prior)==1 and prior[0]['evidence']==evidence;return [],{}
  assert AXIS not in progress,'UNRECONCILED_HISTORY2_STATE_AXIS';progress[AXIS]=dict(accepted_keys=979354,planned_keys=979354,percent=100.0,accepted_months=192,planned_months=192,computed_historical_state_sources=2,accepted_usable_factor_definitions=0,prespecified_state_clock_cases=9216,finite_arithmetic_sample_cases=52,states=root['states'],versions=versions['versions'],scope='2010-2025 conditional fixed-snapshot state output coverage;full structure and9216prespecified state/clock cases;52finite arithmetic cases by original independent checkers;full reference pool unconfirmed;not all-key arithmetic,strictPIT or efficacy',full_reference_pool_confirmed=False,receipt=str(p),effects=False)
  event=dict(event=EVENT,at=L.now(),task_id=TASK,slots=[str(y)+f'{mo:02d}' for y in range(2010,2026) for mo in range(1,13)],keys=979354,samples=9216,finite_arithmetic_samples=52,evidence=evidence,full_reference_pool_confirmed=False,efficacy_authorized=False,effects=False);after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()};assert after[L.INDEX]==state['raw'][L.INDEX];return [TASK],after
 with L.writer(S.WORK):
  L.recover(S.CTL,S.WORK);before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[])
  if added:assert changes(S.CTL,{'raw':after},[])==([],{})
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});posted=tx(S.CTL,S.WORK,before,[],before_replace=lambda _:None);final=S.snapshot(S.CTL);assert final['raw'][L.INDEX]==before['raw'][L.INDEX];metric=json.loads(final['raw'][L.PROGRESS])[AXIS];assert metric['accepted_keys']==979354 and metric['accepted_usable_factor_definitions']==0
 (HERE/'POSTED.json').write_text(json.dumps(dict(added=posted,progress=metric,fiscal_index_unchanged=True,effects=False),ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(added=posted,keys=979354,state_axis_percent=100,usable_factor_definitions_certified=0,effects=False)))
if __name__=='__main__':main()
