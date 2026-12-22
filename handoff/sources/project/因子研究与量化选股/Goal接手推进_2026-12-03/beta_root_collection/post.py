"""Post the completed Beta project variant with the existing shared atomic writer."""
from pathlib import Path
from types import FunctionType
import json,hashlib,importlib.util,copy
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';source=PIPE/'validation/month61_annual_posting_v2/post.py'
assert hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
spec=importlib.util.spec_from_file_location('_beta_shared_atomic_writer',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);S=m.shared;L=m.L
AXIS='OTHER39_BetaTailRisk_formal_axis_current';EVENT='OTHER39_BETA_FULL_HISTORY_PROJECT_VARIANT_ACCEPTED_V1';SLOT='other39-beta.full2010-2025.project_v2'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())

def changes(ctl,state,records):
 record,=records;ref=pin(HERE/'FINAL_ROOT_ACCEPTANCE.json');assert record==json.loads(Path(ref['path']).read_bytes()) and record['keys']==489677 and record['months']==192 and record['buckets']==64 and record['prespecified_numeric_or_state_cases']==12385
 assert record['status']=='FULL_BETA_PROJECT_VARIANT192_MONTHS64_BUCKETS_ROOT_CORRECTNESS_ACCEPTED' and record['all126_native_tasks_passed'] is True and record['efficacy_started'] is False
 progress=json.loads(state['raw'][L.PROGRESS]);entries=[json.loads(line) for line in state['raw'][L.EVENTS].splitlines()];prior=[e for e in entries if e.get('event')==EVENT or e.get('task_id')==SLOT]
 if prior:
  assert len(prior)==1 and prior[0]['evidence']==ref and progress[AXIS]['accepted_keys']==489677;return [],{}
 assert AXIS not in progress
 progress[AXIS]=dict(accepted_keys=489677,planned_keys=489677,percent=100.0,accepted_months=192,planned_months=192,accepted_buckets=64,planned_buckets=64,accepted_full_historical_project_variants=1,source=record['source'],source_version=record['source_version'],project_version=record['project_version'],states=record['states'],prespecified_numeric_or_state_cases=12385,scope='2010-01 through2025-12 conditional project BetaTailRisk variant; all target keys, independent prespecified numeric/state cases; not efficacy or all-key arithmetic',all_keys_independent_arithmetic=False,strict_historical_pit=False,receipt=ref['path'],effects=False)
 formal=progress['milestones']['formal_study_production'];known=formal.get('accepted_full_historical_project_versions',{})
 assert record['source'] not in known and formal['accepted_sources']==len(known)
 known[record['source']]=record['project_version'];formal['accepted_full_historical_project_versions']=known;formal['accepted_sources']=len(known)
 formal['source_completion_note']='Full-history accepted project versions are listed explicitly; this is calculation/state-output correctness, not efficacy or all-key independent arithmetic. Other branches retain their separate partial coverage.'
 formal['definition']='Full historical production is in progress; consult the current branch axes including OTHER39_BetaTailRisk_formal_axis_current. Mixed scopes must not be summed or averaged.'
 event=dict(event=EVENT,at=L.now(),task_id=SLOT,slots=[SLOT],source=record['source'],project_version=record['project_version'],keys=489677,samples=12385,evidence=ref,effects=False)
 after=state['raw']|{L.PROGRESS:L.wire(progress),L.EVENTS:state['raw'][L.EVENTS]+(json.dumps(event,ensure_ascii=False,sort_keys=True)+'\n').encode()};assert after[L.INDEX]==state['raw'][L.INDEX] and all(len(v)<=16<<20 for v in after.values())
 return [SLOT],after

def main():
 record=json.loads((HERE/'FINAL_ROOT_ACCEPTANCE.json').read_bytes())
 for component in record['components']:
  for key in ['receipt','manifest']:
   ref=component[key];assert pin(Path(ref['path']))['sha256']==ref['sha256'],'FINAL_PROOF_DRIFT'
 with L.writer(S.WORK):
  replay=L.recover(S.CTL,S.WORK);before=S.snapshot(S.CTL);added,after=changes(S.CTL,copy.deepcopy(before),[record])
  if added:assert changes(S.CTL,{'raw':after},[record])==([],{})
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes});posted=tx(S.CTL,S.WORK,before,[record],before_replace=lambda _:None);final=S.snapshot(S.CTL)
  assert final['raw'][L.INDEX]==before['raw'][L.INDEX] and changes(S.CTL,final,[record])==([],{})
  axis=json.loads(final['raw'][L.PROGRESS])[AXIS];assert axis['accepted_keys']==489677 and axis['percent']==100
 report=dict(added=posted,replayed=replay or [],progress=axis,fiscal_index_unchanged=True,duplicate_noop=True,effects=False)
 (HERE/'POSTED.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(added=posted,keys=489677,samples=12385,percent=100,effects=False),ensure_ascii=False))
if __name__=='__main__':main()
