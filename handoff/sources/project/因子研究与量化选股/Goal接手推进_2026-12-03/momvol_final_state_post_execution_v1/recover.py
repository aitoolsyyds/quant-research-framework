"""Execute frozen original MomVol writer once; independent three-ledger readback."""
from pathlib import Path
import importlib.util,json,sys,hashlib
H=Path(__file__).absolute().parent;C=H.parent/'momvol_final_state_post_candidate_v1';TASK='momvol.final.state.full489677.post'
need=lambda x,m:None if x else (_ for _ in ()).throw(ValueError(m))
def save(p,r):
 with p.open('x') as f:json.dump(r,f,ensure_ascii=False,indent=2)
def main():
 need(sys.argv[1:]==['post',TASK],'EXACT_NATIVE_POST_ENTRY')
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();need(len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'POST_EXECUTION_RELEASE_DRIFT')
 spec=importlib.util.spec_from_file_location('_frozen_momvol_post',C/'post.py');P=importlib.util.module_from_spec(spec);spec.loader.exec_module(P)
 record=P.collect();need(record is not None,'ROOT_FINAL_BINDING_REQUIRED')
 preview=P.plan();save(H/'READONLY_PLAN.json',preview);need(preview['waiting_root_binding'] is False and preview['official_write'] is False,'READONLY_PREVIEW_READY')
 with P.L.writer(P.S.WORK):
  before=P.S.snapshot(P.S.CTL);before_sha={n:hashlib.sha256(v).hexdigest() for n,v in before['raw'].items()};save(H/'BEFORE_LEDGER_HASHES.json',before_sha)
 result=P.post_for_controller();save(H/'POST_RESULT.json',result)
 # Original post internally checks fiscal index identity and replay under its original shared writer lock.
 with P.L.writer(P.S.WORK):
  after=P.S.snapshot(P.S.CTL);progress=json.loads(after['raw'][P.L.PROGRESS]);events=[json.loads(line)for line in after['raw'][P.L.EVENTS].splitlines()];axis=progress[P.AXIS];own=[e for e in events if e.get('event')==P.EVENT]
  need(len(own)==1 and own[0]['task']==P.TASK and own[0]['record']==record and axis==P.metric(own[0]['record'])==result['axis'],'EXACT_ONE_EVENT_AXIS_SOURCE_RECORD')
  need(P.changes(P.S.CTL,after,[record])==([],{}),'INDEPENDENT_READBACK_IDEMPOTENT_NO_CHANGES')
  need(hashlib.sha256(after['raw'][P.L.INDEX]).hexdigest()==before_sha[P.L.INDEX] and result['fiscal_index_unchanged'],'FISCAL_INDEX_HASH_CHANGED')
  need(axis['accepted_keys']==axis['planned_keys']==489677 and axis['states']==record['states'] and axis['percent'] is None and axis['accepted_usable_factor_definitions']==0 and axis['CHNR_formal_cutover'] is False and axis['CHNR_qualification_pending'] is True and axis['full_state_axis_complete'] is False and axis['frozen_489677_state_axis_complete'] is True,'HONEST_FROZEN_STATE_AXIS_BOUNDARIES')
  readback=dict(status='REAL_ORIGINAL_ATOMIC_POST_AND_INDEPENDENT_THREE_LEDGER_READBACK_PASSED',added=result['added'],recovered=result['recovered'],axis=P.AXIS,event=P.EVENT,event_count=1,keys=axis['accepted_keys'],states=axis['states'],percent=axis['percent'],usable_factor_definitions=0,source_root=record['evidence'],source_binding=record['binding'],denominator_source_plan=record['denominator_source_plan'],before_sha=before_sha,after_sha={n:hashlib.sha256(v).hexdigest()for n,v in after['raw'].items()},idempotent_changes=[[],{}],fiscal_index_unchanged=True,formal_state_axis_posted=True,usable_factor_certified=False,goal_complete=False)
 save(H/'READBACK.json',readback);print(json.dumps(readback,ensure_ascii=False))
if __name__=='__main__':main()
