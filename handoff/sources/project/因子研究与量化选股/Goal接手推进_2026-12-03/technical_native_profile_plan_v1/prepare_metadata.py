"""Metadata-only candidate choice from idle lane1; no quote or factor outputs."""
from pathlib import Path
from datetime import date
import json,hashlib,io
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(r):
 p=Path(r['path']);assert pin(p)==r;return p.read_bytes()
def main():
 assert not (HERE/'RELEASE.json').exists(),'FROZEN_PROFILE_SELECTION_NO_REGENERATION'
 queue_ref=pin(GOAL/'technical_generic_execution_queue_v1/lane_1/QUEUE.json');queue=json.loads(checked(queue_ref));candidates=[]
 for item in queue['scopes']:
  if Path(item['write_path']).exists():continue
  scope=json.loads(checked(item['inventory_scope']));pre=json.loads(checked(scope['prespecified']));jobs={x['native']:x for x in scope['jobs']}
  for c in pre['samples']:
   j=jobs[c['native']];first=c['indexed_first_day']
   if 0<j['observations']<=48 and first:candidates.append(((date.fromisoformat(c['day'])-date.fromisoformat(first)).days,-j['observations'],-c['native'],item,c))
 chosen=max(candidates,key=lambda x:x[:3]);item=chosen[3];native=chosen[4]['native'];scope=json.loads(checked(item['inventory_scope']));pre=json.loads(checked(scope['prespecified']));idx=json.loads(checked(scope['qualification_index']));obs=[a['observation_session'] for a in idx['appointments']]
 with np.load(io.BytesIO(checked(scope['qualification_array'])),allow_pickle=False) as z:
  col=z['native'].tolist().index(native);days=[obs[i] for i in np.flatnonzero(z['state'][:,col]==1)]
 assert (item['bucket'],item['year'],native)==(40,'2025',198376) and len(days)==38
 selected=[x for x in pre['samples'] if x['native']==native];assert selected and all(x['day'] in days for x in selected)
 plan=dict(status='PROFILE_PLAN_METADATA_ONLY_NOT_RUN',selection_rule='Idle original lane1 unbound scopes; original frozen sample native;0<year targets<=48;maximize indexed-first-to-sample calendar span,then fewer targets,then lower native',candidate_sample_coordinates=len(candidates),lane1_queue=queue_ref,selected_scope=item,native=native,target_dates=days,target_dates_sha256=hashlib.sha256(json.dumps(days,separators=(',',':')).encode()).hexdigest(),native_keys=316*len(days),native_samples=4*len(selected),prespecified_scope=scope['prespecified'],selected_frozen_coordinates=selected,indexed_first_physical=chosen[4]['indexed_first_day'],indexed_calendar_span_days=chosen[0],native_blocks=(len(days)+3)//4,source_history_is_metadata_not_verified_payload=True,source_frames_QA_deferred_to_original_reader=True,quotes_opened_this_stage=0,oracle_calls=0,production_calls=0,scope_owner_lock=str(GOAL/'technical_generic_execution_queue_v1/lane_1/lane.lock'),profile_output=str(HERE/'native_compute.pstats'),profile_instrumented=True,resource_limits=dict(rss_bytes=1<<30,threads=2,timeout_seconds=7200),math_or_tolerance_changed=False,formal_increment=0,effects=False)
 assert plan['native_blocks']<=12
 (HERE/'PLAN.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:plan[k] for k in ['native','native_keys','native_samples','native_blocks','indexed_first_physical','indexed_calendar_span_days']}))
if __name__=='__main__':main()
