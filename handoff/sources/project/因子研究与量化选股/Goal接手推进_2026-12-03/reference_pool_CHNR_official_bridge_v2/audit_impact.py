"""Count existing qualification/target metadata only; never generate new masks."""
import csv,json,hashlib
from pathlib import Path
from collections import Counter
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent

def pin(p):
 p=p.resolve();d=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):d.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=d.hexdigest())
def doc(p):return json.loads(p.read_text())
per=[];refs=[];total=0
for y in range(2010,2026):
 p=G/'technical_full_history_scope_v1'/f'{y}.json';plan=doc(p);refs.append(pin(p));qp=Path(plan['qualification_array']['path']);ip=Path(plan['qualification_index']['path']);assert pin(qp)==plan['qualification_array']and pin(ip)==plan['qualification_index'];idx=doc(ip)
 with np.load(qp,allow_pickle=False)as a:
  col=np.flatnonzero(a['native']==119247);assert len(col)==1;codes=a['state'][:,int(col[0])];reason=a['reason'][:,int(col[0])];assert len(codes)==len(idx['appointments'])and set(codes.tolist())=={2}
  dates=[]
  for j,appointment in enumerate(idx['appointments']):
   day=appointment['decision_session'];enum=idx['reason_codes_by_decision_date'][day]
   # Source encodes names->uint8; exact foreign-type reason at every node.
   if 'UNKNOWN_FOREIGN_CERTIFICATE_TYPE'in enum:assert int(reason[j])==enum['UNKNOWN_FOREIGN_CERTIFICATE_TYPE']
   else:assert enum[str(int(reason[j]))]=='UNKNOWN_FOREIGN_CERTIFICATE_TYPE'
   dates.append(dict(observation=appointment['observation_session'],decision=day,node=appointment['qualification_node']['key']))
  assert not any(j['native']==119247 for j in plan['jobs']);count=len(dates);total+=count
 per.append(dict(year=y,existing_unknown_dates=count,source_qualification=plan['qualification_array'],source_index=plan['qualification_index'],proposed_bucket=119247%64,dates=dates))
monthly=489677;daily=10263795
full=doc(G/'technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json');cross=doc(G/'cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json')
assert full['keys']==316*daily and cross['keys']==26*daily
original_progress=doc(B/'中控/新中控接手_2026-12-01/阶段进度百分比_当前.json')
assert original_progress['OTHER39_daily6_formal_axis_current']['planned_keys']==6*daily
assert original_progress['MONTH61_formal_axis_current']['total_keys']==61*monthly
assert original_progress['FISCAL162_formal_axis_current']['planned_keys']==162*monthly
assert doc(G/'momvol_own_bound_full_v1/PLAN.json')['keys']==monthly
components={'PRICE265':(316,daily,total),'OTHER39_daily6':(6,daily,total),'OTHER39_cross26':(26,daily,total),'MONTH61':(61,monthly,192),'FISCAL162':(162,monthly,192),'OTHER39_BetaTailRisk':(1,monthly,192),'OTHER39_History2':(2,monthly,192),'OTHER39_FirmAge':(1,monthly,192),'OTHER39_FirmAgeMom':(1,monthly,192),'OTHER39_MomRev':(1,monthly,192),'OTHER39_MomVol':(1,monthly,192)}
rows=[]
for name,(c,old,n)in components.items():rows.append(dict(axis=name,components=c,existing_target_dates=old,additional_candidate_dates=n,existing_component_keys=old*c,additional_candidate_keys=n*c,candidate_new_component_keys=(old+n)*c,existing_results_not_invalidated_automatically=True))
assert sum(x['components']for x in rows)==578
progress=B/'中控/新中控接手_2026-12-01/阶段进度百分比_当前.json';praw=progress.read_bytes();p=json.loads(praw);closed={k:dict(percent=v.get('percent'),accepted_keys=v.get('accepted_keys'),planned_keys=v.get('planned_keys'),accepted_usable_factor_definitions=v.get('accepted_usable_factor_definitions'))for k,v in p.items()if isinstance(v,dict)and v.get('percent')==100}
out=dict(status='READ_ONLY_CONDITIONAL_CHNR_SCOPE_IMPACT_NOT_ADOPTED',native=119247,bucket=119247%64,daily_candidate_dates=total,monthly_candidate_dates=192,rows=rows,daily_years=per,scope_source_pins=refs,fullscope_manifest=pin(G/'technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json'),cross26_manifest=pin(G/'cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json'),ledger_snapshot=dict(path=str(progress.resolve()),bytes=len(praw),sha256=hashlib.sha256(praw).hexdigest(),at=p.get('at'),observed_formal100=closed),conditional_basis='If ROOT adopts common-share native bridge for whole2010-2025 under existing fixed snapshot policy;not new research market scope',target_scope_union_required=True,source_buffer_presence_not_proven=True,qualification_changed=False,factor_computed=False,formal_credit=0)
with (H/'SCOPE_IMPACT.json').open('x')as f:json.dump(out,f,ensure_ascii=False,indent=2);f.write('\n')
print('PASS',total,'daily UNKNOWN positions,192 monthly;candidate additional component keys',sum(r['additional_candidate_keys']for r in rows))
