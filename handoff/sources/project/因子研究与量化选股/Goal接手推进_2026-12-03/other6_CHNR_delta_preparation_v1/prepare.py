from pathlib import Path
import json,hashlib,math
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;V=G/'reference_pool_CHNR_qualification_materialized_v4';P=G/'other6_full_history_preparation_v1'
def pin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def save(p,x):p.write_text(json.dumps(x,indent=2));return pin(p)
def main():
 daily=doc(V/'daily/READY.json');records=[]
 for year in range(2010,2026):
  y=str(year);old=P/f'other39-daily6.15.{year}/execution_v1';r=daily['years'][y];index=doc(r['index']['path']);apps=index['appointments']
  with np.load(r['raster']['path'],allow_pickle=False)as a:
   natives=a['native'];j=list(natives).index(119247);dates=[q['observation_session']for q in apps];wanted=[d for d,s in zip(dates,a['state'][:,j],strict=True)if int(s)==1];assert len(wanted)==len(dates)and len(natives)==21052
  oldtargets=doc(old/'TARGETS.json');assert '119247'not in oldtargets['targets']
  plan=doc(old/'PLAN.json');target=dict(native=119247,year=y,dates=wanted,keys=len(wanted)*6,qualification_version=daily['qualification_version'],old_targets=pin(old/'TARGETS.json'),old_overlap_keys=0)
  root=H/'years'/y;root.mkdir(parents=True);targetref=save(root/'TARGETS_DELTA.json',target);samples=[];templates={s['key'][2]:s for s in doc(old/'SAMPLES.json')['samples']}
  for source,t in sorted(templates.items()):
   for k in range(12):samples.append(dict(t,key=[wanted[(k*(len(wanted)-1))//11],119247,source,'raw']))
  assert len(samples)==72 and len({tuple(s['key'])for s in samples})==72
  sampleref=save(root/'SAMPLES.json',dict(sample_count=72,samples=samples,tolerance={'abs':1e-12,'rel':1e-12},selection='Before oracle/producer: twelve evenly spaced rank endpoints including first+last; all6 original source descriptors; no value-conditioned selection',qualification_targets=targetref))
  oldqpaths={plan['qual_index']['path'],plan.get('qual_commit',{}).get('path')};plan['controls']=[x for x in plan['controls']if x['path']not in oldqpaths]+[r['index'],r['raster'],pin(V/'QUALIFICATION_BINDING.json')];plan.pop('qual_commit',None);plan.update(qual_index=r['index'],qual_npz=r['raster'],mask_encoded_cap=r['raster']['bytes'],output_keys=target['keys'],status='EXACT_CHNR_DELTA_PLAN_NOT_EXECUTED',qualification_binding=pin(V/'QUALIFICATION_BINDING.json'),delta_output_scope=dict(native=119247,targets=targetref,qualification_scope='ISOLATED_V4_FULL_AXIS_OUTPUT_PROJECTION_ONLY',full_roster_counts_retained=True,no_global_pointer_switch=True));plan['logical_encoded_bytes']=plan['qual_npz']['bytes']+plan['calendar']['bytes']+sum(x['bytes']for x in plan['parts']);assert plan['logical_encoded_bytes']<=plan['caps']['logical_input_bytes'];planref=save(root/'PLAN.json',plan);records.append(dict(year=y,dates=len(wanted),keys=target['keys'],samples=72,plan=planref,targets=targetref,samples_ref=sampleref,logical_input_bytes=plan['logical_encoded_bytes']))
 assert sum(r['dates']for r in records)==4024 and sum(r['keys']for r in records)==24144
 save(H/'QUEUE.json',dict(status='METADATA_ONLY_DELTA_NOT_PRODUCTION_QUEUE',records=records,dates=4024,keys=24144,fixed_samples=1152,scope_admission_pending=True,formal_credit=0))
if __name__=='__main__':main()
