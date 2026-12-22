"""Freeze full-range daily6 sample coordinates from existing qualification arrays only."""
from pathlib import Path
import json,hashlib,io,datetime,resource,heapq
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';GOAL=HERE.parent

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def doc(ref):
 path=Path(ref['path']);assert pin(path)==ref,'CONTROL_DRIFT';return json.loads(path.read_bytes())
def save(path,value):
 with path.open('x') as f:json.dump(value,f,ensure_ascii=False,separators=(',',':'));f.write('\n')
 return pin(path)
def main():
 scope_ref=pin(PIPE/'other39_production/FORMAL_SCOPE.json');scope=doc(scope_ref);first_ref=pin(PIPE/'other39_production/FIRST_BUCKET_PLAN.json');first=doc(first_ref);spec_ref=pin(GOAL/'other6_preparation/SIX_FROZEN_SOURCE_SPECS.json');specs=doc(spec_ref);assert {s['source_id'] for s in specs}=={s['source_id'] for s in first['sources']}
 records=[];totals={};quote_opens=0
 for year,declared in sorted(scope['years'].items()):
  commit=doc(declared['qualification_commit']);index=doc(commit['index']);ref=commit['array'];raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
  with np.load(io.BytesIO(raw),allow_pickle=False) as z:arrays={k:z[k] for k in ['native','date','state']}
  native,dates,state=(arrays[k] for k in ['native','date','state']);apps=index['appointments'];days=[a['observation_session'] for a in apps]
  assert dates.tolist()==[a['decision_session'] for a in apps] and len(days)==declared['sessions']==commit['observations'] and state.shape==(len(days),len(native)) and len(set(map(int,native)))==len(native) and np.isin(state,[0,1,2]).all()
  assert days==sorted(set(days)) and all(d.startswith(year) for d in days) and int((state==1).sum())==declared['eligible_endpoints']
  year_total=0
  for bucket in range(64):
   pos=np.flatnonzero(native%64==bucket);di,ni=np.nonzero(state[:,pos]==1);coordinates=sorted((days[int(d)],int(native[pos[int(n)]])) for d,n in zip(di,ni));count=len(coordinates);assert count==len(set(coordinates)) and count>=12
   keys=count*6;year_total+=keys;job=f'other39-daily6.{bucket:02d}.{year}'
   if (bucket,year)==(44,'2010'):
    assert keys==60912;records.append(dict(task=job,bucket=bucket,year=year,keys=keys,status='ALREADY_FORMALLY_ACCEPTED_DO_NOT_RECOMPUTE',receipt=str(GOAL/'other6_production_v1/ROOT_ACCEPTANCE.json')));continue
   samples=[]
   for source in first['sources']:
    sid=source['source_id'];digests={c:hashlib.sha256(json.dumps([*c,sid,'raw'],separators=(',',':')).encode()).hexdigest() for c in coordinates};chosen={coordinates[0],coordinates[-1]}
    for quarter in range(4):
     eligible=[c for c in coordinates if (int(c[0][5:7])-1)//3==quarter and c not in chosen];chosen.update(heapq.nsmallest(2,eligible,key=digests.get))
    chosen.update(heapq.nsmallest(12-len(chosen),(c for c in coordinates if c not in chosen),key=digests.get));assert len(chosen)==12
    # The two known overlay cohorts get explicit first/last cases, fixed before values.
    if (bucket,int(year)) in {(27,2024),(27,2025),(30,2024),(30,2025)}:
     special=641563 if bucket==27 else 641950;extra=[c for c in coordinates if c[1]==special];assert extra;chosen.update([extra[0],extra[-1]])
    samples.extend(dict(key=[day,n,sid,'raw'],window_sessions=source['window'],fields=source['fields']) for day,n in sorted(chosen))
   out=HERE/job;out.mkdir();fingerprint=hashlib.sha256(b''.join((json.dumps(c,separators=(',',':'))+'\n').encode() for c in coordinates)).hexdigest()
   plan=dict(status='FULL_HISTORY_DAILY6_PRESPECIFIED_COORDINATES_ONLY_NOT_EXECUTION',task=job,bucket=bucket,year=year,eligible_security_days=count,keys=keys,eligible_natives=len({n for _,n in coordinates}),target_coordinate_sha256=fingerprint,qualification_commit=declared['qualification_commit'],qualification_index=commit['index'],qualification_array=ref,source_specs=spec_ref,sources=first['sources'],samples=samples,sample_count=len(samples),sample_method='Original72 per source-group rule: first/last, two SHA-min per quarter, fill12; explicit first/last overlay cases in four affected bucket-years',tolerance={'abs':1e-12,'rel':1e-12},quote_payload_opens=0,production_result_opens=0,efficacy_authorized=False,effects=False)
   sample_ref=save(out/'PRESPECIFIED_SCOPE.json',plan);records.append(dict(task=job,bucket=bucket,year=year,keys=keys,samples=len(samples),scope=sample_ref,status='INPUT_AND_ORACLE_ADAPTATION_REQUIRED',special_open_input_required=(bucket,int(year)) in {(27,2024),(27,2025),(30,2024),(30,2025)}))
   assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<2**30,'PREPARATION_RSS_CAP'
  assert year_total==declared['daily6_keys'];totals[year]=year_total
  (HERE/'PROGRESS.json').write_text(json.dumps(dict(completed_years=list(totals),bucket_years=len(records),keys=sum(r['keys'] for r in records),quote_payload_opens=0,effects=False),indent=2)+'\n')
 assert len(records)==1024 and sum(r['keys'] for r in records)==scope['single_security_daily6_keys']==61582770
 report=dict(status='ALL1024_DAILY6_HISTORICAL_SCOPE_AND_SAMPLES_FROZEN_NOT_PRODUCTION',records=records,scope=scope_ref,source_specs=spec_ref,keys=61582770,already_accepted_keys=60912,remaining_keys=61521858,remaining_bucket_years=1023,samples=sum(r.get('samples',0) for r in records),quote_payload_opens=0,factor_values_computed=0,effects=False)
 save(HERE/'ALL_SCOPE_READY.json',report);print(json.dumps({k:v for k,v in report.items() if k not in ['records','scope','source_specs']},ensure_ascii=False))
if __name__=='__main__':main()
