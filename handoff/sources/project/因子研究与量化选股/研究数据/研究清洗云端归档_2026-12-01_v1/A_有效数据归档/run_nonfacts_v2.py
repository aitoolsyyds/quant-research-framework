from pathlib import Path
import os,json,hashlib,shutil,datetime
from pack import pack_one,write_json
HERE=Path(__file__).resolve().parent;OUT=HERE/'nonfacts_generation_v1';C=HERE.parent/'C_独立归档复核';OUT.mkdir(exist_ok=True)
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load(p):return json.loads(Path(p).read_text())
def stamp():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def main():
 release=C/'v2_nonfact_pack_release.json';r=load(release);assert r['status']=='PASS_V2_FIXED_NONFACT_PACK_PLAN_FOR_CONTROLLER_RELEASE';assert sha(HERE/'closure_manifest_v2.json')==r['reviewed_v2_closure_sha256'] and sha(HERE/'package_plan_v2.json')==r['reviewed_v2_plan_sha256']
 for f in ['v2_nonfact_pack_release.json','v2_delta_review.json']:
  target=OUT/f
  if target.exists():assert target.read_bytes()==(C/f).read_bytes()
  else:target.write_bytes((C/f).read_bytes())
 plan=load(HERE/'package_plan_v2.json');parts={p['package_id']:p for p in plan['packages']};entries={p['source_path']:p for p in load(HERE/'closure_manifest_v2.json')['files']};base_sha=sha(HERE/'closure_manifest.json');v2_sha=sha(HERE/'closure_manifest_v2.json');assert len(r['eligible_for_local_pack'])==56
 outstanding=0
 for p in r['eligible_for_local_pack']:
  pp=parts[p['package_id']];assert pp['role']!='facts' and len(pp['members'])==p['member_count'];assert p['closure_binding']==(v2_sha if pp['package_id'].startswith('v2_') else base_sha)
  if not(HERE/'packages'/(p['package_id']+'.json')).exists():outstanding+=pp['estimated_tar_bytes_upper']
 if shutil.disk_usage(HERE).free<outstanding+8*1024**3:raise RuntimeError('finite disk budget failed')
 write_json(OUT/'run_state.json',{'status':'RUNNING','pid':os.getpid(),'start':stamp(),'release_sha256':sha(release),'selected':56,'outstanding_estimate_bytes':outstanding})
 results=[]
 try:
  for p in r['eligible_for_local_pack']:
   pp=parts[p['package_id']];objects=[entries[k] for k in pp['members']]
   historical=pp['role']=='historical_validation'
   if historical:assert all(e['roles']==['HISTORICAL_VALIDATION_ONLY'] for e in objects)
   receipt,wrote=pack_one(objects,HERE/'packages',p['package_id'],p['closure_binding'])
   assert [m['source_path'] for m in receipt['members']]==pp['members']
   record={'at':stamp(),'package_id':p['package_id'],'closure_sha256':p['closure_binding'],'wrote':wrote,'path':receipt['path'],'bytes':receipt['bytes'],'sha256':receipt['sha256'],'historical_validation_only':historical}
   results.append(record)
   with (OUT/'progress.jsonl').open('a') as f:f.write(json.dumps(record,ensure_ascii=False)+'\n')
   print(json.dumps({k:record[k] for k in ['package_id','wrote','bytes','historical_validation_only']},ensure_ascii=False),flush=True)
  write_json(OUT/'production_receipts.json',{'status':'56_NONFACT_PACKAGES_LOCAL_COMPLETE_NOT_UPLOADED','packages':results,'new':sum(x['wrote'] for x in results),'reused':sum(not x['wrote'] for x in results),'controller_release_source':str(release),'release_sha256':sha(release),'base_closure_sha256':base_sha,'v2_closure_sha256':v2_sha,'facts_repack':0,'D_WIP_included':False,'historical_quality_active':False})
  write_json(OUT/'run_state.json',{'status':'COMPLETE','pid':os.getpid(),'end':stamp(),'selected':56,'exit':0})
 except BaseException as e:
  write_json(OUT/'run_state.json',{'status':'FAILED_PRESERVED','pid':os.getpid(),'end':stamp(),'error':str(e)});raise
if __name__=='__main__':main()
