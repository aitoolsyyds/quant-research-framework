from pathlib import Path
from hashlib import sha256
import json,copy
HERE=Path(__file__).resolve().parent;PLAN=HERE.parent/'cross26_next_buckets_plan_v1';OLD=HERE.parent/'cross26_first_production_v1'
CACHE={}
def checked(ref):
 p=Path(ref['path']);s=p.stat();key=(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
 if key not in CACHE:
  h=sha256();size=0
  with p.open('rb') as f:
   for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);size+=len(raw)
  after=p.stat();assert (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)==key;CACHE[key]=(size,h.hexdigest())
 assert CACHE[key]==(ref['bytes'],ref['sha256']);return p

def main():
 release_path=PLAN/'RELEASE.json';assert sha256(release_path.read_bytes()).hexdigest()=='8e26e6b49c1731430747761502226913b34126649826a85c05e53859610fc488'
 release=json.loads(release_path.read_text())
 for ref in release['pins']:checked(ref)
 old=json.loads((OLD/'REQUEST.json').read_text());oldcp=json.loads((OLD/'shared_market/INPUT_READY.json').read_text());jobs=json.loads((PLAN/'JOBS.json').read_text())['jobs'];assert len(jobs)==62
 for job in jobs:
  r=json.loads(checked(job['request']).read_text());copy_r=copy.deepcopy(r);copy_r['scope']['bucket']=44;copy_r['scope']['output_candidate_bucket_count']=old['scope']['output_candidate_bucket_count'];assert copy_r==old
  cp=json.loads(checked(job['capsule']).read_text());assert cp['request']==job['request'];source={Path(x['path']).name:x for x in oldcp['files']}
  for ref in cp['files']:
   p=checked(ref);original=checked(source[p.name]);assert (p.stat().st_dev,p.stat().st_ino)==(original.stat().st_dev,original.stat().st_ino)
  rebase=copy.deepcopy(cp);rebase['request']=oldcp['request'];rebase['files']=oldcp['files'];assert rebase==oldcp
  samples=json.loads(checked(job['sample_plan']).read_text());assert samples['sample_count']==len(samples['samples'])==312 and all(s['key'][1]%64==job['bucket'] for s in samples['samples'])
 assert sum(j['keys'] for j in jobs)==16197246
 r=dict(status='ROOT62_SCOPE_METADATA_AND_PHYSICAL_SHARED_INPUT_EQUIVALENCE_READ_BACK',buckets=62,keys=16197246,shared_npy_bytes=sum(x['bytes'] for x in oldcp['files']),independent_demonstration_buckets=[0,35],remaining_expectation_buckets=[j['bucket'] for j in jobs if j['bucket'] not in [0,35]],production_started=False,formal_credit=0,efficacy_authorized=False,effects=False)
 with (HERE/'PREPARATION_READBACK.json').open('x') as f:json.dump(r,f,ensure_ascii=False,indent=2)
 print(json.dumps(r,ensure_ascii=False))
if __name__=='__main__':main()
