"""Read back exact new scope controls and original hard-linked carrier metadata."""
from pathlib import Path
import json,copy
from prepare_metadata import HERE,OLD,pin,checked

def main():
 old=json.loads((OLD/'REQUEST.json').read_bytes());oldcp=json.loads((OLD/'shared_market/INPUT_READY.json').read_bytes());jobs=json.loads((HERE/'JOBS.json').read_bytes())['jobs'];assert len(jobs)==62 and {x['bucket'] for x in jobs}==set(range(64))-{37,44}
 for job in jobs:
  request=json.loads(checked(job['request']).read_bytes());rebased=copy.deepcopy(request);rebased['scope']['bucket']=44;rebased['scope']['output_candidate_bucket_count']=old['scope']['output_candidate_bucket_count'];assert rebased==old and request['endpoint_block']==8
  cp=json.loads(checked(job['capsule']).read_bytes());assert cp['request']==job['request'];oldfiles={Path(x['path']).name:x for x in oldcp['files']}
  for ref in cp['files']:
   p=Path(ref['path']);source=Path(oldfiles[p.name]['path']);assert p.stat().st_ino==source.stat().st_ino and p.stat().st_dev==source.stat().st_dev and ref['bytes']==oldfiles[p.name]['bytes'] and ref['sha256']==oldfiles[p.name]['sha256']
  capsule=copy.deepcopy(cp);capsule['request']=oldcp['request'];capsule['files']=oldcp['files'];assert capsule==oldcp
  samples=json.loads(checked(job['sample_plan']).read_bytes());assert len(samples['samples'])==samples['sample_count']==job['sample_count'];assert all(s['key'][1]%64==job['bucket'] for s in samples['samples'])
 result=dict(status='ALL62_REQUEST_TWO_FIELD_DIFF_AND_NPY_INODE_AND_SCOPE_READBACK_PASSED_NO_PRODUCTION',buckets=62,total_keys=sum(x['keys'] for x in jobs),sample_counts=sorted({x['sample_count'] for x in jobs}),output_budget_note='Original request caps unchanged128MiB; later execution must explicitly adopt bounded256MiB namespace budget as first cross26 recovery did, not claim capacity established for62',missing_scope37=True,production_started=False,formal_increment=0,effects=False)
 (HERE/'METADATA_PREFLIGHT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
