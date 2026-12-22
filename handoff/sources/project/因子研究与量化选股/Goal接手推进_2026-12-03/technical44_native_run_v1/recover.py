"""One bounded native segment per fresh interpreter; full checker is separate."""
from pathlib import Path
import json,sys,hashlib,os
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'technical44_preparation'
def verify():
 release=json.loads((HERE/'EXECUTION_RELEASE.json').read_bytes())
 for ref in release['pins']:
  p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'RUNTIME_RELEASE_DRIFT'
 source=json.loads((PREP/'PREPARATION_RELEASE.json').read_bytes())
 for ref in source['pins']:
  p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'PREPARATION_RELEASE_DRIFT'
 return release
if __name__=='__main__':
 release=verify();kind,task=sys.argv[1:];assert kind=='compute';native=int(task.split('_')[0]);sys.path.insert(0,str(PREP));import adapter
 plan,_=adapter.load_plan();s=plan['source_map'][str(native)];assert not s['retained'] and s['budget']==dict(output_bytes=256<<20,rss_bytes=1<<30,threads=2,max_new_blocks=12,disk_reserve_bytes=8<<30)
 result=adapter.compute_one_native(native,max_new=12);out=HERE/'segments';out.mkdir(exist_ok=True)
 with (out/(task+'.json')).open('x') as f:json.dump(dict(native=native,task=task,pid=os.getpid(),result=result,independent_sample_acceptance=False,effects=False),f,ensure_ascii=False,indent=2)
