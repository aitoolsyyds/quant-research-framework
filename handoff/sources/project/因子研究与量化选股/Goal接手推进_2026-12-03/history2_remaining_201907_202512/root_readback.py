"""Read back completed original wave receipts and every committed payload; no calculation."""
from pathlib import Path
import json,hashlib,datetime
HERE=Path(__file__).resolve().parent
def load(p):return json.loads(p.read_bytes())
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 for name,digest in load(HERE/'SOURCE_PINS.json').items():assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'SOURCE_DRIFT'
 records=[]
 for wave in load(HERE/'PLAN.json')['waves']:
  native=HERE/'native'/wave['tag'];end=native/'check.exit.json'
  if not end.exists():continue
  receipts=[]
  for phase in ['prepare','expected','compute','check']:
   a=native/(phase+'.launch.json');z=native/(phase+'.exit.json');launch=load(a);exit=load(z)
   assert launch['pid']==exit['pid'] and launch['identity']==exit['identity']
   assert launch['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),phase,wave['tag']]
   assert type(exit['native_exit']) is int and exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT'
   assert launch['rss_cap']==(3 if phase=='compute' else 2)*2**30 and exit['peak_sampled_rss']<=launch['rss_cap']
   receipts.extend([pin(a),pin(z)])
  root=HERE/'runs'/wave['tag']/'calculation';expected=load(root/'EXPECTED_READY.json');made=load(root/'COMPUTE_COMMIT.json');checked=load(root/'COMPARISON_READY.json')
  assert checked['status']=='CHECKED' and checked['differences']==[] and checked['effects'] is False
  assert set(checked['report'])==set(made['members'])==set(expected['members'])==set(wave['months'])
  assert made['rows']==wave['keys']==sum(r['rows'] for r in checked['report'].values())
  assert checked['pid']==load(native/'check.launch.json')['pid'] and made['pid']==load(native/'compute.launch.json')['pid'] and expected['pid']==load(native/'expected.launch.json')['pid']
  payloads=[]
  for month in wave['months']:
   pairs=[(root/'expected'/(month+'.json.gz'),expected['members'][month])]+[(root/'compute'/(month+'.'+kind+'.json.gz'),ref) for kind,ref in made['members'][month].items()]
   for path,ref in pairs:
    actual=pin(path);assert actual['bytes']==ref['bytes'] and actual['sha256']==ref['sha256'],'PAYLOAD_DRIFT';payloads.append(actual)
  records.append(dict(tag=wave['tag'],keys=wave['keys'],samples=sum(r['samples'] for r in checked['report'].values()),finite_samples=sum(r['finite_compared'] for r in checked['report'].values()),states={month:r['states'] for month,r in checked['report'].items()},receipts=receipts,payloads=payloads,manifests=[pin(root/n) for n in ['EXPECTED_READY.json','COMPUTE_COMMIT.json','COMPARISON_READY.json']]))
 report=dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='ROOT_COMPLETED_WAVE_RECEIPTS_AND_PAYLOADS_READ_BACK_NOT_FORMAL_POSTING',waves=len(records),keys=sum(r['keys'] for r in records),samples=sum(r['samples'] for r in records),finite_samples=sum(r['finite_samples'] for r in records),records=records,all_keys_independent_arithmetic=False,full_reference_pool_confirmed=False,effects=False)
 (HERE/'ROOT_COMPLETED_READBACK.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in report.items() if k!='records'},ensure_ascii=False))
if __name__=='__main__':main()
