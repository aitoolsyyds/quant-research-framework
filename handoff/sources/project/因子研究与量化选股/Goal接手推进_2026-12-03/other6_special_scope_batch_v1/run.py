from pathlib import Path
import json,hashlib,ast,importlib.util,fcntl
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_full_history_preparation_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_bounded_phase',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;code=code.replace(old,'cap=1<<30');exec(compile(code,str(source)+':oneGiB_metadata_preparation','exec'),vars(s))
pins=[pin(p) for p in [source,PREP/'prepare_special_buckets_v1.py',PREP/'ALL_SCOPE_READY.json',PREP/'CACHE64_METADATA.json',HERE/'recover.py',HERE.parent/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json',HERE.parent/'other6_special_overlay_input_v1/INPUT_READY.json',HERE.parent/'other6_special_overlay_input_v1/MERGE_READBACK.json']]
def verify():
 for r in pins:assert pin(Path(r['path']))==r,'SCOPE_PREPARATION_SOURCE_DRIFT'
def main():
 with (HERE/'writer.lock').open('x') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);verify();(HERE/'RELEASE.json').write_text(json.dumps(pins,indent=2))
  jobs=json.loads((PREP/'ALL_SCOPE_READY.json').read_bytes())['records'];done=[]
  for job in jobs:
   if job['bucket'] not in {27,30} or job['status']=='ALREADY_FORMALLY_ACCEPTED_DO_NOT_RECOMPUTE':continue
   task=job['task'];own=PREP/task/'execution_v1';verify()
   reused=own.exists()
   if not reused:s.phase(task,'prepare')
   ready=json.loads((own/'READY.json').read_bytes());assert ready['full_keys']==job['keys'] if 'keys' in job else True
   for key in ['first_bucket_plan','sample_plan','targets']:
    ref=ready[key];assert pin(Path(ref['path']))==ref
   frozen=json.loads(Path(job['scope']['path']).read_bytes());assert pin(Path(job['scope']['path']))==job['scope'] and ready['full_keys']==frozen['keys'];sample=json.loads(Path(ready['sample_plan']['path']).read_bytes());assert sample['samples']==frozen['samples']
   done.append(dict(task=task,keys=ready['full_keys'],samples=sample['sample_count'],ready=pin(own/'READY.json'),reused=reused))
   tmp=HERE/'PROGRESS.tmp';tmp.write_text(json.dumps(done,ensure_ascii=False,indent=2));tmp.replace(HERE/'PROGRESS.json')
  (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='ORDINARY_SCOPE_METADATA_PREPARATION_DONE_NOT_COMPUTED',scopes=len(done),keys=sum(r['keys'] for r in done),quote_payload_opens=0,effects=False),indent=2))
if __name__=='__main__':main()
