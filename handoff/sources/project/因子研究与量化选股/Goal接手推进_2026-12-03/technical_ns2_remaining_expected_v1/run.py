"""Seven explicit remaining independent expectations over original bounded CLI."""
from pathlib import Path
import json,subprocess,sys,fcntl,os
H=Path(__file__).resolve().parent;C=H.parent/'technical_ns2_oracle_candidate_v2';P=C.parents[2]/'.venv-qlib/bin/python'
def save(p,d):
 with p.open('x')as f:json.dump(d,f,ensure_ascii=False,indent=2)
def main():
 plan=json.loads((C/'PLAN.json').read_text());jobs=[(r,m)for r in plan['records']for m in ['ns1','ns2']if(r['bucket'],r['year'],m)!=(27,'2024','ns2')];assert len(jobs)==7
 first=C/'scopes/bucket_27/2024/ns2/native/scope/expected.exit.json';assert json.loads(first.read_text())['native_exit']==0
 with(H/'queue.lock').open('x')as owner:
  fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB);results=[]
  for r,mode in jobs:
   own=Path(r['paths'][mode]['own']);assert not(own/'native').exists()and not(own/'EXPECTED_READY.json').exists(),'PRESERVE_EXISTING_ATTEMPT'
   name=f"{r['bucket']}_{r['year']}_{mode}";argv=[str(P),'-B','-u',str(C/'run.py'),'expected',str(r['bucket']),r['year'],mode]
   with(H/(name+'.log')).open('x')as log:
    child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT);save(H/(name+'.launch.json'),dict(pid=child.pid,argv=argv));code=child.wait()
   save(H/(name+'.exit.json'),dict(pid=child.pid,cli_exit=code,source='OWN_SUBPROCESS_WAIT'))
   if code!=0:save(H/'TERMINAL_FAILED.json',dict(failed=name,completed=results,formal_credit=0));raise RuntimeError('INDEPENDENT_EXPECTED_CLI_FAILED:'+name)
   e=json.loads((own/'native/scope/expected.exit.json').read_text());receipt=json.loads((own/'NAMESPACE_EXPECTED_RECEIPT.json').read_text());assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and receipt['native_pid']==e['pid']and receipt['numeric_case_denominator']==r['paths'][mode]['cases']
   results.append(dict(bucket=r['bucket'],year=r['year'],mode=mode,cases=receipt['numeric_case_denominator'],native_pid=e['pid']));t=H/'PROGRESS.next.json';t.write_text(json.dumps(results,ensure_ascii=False,indent=2));os.replace(t,H/'PROGRESS.json')
  save(H/'TERMINAL.json',dict(status='ALL7_REMAINING_INDEPENDENT_EXPECTED_NATIVE0_NOT_FACTOR_ACCEPTANCE',records=results,formal_credit=0))
if __name__=='__main__':main()
