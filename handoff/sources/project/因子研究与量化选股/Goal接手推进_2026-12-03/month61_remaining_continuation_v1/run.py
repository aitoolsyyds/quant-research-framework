"""Continue only untouched original annual tasks, preserving all previous attempts."""
from pathlib import Path
import importlib.util,json,os,sys,fcntl,signal,hashlib
H=Path(__file__).resolve().parent;OLD=H.parent/'month61_remaining_native'
sp=importlib.util.spec_from_file_location('_original_month_queue',OLD/'run.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);s=m.s

def plan():
 q=json.loads((H/'QUEUE.json').read_text())
 for ref in q['pins']:m.checked(ref)
 assert len(q['jobs'])==631 and len({j['scope']for j in q['jobs']})==631
 assert not set(q['excluded_attempted'])&{j['scope']for j in q['jobs']}
 for j in q['jobs']:
  m.checked(j['plan']);n=json.loads(Path(j['plan']['path']).read_text())
  assert n['task']['id']==j['scope'] and n['task']['dependencies']==[]
  assert n['work_resource']['rss_bytes']==2<<30 and n['check_resource']['rss_bytes']==1<<30
 return q

def main():
 assert sys.argv[1:]in[['preflight'],['run']];q=plan()
 if sys.argv[1:]==['preflight']:
  for j in q['jobs']:
   n=json.loads(Path(j['plan']['path']).read_text())
   assert not(OLD/(j['scope']+'.native_run')).exists() and not(OLD/'native_state/attempts'/j['scope']).exists()
   assert all(not Path(p).exists()for p in n['task']['outputs'])
  print(json.dumps(dict(scopes=631,keys=q['keys'],source_attempts_preserved=101,production_calls=0)));return
 with (OLD/'continuation_owner.lock').open('a')as owner:
  fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB)
  assert not(H/'STARTED.json').exists(),'NO_BLIND_REPLAY'
  s.write_marker(H/'STARTED.json',dict(pid=os.getpid(),scopes=631,effects=False));results=[]
  for j in q['jobs']:
   m.checked(j['plan']);n=json.loads(Path(j['plan']['path']).read_text());s.ID=j['scope'];s.HERE=OLD/(s.ID+'.native_run');s.HERE.mkdir()
   record=dict(scope=s.ID,runner_pid=os.getpid(),effects=False,sqlite_written=False)
   try:
    for phase in ['compute','check']:
     for ref in n['task']['inputs']+n['code_pins']:m.checked(ref)
     with(s.HERE/(phase+'.lock')).open('xb')as lease:
      fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);receipt=s.phase(OLD/'native_state',n,phase,lease.fileno())
     if phase=='check':identity=s.checked_receipt(receipt,n)
    record.update(status='NATIVE_COMPUTE_AND_CHECK_PASSED',receipt=str(receipt),output_identity=identity)
   except Exception as error:record.update(status='NOT_PASSED_ISOLATED',error=repr(error))
   s.write_marker(s.HERE/'TERMINAL.json',record);results.append(record)
   temp=H/'PROGRESS.tmp';temp.write_text(json.dumps(results,ensure_ascii=False,indent=2));os.replace(temp,H/'PROGRESS.json')
   if record['status']!='NATIVE_COMPUTE_AND_CHECK_PASSED':break
  s.write_marker(H/'TERMINAL.json',dict(results=results,passed=sum(r['status']=='NATIVE_COMPUTE_AND_CHECK_PASSED'for r in results),scope_count=631,remaining=631-len(results),effects=False,sqlite_written=False))
if __name__=='__main__':main()
