"""Read-only conservative RSS admission; no signals, no budget reset."""
import subprocess,json,time,shutil,os
from pathlib import Path
G=Path(__file__).resolve().parent.parent
LIMIT=18*(1<<30);DISK=40*(1<<30)
def allowed(pressure,cpu,rss,reservation,free):
 return pressure==1 and len(cpu)==3 and max(cpu)<=1650 and rss>=0 and reservation>0 and rss+reservation<=LIMIT and free>=DISK

def sample():
 pressure=int(subprocess.check_output(['sysctl','-n','kern.memorystatus_vm_pressure_level'],text=True))
 raw=subprocess.check_output(['ps','-axo','pid=,ppid=,rss=,%cpu=,command='],text=True);rows={}
 for line in raw.splitlines():
  p,pp,r,c,cmd=line.strip().split(None,4);rows[int(p)]=(int(pp),int(r)*1024,float(c),cmd)
 # Conservative superset: every Python process (even unrelated), all project
 # command lines and their descendants. Do not infer missing processes as zero.
 selected={p for p,(_,_,_,cmd) in rows.items()if 'python'in cmd.lower()or str(G.parent.parent)in cmd}
 while True:
  new=selected|{p for p,(pp,*_)in rows.items()if pp in selected}
  if new==selected:break
  selected=new
 return dict(at=time.time(),pressure=pressure,cpu=sum(r[2]for r in rows.values()),rss=sum(rows[p][1]for p in selected),selected_pids=sorted(selected),free=shutil.disk_usage(G).free,rss_policy='conservative_all_python_plus_project_and_descendants',own_pid=os.getpid())

def wait(control,reservation):
 while True:
  snapshots=[]
  for i in range(3):
   snapshots.append(sample())
   if i<2:time.sleep(5)
  pressure_ok=all(s['pressure']==1 for s in snapshots);cpu=[s['cpu']for s in snapshots];rss=max(s['rss']for s in snapshots);free=min(s['free']for s in snapshots)
  ok=pressure_ok and allowed(1,cpu,rss,reservation,free)
  note=dict(snapshots=snapshots,reservation_bytes=reservation,aggregate_plus_reservation=rss+reservation,allowed=ok,wait_does_not_reset_actual_compute_charge=True)
  with(control/'RESOURCE_WINDOWS.jsonl').open('a')as f:f.write(json.dumps(note)+'\n')
  if ok:return note
  time.sleep(30)
