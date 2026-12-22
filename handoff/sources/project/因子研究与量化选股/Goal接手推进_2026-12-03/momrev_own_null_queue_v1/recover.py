from pathlib import Path
import sys,runpy
from evidence import H,C,task,verify_release,need
phase,name=sys.argv[1:];plan=verify_release();found=[]
for r in plan['buckets']:
 b=r['bucket']
 if b!=0 and name==task(b)and phase=='prepare':found.append([str(C/'run.py'),'prepare',str(b)])
 for i in range(len(r['batch_counts'])):
  if (b,i)!=(0,0)and name==task(b,i)and phase in ['expected','produce','check']:found.append([str(C/'run.py'),phase,str(b),'--batch',str(i)])
need(len(found)==1,'EXACT_PLANNED_NATIVE_TASK');sys.path.insert(0,str(C));sys.argv=found[0];runpy.run_path(str(C/'run.py'),run_name='__main__')
