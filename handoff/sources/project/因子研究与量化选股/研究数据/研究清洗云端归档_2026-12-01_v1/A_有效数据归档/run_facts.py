from pathlib import Path
import os,sys,json
here=Path(__file__).resolve().parent
plan=json.loads((here/'package_plan.json').read_text())
args=[sys.executable,str(here/'pack.py')]
for p in plan['packages']:
 if p['role']=='facts':args+=['--package',p['package_id']]
os.execv(sys.executable,args)
