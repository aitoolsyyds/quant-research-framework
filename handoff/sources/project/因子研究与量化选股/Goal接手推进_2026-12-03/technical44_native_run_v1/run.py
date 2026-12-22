"""Reuse existing live resource supervision, exactly1GiB per original native segment."""
from pathlib import Path
import json,sys,ast,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'technical44_preparation'
sys.path.insert(0,str(HERE));from recover import verify

def main():
 verify();source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_technical_segment_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
 raw=source.read_bytes();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase'];body=ast.get_source_segment(raw.decode(),node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert body.count(needle)==1;body=body.replace(needle,'cap=1<<30');exec(compile(body,str(source)+':exact1GiBresource','exec'),vars(s))
 sys.path.insert(0,str(PREP));import adapter
 plan,_=adapter.load_plan();jobs=sorted(plan['jobs'],key=lambda j:(len(j['dates']),j['native']));progress=[]
 for job in jobs:
  native=job['native'];segments=(len(job['dates'])+3)//4
  for attempt in range(1,(segments+11)//12+1):
   verify();task=f'{native}_segment{attempt:03d}';s.phase(task,'compute');r=json.loads((HERE/'segments'/(task+'.json')).read_bytes());progress.append(dict(native=native,segment=attempt,complete=r['result']['complete']))
   (HERE/'PROGRESS.json').write_text(json.dumps(progress,indent=2))
   if r['result']['complete']:break
  assert r['result']['complete'],'NATIVE_NOT_COMPLETE_AFTER_EXACT_SEGMENTS'
 (HERE/'COMPUTE_TERMINAL.json').write_text(json.dumps(dict(status='43_NATIVE_COMPUTATIONS_COMPLETE_NOT_INDEPENDENTLY_ACCEPTED',natives=43,effects=False),indent=2))
if __name__=='__main__':main()
