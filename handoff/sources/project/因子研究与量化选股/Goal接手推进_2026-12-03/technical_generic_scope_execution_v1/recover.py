from pathlib import Path
import sys,json,os
import generic as g
def main(own):
 kind,task=sys.argv[1:];g.release();scope=g.verify_binding(own)
 if kind=='expected':
  assert task=='scope';g.bound('expected',own).main()
 elif kind in ['compute','check']:
  native=int(task.split('_')[0]);target=json.loads((own/'TARGETS.json').read_bytes());assert str(native) in target['targets'];adapter=g.bound('adapter',own)
  if kind=='compute':
   result=adapter.compute(native);out=own/'segments';out.mkdir(exist_ok=True)
   g.save(out/(task+'.json'),dict(pid=os.getpid(),native=native,result=result,effects=False))
  else:print(json.dumps(adapter.check(native,allow_empty=True)))
 else:raise ValueError(kind)
