from pathlib import Path
import sys,json,os
HERE=Path(__file__).resolve().parent
if __name__=='__main__':
 kind,task=sys.argv[1:]
 if kind=='expected':
  assert task=='scope'
  from expected import main
  main()
 else:
  import adapter
  native=int(task.split('_')[0]);assert native in {x['native'] for x in json.loads((HERE/'QUEUE.json').read_bytes())['jobs']}
  if kind=='compute':
   result=adapter.compute(native);out=HERE/'segments';out.mkdir(exist_ok=True)
   with (out/(task+'.json')).open('x') as f:json.dump(dict(pid=os.getpid(),native=native,result=result,effects=False),f,indent=2)
  elif kind=='check':print(json.dumps(adapter.check(native,allow_empty=True)))
  else:raise ValueError(kind)
