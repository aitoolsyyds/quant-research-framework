from pathlib import Path
import sys,json,os
HERE=Path(__file__).resolve().parent;META=HERE.parent/'technical2011_bucket44_v1'
sys.path.insert(0,str(META));import adapter
if __name__=='__main__':
 kind,task=sys.argv[1:];native=int(task.split('_')[0]);assert native in {j['native'] for j in json.loads((HERE/'QUEUE.json').read_text())['jobs']}
 if kind=='compute':
  result=adapter.compute(native);out=HERE/'segments';out.mkdir(exist_ok=True)
  with (out/(task+'.json')).open('x') as f:json.dump(dict(pid=os.getpid(),native=native,result=result,effects=False),f,indent=2)
 elif kind=='check':print(json.dumps(adapter.check(native,allow_empty=True),ensure_ascii=False))
 else:raise ValueError('Unknown phase')
