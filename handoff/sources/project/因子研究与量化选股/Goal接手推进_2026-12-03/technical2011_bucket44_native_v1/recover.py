from pathlib import Path
import json,sys,os
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'technical2011_bucket44_v1'))
import adapter
if __name__=='__main__':
 kind,task=sys.argv[1:];native=int(task.split('_')[0]);assert native==122988
 if kind=='compute':
  result=adapter.compute(native);out=HERE/'segments';out.mkdir(exist_ok=True)
  with (out/(task+'.json')).open('x') as f:json.dump(dict(pid=os.getpid(),native=native,result=result,effects=False),f,indent=2)
 elif kind=='check':print(json.dumps(adapter.check(native),ensure_ascii=False))
 else:raise ValueError('Unknown native phase')
