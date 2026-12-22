from pathlib import Path
import sys,os,json
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
def main():
 kind,task=sys.argv[1:];api.release();api.phase_plan(task,kind);compute,check,req,oracle,targets=api.bound()
 if kind=='compute':
  result=compute(109467);(H/'segments').mkdir(exist_ok=True);api.save(H/'segments'/(task+'.json'),dict(pid=os.getpid(),native=109467,result=result,profile=api.doc(H/'PLAN.json')['profile']))
 else:
  result=check(109467,allow_empty=False);api.save(H/'FINAL_CHECK_RESULT.json',dict(pid=os.getpid(),check=result,profile=api.doc(H/'PLAN.json')['profile']))
 api.guard(req)
if __name__=='__main__':main()
