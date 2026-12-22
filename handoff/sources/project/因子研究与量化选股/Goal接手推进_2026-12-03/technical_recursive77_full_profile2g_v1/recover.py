from pathlib import Path
import sys,os
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
def main(own):
 kind,task=sys.argv[1:];api.release();ns,p,proof=api.bound();assert Path(own)==api.scope()and task==p['task']and kind in ['compute','storage'];api.selection(kind,p);r=ns[kind](p);r.update(pid=os.getpid(),resource_profile=api.doc(H/'PLAN.json')['resource_profile'],resource_binding=proof,full77_recomputed_here=kind=='compute',full265_complete=False);api.save(Path(own)/('NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'),r);print(r['status'])
if __name__=='__main__':raise SystemExit('EXACT_NATIVE_STUB_ONLY')
