from pathlib import Path
import sys,os
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
def main(scope):
 kind,task=sys.argv[1:];cfg,p,full,l=api.release();exact=full if kind=='merge'else p;assert task==exact['task']and Path(scope)==(api.merged_scope()if kind=='merge'else api.numerical());api.selection(kind,exact)
 if kind=='merge':r=api.merge();name='BLOCK_STORAGE_RESULT.json'
 else:
  ns,_,proof=api.bound();r=ns[kind](p);r.update(pid=os.getpid(),profile=cfg['profile'],source_proof=proof);name='NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'
 api.save(Path(scope)/name,r);api.guard(exact);print(r['keys'])
if __name__=='__main__':raise SystemExit('EXACT_SCOPE_STUB_ONLY')
