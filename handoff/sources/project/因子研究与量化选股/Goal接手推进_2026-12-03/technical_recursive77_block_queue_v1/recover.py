from pathlib import Path
import sys,os,json
for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
import api

def main(scope):
 kind,task=sys.argv[1:];p,row=api.view(scope);assert task==p['task']
 if kind=='compute':
  ns,proof=api.bound(scope);r=ns['compute'](p);r['parameter_binding']=proof;api.save(scope/'NUMERICAL_RESULT.json',r)
 elif kind=='storage':
  import storage;r=storage.store(scope,p);api.save(scope/'STORAGE_RESULT.json',r)
 elif kind=='merge':
  import merge;r=merge.merge(scope,p);api.save(scope/'BLOCK_STORAGE_RESULT.json',r)
 else:raise ValueError(kind)
 api.annual_guard(p);print(json.dumps(dict(pid=os.getpid(),kind=kind,keys=r['keys'])))
