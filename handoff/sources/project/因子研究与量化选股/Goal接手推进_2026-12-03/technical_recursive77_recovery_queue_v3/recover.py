"""Original compute/storage bodies, isolated output owner and small-index admission."""
from pathlib import Path
import os,sys,json
import api

def main(scope):
 assert len(sys.argv)==3 and sys.argv[1]in ['compute','storage'];p=api.preflight(scope);assert sys.argv[2]==p['task'];ns,proof=api.bound(scope);kind=sys.argv[1];r=ns[kind](p)
 if kind=='storage':
  import capacity;r['full_block_capacity']=capacity.audit(p,r,scope)
 r['parameter_binding']=proof;r['source_inheritance']=dict(inspection=api.pin(api.H/'CANONICAL_INSPECTION.json'),failed_compute=api.inspection()['old_compute_exit'],not_prior_compute_success=True)
 api.save(scope/('NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'),r);api.annual_guard(p);print(json.dumps(r))
if __name__=='__main__':main(Path(__file__).resolve().parent)
