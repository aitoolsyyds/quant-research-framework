from pathlib import Path
import sys,json
import api
HERE=Path(__file__).resolve().parent

def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['compute','storage'];p=api.preflight(HERE);assert sys.argv[2]==p['task'];ns,proof=api.bound(HERE);kind=sys.argv[1];r=ns[kind](p)
 if kind=='storage':
  import capacity;r['full_block_capacity']=capacity.audit(p,r,HERE)
 r['parameter_binding']=proof;api.save(HERE/('NUMERICAL_RESULT.json'if kind=='compute'else'STORAGE_RESULT.json'),r);api.annual_guard(p);print(json.dumps(r))
if __name__=='__main__':main()
