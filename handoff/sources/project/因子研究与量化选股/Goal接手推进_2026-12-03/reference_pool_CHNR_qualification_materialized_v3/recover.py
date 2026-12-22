"""Own absolute-file dispatch survives dependency sys.path changes."""
import sys
from pathlib import Path
from common import TASK,H,A
def dispatch_module(kind):
 files={'test':'tests.py','produce':'materialize.py','check':'check_materialized.py'}
 if kind not in files:raise ValueError('UNKNOWN_QUALIFICATION_PHASE')
 module=A.load('_chnr_materialized_own_'+kind,H/files[kind])
 assert Path(module.__file__).resolve()==(H/files[kind]).resolve(),'WRONG_PHASE_MODULE_ORIGIN'
 return module
def main():
 assert len(sys.argv)==3 and sys.argv[2]==TASK
 kind=sys.argv[1];module=dispatch_module(kind)
 (module.main if kind=='test' else module.run)()
if __name__=='__main__':main()
