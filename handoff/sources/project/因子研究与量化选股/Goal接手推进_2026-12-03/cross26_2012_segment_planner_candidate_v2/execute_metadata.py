"""Original oneGiB native phase for metadata-only repaired planner."""
from pathlib import Path
from types import FunctionType
import sys,os,fcntl
import planner as P
H=Path(__file__).absolute().parent
if __name__=='__main__':
 P.need(len(sys.argv)==2,'EXACT_FRESH_METADATA_TARGET');target=Path(sys.argv[1]);P.need(target.is_absolute()and not target.exists(),'NO_FAILED_TARGET_OVERWRITE')
 factory=FunctionType(P.A.supervisor_factory.__code__,P.A.supervisor_factory.__globals__|dict(H=H));sup=factory(P.G/'fiscal_partial_recovery/supervise.py');sup.EXACT_ARGV=[str(P.G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(H/'planner.py'),str(target)]
 with(H/'metadata.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  sup.phase('cross26.2012.bucket00.segmentplan','metadata')
