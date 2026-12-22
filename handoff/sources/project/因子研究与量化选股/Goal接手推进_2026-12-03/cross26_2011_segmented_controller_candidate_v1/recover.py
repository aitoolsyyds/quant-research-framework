from pathlib import Path
import sys,json
H=Path(__file__).absolute().parent;sys.path.insert(0,str(H));import controller as C
C.need(len(sys.argv)==3,'PREP_PHASE_TASK');kind,task=sys.argv[1:];C.verify_release();C.dispatch(kind,task)
