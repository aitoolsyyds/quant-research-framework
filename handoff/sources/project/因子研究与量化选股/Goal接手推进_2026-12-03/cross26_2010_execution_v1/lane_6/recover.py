from pathlib import Path
import sys,json
HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(HERE.parent));import scope_execution as x
kind,task=sys.argv[1:];parts=task.split('.');assert len(parts)==3 and parts[0]=='cross26' and parts[2]=='2010';bucket=int(parts[1])
if kind=='compute':print(json.dumps(x.compute(bucket,HERE),ensure_ascii=False))
elif kind=='check':print(json.dumps(x.check(bucket,HERE,task),ensure_ascii=False))
else:raise ValueError(kind)
