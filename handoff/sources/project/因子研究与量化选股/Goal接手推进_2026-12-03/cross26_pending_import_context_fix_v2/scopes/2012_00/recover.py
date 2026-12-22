from pathlib import Path
import sys,json
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H.parents[1]));import fix
a=fix.B.api(H.name);assert sys.argv[1:]==['check',a.NATIVE_TASK];print(json.dumps(fix.check(H.name)))
