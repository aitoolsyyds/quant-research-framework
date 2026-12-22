from pathlib import Path
import sys,json
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H.parents[1]));import bridge as b
a=b.api(H.name);assert sys.argv[1:]==['check',a.NATIVE_TASK];print(json.dumps(b.check(H.name)))
