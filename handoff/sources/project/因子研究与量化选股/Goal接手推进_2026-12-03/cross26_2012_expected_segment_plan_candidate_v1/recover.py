from pathlib import Path
import sys,json
H=Path(__file__).absolute().parent;sys.path.insert(0,str(H));import controller as C
assert len(sys.argv)==3;print(json.dumps(C.dispatch(*sys.argv[1:]),ensure_ascii=False))
