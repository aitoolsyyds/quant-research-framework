from pathlib import Path
import sys,json
H=Path(__file__).absolute().parents[2];sys.path.insert(0,str(H));import entry as E
assert len(sys.argv)==3;print(json.dumps(E.dispatch('2014',*sys.argv[1:]),ensure_ascii=False))
