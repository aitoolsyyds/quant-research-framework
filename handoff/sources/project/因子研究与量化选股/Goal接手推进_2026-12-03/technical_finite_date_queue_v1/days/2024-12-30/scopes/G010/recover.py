from pathlib import Path
import sys
p=Path(__file__).resolve().parent;H=p.parents[3];sys.path.insert(0,str(H));import parameter
a=parameter.api_for(p.parents[1])
for r in a.doc(p/'CODE_RELEASE.json')['pins']:a.checked(r)
a.main(p)
