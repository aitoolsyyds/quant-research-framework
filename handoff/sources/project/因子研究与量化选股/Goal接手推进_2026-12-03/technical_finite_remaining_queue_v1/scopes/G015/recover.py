from pathlib import Path
import sys
H=Path(__file__).resolve().parents[2];sys.path.insert(0,str(H));import api
for r in api.doc(Path(__file__).with_name('CODE_RELEASE.json'))['pins']:api.checked(r)
if __name__=='__main__':api.main(Path(__file__).resolve().parent)
