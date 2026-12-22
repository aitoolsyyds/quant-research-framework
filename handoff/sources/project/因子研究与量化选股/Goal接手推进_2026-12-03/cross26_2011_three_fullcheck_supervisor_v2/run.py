from pathlib import Path
import sys
from binding import bind
H=Path(__file__).resolve().parent
assert len(sys.argv)==3 and sys.argv[1] in ['preflight','wait-check','check'] and sys.argv[2] in ['2011_01','2011_02','2011_03']
r=bind(H/'scopes'/sys.argv[2]);sys.argv=[str(H/'run.py'),sys.argv[1]]
r['run']['main']()
