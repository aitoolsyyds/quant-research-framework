from pathlib import Path
import sys,runpy
from work import verify,H
phase,task=sys.argv[1:];verify();sys.argv=[str(H/'work.py'),phase,task];runpy.run_path(str(H/'work.py'),run_name='__main__')
