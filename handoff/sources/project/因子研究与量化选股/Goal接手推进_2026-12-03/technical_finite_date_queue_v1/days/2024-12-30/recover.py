from pathlib import Path
import sys,runpy
H=Path(__file__).resolve().parents[2];sys.path.insert(0,str(H));sys.argv.append(str(Path(__file__).resolve().parent));runpy.run_path(str(H/'recover.py'),run_name='__main__')
