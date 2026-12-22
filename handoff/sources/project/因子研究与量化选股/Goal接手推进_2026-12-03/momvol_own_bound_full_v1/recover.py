from shared import *
import sys,runpy
verify();sys.argv=[str(H/'work.py'),*sys.argv[1:]];runpy.run_path(str(H/'work.py'),run_name='__main__')
