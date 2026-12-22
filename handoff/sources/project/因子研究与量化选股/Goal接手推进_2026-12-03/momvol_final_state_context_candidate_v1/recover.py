import sys,runpy
from pathlib import Path
TASK='momvol.final.state.full489677'
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[2]==TASK and sys.argv[1]in ['collect','expected','produce','check']
 sys.argv=[str(Path(__file__).with_name('context.py')),sys.argv[1]];runpy.run_path(sys.argv[0],run_name='__main__')
