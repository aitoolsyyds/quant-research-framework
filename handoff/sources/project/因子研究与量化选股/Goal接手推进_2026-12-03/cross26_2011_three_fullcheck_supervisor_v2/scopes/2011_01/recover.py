from pathlib import Path
import sys
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H.parents[1]))
from binding import bind
if __name__=='__main__':bind(H)['recover_main']()
