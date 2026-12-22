"""Bind the frozen D118 metadata-only readback to the D120 batch."""
from pathlib import Path
from types import ModuleType
import hashlib
import sys

H=Path(__file__).resolve().parent
SRC=H.parent/'D_财报201004与201005实际计算_v118'/'readback_adapter.py'
SHA='a45bb4729697ead63221fbc4b7db83b9b1fcc0bc21bd512ce1b846d56909a37c'


def load(name):
    b=SRC.read_bytes()
    assert hashlib.sha256(b).hexdigest()==SHA
    source=b.decode()
    substitutions={
      'b201004_201005_v1':'b201006_201007_v1',
      '201004与201005':'201006与201007',
      '3596a43d1fc8b5c2033e6e0bbf0ffc5b5c3ad1b8a62878db638407f713ebf833':
          '0ffde62d4bd8209b7ff0cba66c298e43f1d80a55a60623f3c44d3e91a0bf68f0',
      '76783':'81015',
      "('201004','201005')":"('201006','201007')",
      '831546':'826848',
      "'D118_'":"'D120_'",
    }
    for before,after in substitutions.items():
        assert source.count(before)==(2 if before=='831546' else 1),before
        source=source.replace(before,after)
    doc=ModuleType(name)
    doc.__file__=str(H/'readback_reuse.py')
    exec(compile(source,str(SRC),'exec'),vars(doc))
    return doc


if __name__=='__main__':
    if sys.argv[1:]==['--verify-control']:
        reporter=load('_d120_metadata').adapt()
        p,_,r=reporter.read_control()
        print('D120_BOUND_READBACK',p['month_keys'],reporter.PERIODS,r['sha256'])
    else:
        assert sys.argv[1:]==[]
        load('__main__')
