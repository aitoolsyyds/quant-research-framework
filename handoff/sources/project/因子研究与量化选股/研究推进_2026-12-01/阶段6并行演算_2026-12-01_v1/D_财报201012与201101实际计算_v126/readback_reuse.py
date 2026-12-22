"""Bind the frozen D118 metadata-only readback to the D126 batch."""
from pathlib import Path
from types import ModuleType
import hashlib
import sys

H=Path(__file__).resolve().parent
SRC=H.parent/'D_财报201004与201005实际计算_v118'/'readback_adapter.py'
SHA='a45bb4729697ead63221fbc4b7db83b9b1fcc0bc21bd512ce1b846d56909a37c'


def load(name):
    raw=SRC.read_bytes()
    assert hashlib.sha256(raw).hexdigest()==SHA
    source=raw.decode()
    substitutions={
      'b201004_201005_v1':'b201012_201101_v1',
      'D117财报201004与201005实际计算放行_v1.json':'D117财报201012与201101双月实际计算放行_v1.json',
      '3596a43d1fc8b5c2033e6e0bbf0ffc5b5c3ad1b8a62878db638407f713ebf833':
          '9dc261678fa3de85b07a88c00bff947d6c24fd5ecabd926457b3e08c5697eeba',
      '76783':'95504',
      "('201004','201005')":"('201012','201101')",
      '831546':'803682',
      "'D118_'":"'D126_'",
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
        reporter=load('_d126_metadata').adapt()
        p,_,r=reporter.read_control()
        print('D126_BOUND_READBACK',p['month_keys'],reporter.PERIODS,r['sha256'])
    else:
        assert sys.argv[1:]==[]
        load('__main__')
