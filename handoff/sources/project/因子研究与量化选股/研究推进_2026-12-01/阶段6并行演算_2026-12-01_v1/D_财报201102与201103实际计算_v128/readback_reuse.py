"""Bind the frozen D118 metadata-only readback to the D128 batch."""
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
      'b201004_201005_v1':'b201102_201103_v1',
      'D117财报201004与201005实际计算放行_v1.json':'D117财报201102与201103双月实际计算放行_v1.json',
      '3596a43d1fc8b5c2033e6e0bbf0ffc5b5c3ad1b8a62878db638407f713ebf833':
          '8ce265f9195b90998f0fb43e8724aad5dd69cfcadd4f851e12ba385d3b309733',
      '76783':'303',
      "('201004','201005')":"('201102','201103')",
      '831546':'800442',
      "'D118_'":"'D128_'",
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
        reporter=load('_d128_metadata').adapt()
        p,_,r=reporter.read_control()
        print('D128_BOUND_READBACK',p['month_keys'],reporter.PERIODS,r['sha256'])
    else:
        assert sys.argv[1:]==[]
        load('__main__')
