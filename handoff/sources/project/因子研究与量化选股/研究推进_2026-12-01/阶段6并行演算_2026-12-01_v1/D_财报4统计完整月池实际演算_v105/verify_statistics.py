"""Reuse structural verification for the four statistics outputs without oracle data."""
import hashlib
import json
from pathlib import Path
from types import ModuleType

from run_statistics import H,pinned,require

D101=H.parent/'D_财报47完整月池实际演算_v101'
SHA='48987ccb0e51b8727b4939da22990f5cf140bdf8f631a948f7819e3e3bd59da7'


def pin(p,raw):
    return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def main():
    raw=(D101/'delivery_manifest.json').read_bytes()
    require(hashlib.sha256(raw).hexdigest()==SHA,'D105_STRUCTURE_MANIFEST')
    binding=json.loads(raw)['own_members']['verify_delivery.py']
    src=pinned(binding).decode()
    old='from run_balance import H,pin,bound'
    require(src.count(old)==1,'D105_STRUCTURE_SCOPE_ADAPTER')
    src=src.replace(old,'').replace('D101_','D105_').replace('121730','10360')
    namespace=ModuleType('_d105_d101_structure')
    vars(namespace).update(H=H,pin=pin,bound=pinned)
    exec(compile(src,binding['path']+':D105_STRUCTURAL_SCOPE','exec'),namespace.__dict__)
    namespace.main()


if __name__=='__main__':
    main()
