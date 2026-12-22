"""Reuse D101 structural product verifier with D103 identity, count and ledger."""
import hashlib
from pathlib import Path
from types import ModuleType

from run_flow import H,D101,D101_SHA,metadata,require


def pin(p,body):
    return dict(path=str(p),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())


def bound(expected):
    p=Path(expected['path'])
    data=p.read_bytes()
    require(p==p.resolve() and pin(p,data)==expected,'D103_STRUCTURE_READER_PIN')
    return data


def main():
    m,_=metadata(D101/'delivery_manifest.json',D101_SHA)
    p=m['own_members']['verify_delivery.py']
    src=bound(p).decode()
    old='from run_balance import H,pin,bound'
    require(src.count(old)==1,'D103_STRUCTURE_IMPORT_SITE')
    src=src.replace(old,'').replace('D101_','D103_').replace('121730','194250')
    module=ModuleType('_d103_d101_verify')
    vars(module).update(H=H,pin=pin,bound=bound)
    exec(compile(src,p['path']+':D103_STRUCTURE_SCOPE','exec'),module.__dict__)
    module.main()


if __name__=='__main__':
    main()
