"""Reuse B121's pinned public metadata generator with this directory as output."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
BASE=HERE.parent/'B_MONTH61后续波通用票据与05_06准备_v121'/'prepare_axes.py'
PIN=(6283,'77aa8178e7726ab10b20710cedfba04768cb6387ab00868b355a7ae325f341d0')


def main():
    config=HERE/'scope_10_11_config.json'
    if sys.argv[1:] != [str(config)]:
        raise SystemExit('B133_EXACT_PUBLIC_CONFIG')
    source=BASE.read_bytes()
    if (len(source),sha256(source).hexdigest())!=PIN:
        raise SystemExit('B133_FROZEN_B121_SOURCE')
    code=ModuleType('pinned_b121_public_axes')
    code.__file__=str(BASE)
    exec(compile(source,str(BASE),'exec'),vars(code))
    code.HERE=HERE
    code.main(config)


if __name__=='__main__':
    main()
