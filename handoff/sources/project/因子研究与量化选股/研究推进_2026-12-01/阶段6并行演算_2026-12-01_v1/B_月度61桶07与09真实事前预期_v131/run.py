"""Bind the original, pinned B127 serial runner to this exclusive log directory."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
ORIGINAL = HERE.parent / 'B_月度61桶05与06真实事前预期_v127' / 'run_expectations.py'
ORIGINAL_PIN = (5384, '845ae14a463ee697e1332dd6b2fa62d2834a2cf4e5b326fe987060a383476d35')
INDEX = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/B114月度61桶07与09事前独立预期串行放行索引_v1.json')
INDEX_SHA = 'b512a3b3cf1997b555625cca5e7a27e62104a5cbddd164f08c4bc6f13264f7a9'


def main():
    if sys.argv[1:] != [str(INDEX), INDEX_SHA]:
        raise SystemExit('B131_EXACT_ROOT_INDEX_AND_SHA')
    source = ORIGINAL.read_bytes()
    if (len(source), sha256(source).hexdigest()) != ORIGINAL_PIN:
        raise SystemExit('B131_EXACT_B127_SERIAL_IMPLEMENTATION')
    runner = ModuleType('b127_frozen_serial_runner')
    runner.__file__ = str(ORIGINAL)
    exec(compile(source, str(ORIGINAL), 'exec'), vars(runner))
    runner.HERE = HERE
    return runner.main(INDEX, INDEX_SHA)


if __name__ == '__main__':
    raise SystemExit(main())
