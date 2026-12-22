"""Use the frozen B138/B127 serial launcher with the approved12/13 identity."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType

HERE=Path(__file__).resolve().parent
PREVIOUS=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_月度61桶10与11真实事前预期_v138')/'run.py'
INDEX=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/B141月度61桶12与13事前独立预期串行放行索引_v1.json')
SHA='a918303532b2bb14b99aa8ec86a9dd819334806a407493af7b553960b01ab424'

def main():
    raw=PREVIOUS.read_bytes()
    if (len(raw),sha256(raw).hexdigest())!=(1943,'9a84e282d3f03c263186d9e3b848f85a9a41621695f071847e68c4164a4dff72'):
        raise SystemExit('Original B138 launcher changed')
    src=raw.decode()
    if src.count("'B138_'")!=1:
        raise SystemExit('Exact verification status anchor missing')
    m=ModuleType('pinned_b138_serial_launcher')
    m.__file__=str(PREVIOUS)
    exec(compile(src.replace("'B138_'","'B145_'"),str(PREVIOUS),'exec'),vars(m))
    m.HERE,m.INDEX,m.SHA=HERE,INDEX,SHA
    return m.main()

if __name__=='__main__':
    raise SystemExit(main())
