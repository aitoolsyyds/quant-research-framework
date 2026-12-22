"""Apply the frozen B138 readback check to the single bucket 12 no-history case."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType

BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_月度61桶10与11真实事前预期_v138/check_no_history.py')
b=BASE.read_bytes()
if (len(b),sha256(b).hexdigest())!=(3057,'b7204fd69f40184aceed73144cfeb68460b3830b217e0f10ddb5a2357a40d5b1'):
    raise SystemExit('Frozen B138 readback changed')
text=b.decode()
for old,new,count in (
    ('1649','1647',1),('[10,11]','[12,13]',1),('releases[1]','releases[0]',3),
    ("{('201206',192203),('201410',193803),('202510',645579)}","{('202006',631628)}",1),
    ('len(wanted)==183','len(wanted)==61',1),
):
    if text.count(old)!=count:
        raise SystemExit('Exact recorded readback scope anchor missing')
    text=text.replace(old,new)
m=ModuleType('pinned_b138_no_history_readback')
m.__file__=str(BASE)
exec(compile(text,str(BASE),'exec'),vars(m))
m.main()
