"""Reuse the pinned B133 public launcher for the 12/13 scope."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
SOURCE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_MONTH61后续10与11公开范围准备_v133')/'prepare_public.py'
data=SOURCE.read_bytes()
if (len(data),sha256(data).hexdigest())!=(868,'1ca6b78049ce12d8e4275a49c3486a603bf4d65f151c2c9e23cee34531ac6cbd'):
    raise SystemExit('Original B133 launcher changed')
anchor='scope_10_11_config.json'
text=data.decode()
if text.count(anchor)!=1:
    raise SystemExit('Exact public configuration anchor missing')
m=ModuleType('pinned_b133_public_scope')
m.__file__=str(HERE/'prepare_public.py')
exec(compile(text.replace(anchor,'scope_12_13_config.json'),str(SOURCE), 'exec'),vars(m))
m.main()
