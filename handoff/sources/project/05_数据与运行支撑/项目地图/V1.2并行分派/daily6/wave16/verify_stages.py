"""Exercise the exact six-stage V3 gate using only private synthetic input and lock paths."""
from hashlib import sha256
from pathlib import Path

source = Path(__file__).resolve().parent.with_name("wave15")/"verify_stages.py"
original = source.read_bytes()
assert sha256(original).hexdigest()=="ba127eb190e4b04579b2d35cf80e30b4a7d7cddbef2a74c57121b9f81f481d24"
program = original.decode()
for before,after in (("import launch57 as L","import launch58 as L"),
                     ("synthetic-daily-57-stage-gate","synthetic-daily-58-stage-gate")):
    assert program.count(before)==1
    program=program.replace(before,after)
exec(compile(program,__file__+":pinned_stage_successor","exec"))
