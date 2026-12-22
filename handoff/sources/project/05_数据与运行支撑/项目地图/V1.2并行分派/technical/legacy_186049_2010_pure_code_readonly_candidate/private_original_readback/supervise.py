"""Supervise the bounded original witness process, from the proven owner implementation."""
from hashlib import sha256
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1]/"history_throughput_reuse/verified_prefix_replay_candidate/resumable_sidecar_v1_candidate"
SOURCE = DONOR/"188096_2010_original_witness_candidate/supervise.py"
raw = SOURCE.read_bytes()
assert sha256(raw).hexdigest() == "5d29050872d2cb6201fc0b39941a4209fa6a251464c5295b3f7657afcf842507"
sys.path.insert(0, str(DONOR))
text = raw.decode()
for old, new, count in (("== 22", "== 12", 2), ("27808", "14220", 2),
                        ("ALL_22_COMMITTED_BLOCKS_ARE_REQUIRED", "ALL_12_COMMITTED_BLOCKS_ARE_REQUIRED", 1)):
    assert text.count(old) == count
    text = text.replace(old, new)
exec(compile(text, str(SOURCE), "exec"), globals())
