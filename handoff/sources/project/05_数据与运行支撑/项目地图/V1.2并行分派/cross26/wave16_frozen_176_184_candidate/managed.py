"""Wave16 actual-parent, short-slot and release routing from the accepted Cross26 Wave15."""
from hashlib import sha256

import custody


ORIGINAL = custody.WAVE15 / "run.py"
DIGEST = "654c6eb5f3339884e248d3df5c90fcb3b84aaefc537cfc2b085767b163bfb23c"
raw = ORIGINAL.read_bytes()
custody.need(sha256(raw).hexdigest() == DIGEST, "PINNED_ORIGINAL_CROSS15_SUPERVISOR_DRIFT")
source = raw.decode()
for old, new in (
    ("import gate as g", "import custody as g"),
    ('g.READ_ONLY / "NEXT_BATCH.json"', 'g.RECEIPT'),
    ("cross26_wave15_2016_00_offsets160_168_run_", "cross26_wave16_2016_00_offsets176_184_run_"),
    ('"remaining_segments": 5, "remaining_keys": 77974, "remaining_state_samples": 108',
     '"remaining_segments": 4, "remaining_keys": 61334, "remaining_state_samples": 95'),
):
    custody.need(source.count(old) == 1, "ORIGINAL_CROSS15_REUSE_POINT_DRIFT:" + old)
    source = source.replace(old, new)
source = source.replace("CROSS160", "CROSS176").replace("CURRENT_FISCAL120", "CURRENT_FISCAL122")
exec(compile(source, str(ORIGINAL), "exec"))
