"""Reuse the sealed V2 controller and original A/B with the repaired predecessor reader."""
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_V3 = _Path(__file__).resolve().parent
_V2_SOURCE = _V3.parent / "after_cross016_024_candidate/controller.py"
_raw = _V2_SOURCE.read_bytes()
if _V2_SOURCE.resolve() != _V2_SOURCE or _sha(_raw).hexdigest() != "02113e73e4d9d29fe19987be8dd7b4672ecf778bc924762e87c7268012d0e595":
    raise ValueError("EXACT_195372_V2_CONTROLLER_SOURCE_DRIFT")
_program = _raw.decode()
_old = "ece0909d3403226c6d52f7aff6f266dba31d9e9231d8057d1e33186927274c57"
if _program.count(_old) != 1:
    raise ValueError("ORIGINAL_195372_V2_PREDECESSOR_PIN_SITE_CHANGED")
_program = _program.replace(_old, "0ae829100f4e59633446828259ddf145967bf13619bd18ce082d8d097c8618e0")
exec(compile(_program, str(_V2_SOURCE), "exec"), globals())
