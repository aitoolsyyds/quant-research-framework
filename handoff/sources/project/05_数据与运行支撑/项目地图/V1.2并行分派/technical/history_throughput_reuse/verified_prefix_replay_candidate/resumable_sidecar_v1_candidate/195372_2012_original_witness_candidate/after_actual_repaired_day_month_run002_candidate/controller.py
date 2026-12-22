"""Run the exact V3 original lane with a mandatory repaired day/month proof."""
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_AFTER_DAY = _Path(__file__).resolve().parent
_V3_SOURCE = _AFTER_DAY.parent / "after_actual_fiscal_cross_recovery_candidate/controller.py"
_bundle = _V3_SOURCE.read_bytes()
if _V3_SOURCE.resolve() != _V3_SOURCE or _sha(_bundle).hexdigest() != "ded382e5ffb894b108ef237f9a1cc953e07af696c1cea3ec9d04339a9a94c281":
    raise ValueError("SEALED_195372_V3_CONTROLLER_DRIFT")
_basis = _bundle.decode()
_earlier_pin = "0ae829100f4e59633446828259ddf145967bf13619bd18ce082d8d097c8618e0"
if _basis.count(_earlier_pin) != 1:
    raise ValueError("ORIGINAL_DAY_PREDECESSOR_REBINDING_SITE_DRIFT")
_basis = _basis.replace(_earlier_pin, "ad5ede734ccc6af227196d17ff33ea5b34f6e55b87d2ef74dcf4aec7ddbcf3f0")
exec(compile(_basis, str(_V3_SOURCE), "exec"), globals())
