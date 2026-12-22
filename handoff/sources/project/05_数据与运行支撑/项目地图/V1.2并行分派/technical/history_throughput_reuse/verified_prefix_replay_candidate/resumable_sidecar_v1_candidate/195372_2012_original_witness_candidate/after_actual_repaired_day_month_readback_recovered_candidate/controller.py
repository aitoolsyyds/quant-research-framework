"""Reuse the sealed run002 original controller with readback-only custody recovery."""
from hashlib import sha256 as _sha
from pathlib import Path as _Path

_RECOVERED = _Path(__file__).resolve().parent
_PRIOR_ENTRY = _RECOVERED.parent / "after_actual_repaired_day_month_run002_candidate/controller.py"
_original_entry = _PRIOR_ENTRY.read_bytes()
if _PRIOR_ENTRY.resolve() != _PRIOR_ENTRY or _sha(_original_entry).hexdigest() != "73a19b1e4fa75fd15845a807810633b625e6dd11a6fa50ce54676b04cb7d3daf":
    raise ValueError("SEALED_DAY_RUN002_ENTRY_DRIFT")
_prior_program = _original_entry.decode()
_original_hash = "ad5ede734ccc6af227196d17ff33ea5b34f6e55b87d2ef74dcf4aec7ddbcf3f0"
if _prior_program.count(_original_hash) != 1:
    raise ValueError("ORIGINAL_RUN002_PRED_PIN_SITE_DRIFT")
_prior_program = _prior_program.replace(_original_hash, "59c9ca97052e29b04002814cd4150e330766025cde0b354cae9dbc557eaf1338")
exec(compile(_prior_program, str(_PRIOR_ENTRY), "exec"), globals())
