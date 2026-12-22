"""Retarget the approved V2 independent terminal verifier to Cross096 and Fiscal 140."""
from pathlib import Path as _Path
import sys as _sys

_sys.path.insert(0, str(_Path(__file__).resolve().parent))
from donor import bind, source


_CODE = source("terminal_readback.py", "f85d20276dc15418098f9e96833b434809deb8d30a9f74576bd8cb9b06f38145", "_CODE")
_CODE = bind(_CODE, (
    ("080_088", "096_104", 6),
    ("15652,21,False,0", "15392,18,False,0", 1),
    ('"structure_keys":15652,"fixed_HELD_samples":21', '"structure_keys":15392,"fixed_HELD_samples":18', 1),
    ("fiscal138", "fiscal140", 1),
    ("WAVE31_FISCAL138_READBACK", "WAVE32_FISCAL140_READBACK", 1),
    ("wave31_fiscal_", "wave32_fiscal_", 2),
))
exec(compile(_CODE, __file__, "exec"), globals())
