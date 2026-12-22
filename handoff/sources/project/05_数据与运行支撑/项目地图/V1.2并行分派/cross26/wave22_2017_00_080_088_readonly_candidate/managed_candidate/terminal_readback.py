"""Apply the proven V2 Cross terminal reader to 080_088 and Wave31 Retry003."""
import ast as _ast
from hashlib import sha256 as _digest
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_PRIOR = _ROOT.parent.with_name("wave21_2017_00_064_072_readonly_candidate") / "managed_candidate/terminal_readback_v2.py"
_RAW = _PRIOR.read_bytes()
if _PRIOR.resolve() != _PRIOR or _digest(_RAW).hexdigest() != "6ab309d860c440d1ffdc830f8d3cb3457227abe3d41c82b27485d1e9c55aab81":
    raise ValueError("WAVE22_PINNED_WAVE21_TERMINAL_READER_V2_CHANGED")
_TREE = _ast.parse(_RAW)
_END = _TREE.body.pop()
if not isinstance(_END, _ast.Expr) or _ast.unparse(_END.value) != "exec(compile(_CODE, str(_PRIOR), 'exec'), globals())":
    raise ValueError("WAVE22_WAVE21_TERMINAL_SOURCE_EXPORT_CHANGED")
_NAMESPACE = {"__file__": str(_PRIOR)}
exec(compile(_TREE, str(_PRIOR), "exec"), _NAMESPACE)
_CODE = _NAMESPACE["_CODE"]
_CHANGES = (
    ("064_072", "080_088", 6),
    ("15808,15,False,0", "15652,21,False,0", 1),
    ('"structure_keys":15808,"fixed_HELD_samples":15', '"structure_keys":15652,"fixed_HELD_samples":21', 1),
    ("fiscal136", "fiscal138", 1),
    ("WAVE30_FISCAL136_READBACK", "WAVE31_FISCAL138_READBACK", 1),
    ("wave30_fiscal_", "wave31_fiscal_", 2),
)
for _old, _new, _count in _CHANGES:
    if _CODE.count(_old) != _count:
        raise ValueError("WAVE22_ORIGINAL_TERMINAL_SITE_CHANGED:" + _old)
    _CODE = _CODE.replace(_old, _new)
exec(compile(_CODE, str(_PRIOR), "exec"), globals())
