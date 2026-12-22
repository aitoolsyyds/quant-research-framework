"""Reuse the 048_056 terminal readback for actual 064_072 custody."""
import ast as _ast
from hashlib import sha256 as _digest
from pathlib import Path as _Path

_ROOT = _Path(__file__).resolve().parent
_PRIOR = _ROOT.parent.with_name("wave20_2017_00_048_056_readonly_candidate") / "terminal_readback.py"
_RAW = _PRIOR.read_bytes()
if _PRIOR.resolve() != _PRIOR or _digest(_RAW).hexdigest() != "67d65a0a17d85c6d14b9656da44e77d1ae8d8c35a3f438a39387c8c237e369ca":
    raise ValueError("WAVE21_PINNED_WAVE20_TERMINAL_READER_CHANGED")
_TREE = _ast.parse(_RAW)
_END = _TREE.body.pop()
if not isinstance(_END, _ast.Expr) or _ast.unparse(_END.value) != "exec(compile(source, str(PRIOR), 'exec'), globals())":
    raise ValueError("WAVE21_WAVE20_TERMINAL_SOURCE_EXPORT_CHANGED")
_NAMESPACE = {"__file__": str(_PRIOR)}
exec(compile(_TREE, str(_PRIOR), "exec"), _NAMESPACE)
_CODE = _NAMESPACE["source"]
_CHANGES = (
    ("048_056", "064_072", 6),
    ("16224", "15808", 2),
    ("fiscal134", "fiscal136", 1),
    ("P.BOARD", "P.FISCAL_BOARD", 1),
    ("P.FORMAL", "P.FISCAL_FINAL", 1),
    ("WAVE29_FISCAL134_READBACK", "WAVE30_FISCAL136_READBACK", 1),
    ("wave29_fiscal_", "wave30_fiscal_", 2),
    ('fiscal["final_at"]', 'fiscal["formal_at"]', 1),
    ('and C.read(fiscal["formal"],P.FISCAL_FINAL)["status"] == "WAVE30_FISCAL136_READBACK"',
     'and C.read(fiscal["formal"],P.FISCAL_FINAL)["status"] == "WAVE30_FISCAL136_READBACK"\n'
     '         and C.read(fiscal["formal"],P.FISCAL_FINAL)["at"] == fiscal["formal_at"]', 1),
)
for _old, _new, _count in _CHANGES:
    if _CODE.count(_old) != _count:
        raise ValueError("WAVE21_ORIGINAL_TERMINAL_SITE_CHANGED:" + _old)
    _CODE = _CODE.replace(_old, _new)
exec(compile(_CODE, str(_PRIOR), "exec"), globals())
