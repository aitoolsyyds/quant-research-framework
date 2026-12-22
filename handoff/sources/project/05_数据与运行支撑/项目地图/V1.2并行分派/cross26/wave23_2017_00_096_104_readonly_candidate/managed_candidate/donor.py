"""Export sealed source from the previously accepted Cross080 wrappers."""
import ast
from hashlib import sha256
from pathlib import Path


HERE = Path(__file__).resolve().parent
ORIGINAL = HERE.parent.with_name("wave22_2017_00_080_088_readonly_candidate") / "managed_candidate"


def source(filename, expected, exported):
    original = ORIGINAL / filename
    raw = original.read_bytes()
    if original.resolve() != original or sha256(raw).hexdigest() != expected:
        raise ValueError("EXACT_ACCEPTED_CROSS080_WRAPPER_CHANGED:" + filename)
    tree = ast.parse(raw)
    final = tree.body.pop()
    if not isinstance(final, ast.Expr) or ast.unparse(final.value) != (
        f"exec(compile({exported}, str(_PRIOR), 'exec'), globals())"
    ):
        raise ValueError("ACCEPTED_CROSS080_WRAPPER_EXPORT_CHANGED:" + filename)
    namespace = {"__file__": str(original)}
    exec(compile(tree, str(original), "exec"), namespace)
    return namespace[exported]


def bind(code, changes):
    for before, after, copies in changes:
        if code.count(before) != copies:
            raise ValueError("EXACT_ORIGINAL_CROSS080_REBIND_SITE_CHANGED:" + before)
        code = code.replace(before, after)
    return code
