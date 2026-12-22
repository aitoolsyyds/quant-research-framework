"""Resolve and bind the checked Wave33 source without editing its owners."""
import ast
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

HERE = Path(__file__).resolve().parent
W33 = HERE.parents[1] / "wave33_candidate"
PINS = {
    "borrow.py": "61718a5f957f0c3463cdf036ff0b8676cc7bcb449a87df8a300e75d92683bb49",
    "contract.py": "4650cadfb271a45dbf8883eb92f27f1f528f42ea80bcd321fa3b25575dfb2fa6",
    "controller.py": "2fc3e0656779b2f64febfda417030e3ae2a51e30dede3ae093bc37c72736d5d1",
    "native.py": "f55479b299e71761ef5fb58dec52529e306386b716e3f818d293b7f57ed8238a",
    "month_adapter.py": "bec7e3484da6c02fd8c3e1b76b14f0f842d0d5d13f09679245f93774fcd21d07",
}


def checked(path, digest):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("PINNED_WAVE33_SOURCE_DRIFT:" + str(path))
    return raw.decode()


def source(name):
    wrapper = checked(W33 / name, PINS[name])
    source_path = W33 / "borrow.py"
    checked(source_path, PINS["borrow.py"])
    spec = spec_from_file_location("_wave33_source_layers", source_path)
    original = module_from_spec(spec)
    spec.loader.exec_module(original)
    raw = original.inherited(name)
    call, = [row.value for row in ast.parse(wrapper).body if isinstance(row, ast.Expr)
             and isinstance(row.value, ast.Call) and getattr(row.value.func, "id", "") == "execute"]
    modifications = ast.literal_eval(call.args[2]) if len(call.args) > 2 else ()
    for before, after in modifications:
        if before not in raw:
            raise ValueError("WAVE33_SCOPE_BINDING_CHANGED:" + before)
        raw = raw.replace(before, after)
    return raw


def bind(namespace, name, edits=(), *, remove=()):
    raw = source(name)
    for before, after in edits:
        if raw.count(before) != 1:
            raise ValueError("EXACT_REBIND_POINT_CHANGED:" + before)
        raw = raw.replace(before, after, 1)
    tree = ast.parse(raw)
    tree.body = [node for node in tree.body if not (isinstance(node, ast.FunctionDef) and node.name in remove)]
    exec(compile(tree, namespace["__file__"], "exec"), namespace)
