"""Rebind the pinned Wave31 sources, without importing a different wave's module names."""

import ast
from hashlib import sha256
from pathlib import Path


MONTHLY = Path(__file__).resolve().parents[1]
W31 = MONTHLY / "wave31/pair_controller_candidate"
W30 = MONTHLY / "wave30/pair_controller_candidate"
BASE = MONTHLY / "wave29/pair_controller_candidate_v2"
PINS = {
    "reuse.py": "e18b213d63b6461a64cacc33f4f3a0cff1a5d0c8d79c597a72be526ac9813f87",
    "contract.py": "1916deb8c4e93febf6643bef69a4449329d824f76bd26a69359c94345ab2b9fa",
    "controller.py": "eaba15e50fbe65af2eccb6843c3b2c09497d0712f922967f6caee03cf7de566d",
    "native.py": "30831c770f9093d02762d19ee650815f41e854ad7d30b4c998ab45659fc7e22f",
    "month_adapter.py": "b6bd79d929abc2eab56190e2a5fa6d537613480fac98766bb015fa3adc075482",
    "review.py": "7911be41d3a0ba50651a2f153a668a42b58d689f366f59cb4b73a8f1b754f358",
    "admission/adopt.py": "e68d2c1bd06c081b889ffb531f8b98b66ea1279afef86dde2a7337544dad3145",
}


def source(path, digest):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError(f"PINNED_PAIRED_SOURCE_DRIFT {path}")
    return raw.decode()


def replace(raw, edits):
    for old, new in edits:
        if raw.count(old) != 1:
            raise ValueError(f"EXACT_PAIRED_CODE_SITE {old}")
        raw = raw.replace(old, new, 1)
    return raw


def assignment(raw, name):
    node, = (node for node in ast.parse(raw).body if isinstance(node, ast.Assign)
             and any(isinstance(target, ast.Name) and target.id == name for target in node.targets))
    return ast.literal_eval(node.value)


def unwrap(raw, wrapper):
    call, = (node.value for node in ast.parse(wrapper).body if isinstance(node, ast.Expr)
             and isinstance(node.value, ast.Call) and getattr(node.value.func, "id", None) == "execute")
    raw = replace(raw, ast.literal_eval(call.args[1]) if len(call.args) == 2 else ())
    for keyword in call.keywords:
        if keyword.arg != "delete":
            raise ValueError("UNKNOWN_ORIGINAL_ADAPTATION")
        first, last = ast.literal_eval(keyword.value)
        start = raw.index(first)
        raw = raw[:start] + raw[raw.index(last, start):]
    return raw


def original(name):
    current = source(W31 / name, PINS[name])
    if name in {"review.py", "admission/adopt.py"}:
        return current
    registry = assignment(source(W31 / "reuse.py", PINS["reuse.py"]), "WRAPPER_PINS")
    mid = source(W30 / name, registry[name])
    original_pins = assignment(source(W30 / "reuse.py", registry["reuse.py"]), "PINS")
    return unwrap(unwrap(source(BASE / name, original_pins[name]), mid), current)


def execute(namespace, edits=()):
    own = Path(namespace["__file__"]).resolve()
    name = f"admission/{own.name}" if own.parent.name == "admission" else own.name
    exec(compile(replace(original(name), edits), str(own), "exec"), namespace)
