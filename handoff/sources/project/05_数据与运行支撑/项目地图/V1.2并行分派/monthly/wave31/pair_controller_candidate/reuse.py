"""Compose the pinned Wave30 adapter with exact Wave31 substitutions."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parents[1]
PREVIOUS = MONTHLY / "wave30/pair_controller_candidate"
BASE = MONTHLY / "wave29/pair_controller_candidate_v2"
WRAPPER_PINS = {
    "contract.py": "157c82c3cc5476ebde7ca97416e0c98f66e00af9f52a52c2123a1bcdd37cc082",
    "controller.py": "c45ae0035d1fb4288f3f12bbc60303dd39e408e569a2502aa38ea4912d4825e2",
    "fiscal_gate.py": "e1aaa989245e9c268d89ff6a1e1c59dcf6decb754d3b17afc506a2a092ff63b0",
    "month_adapter.py": "31d692c7abfd91efaf05d5a942a080b4764a4e94288dcedfd0313d9b3d4ca096",
    "native.py": "3065a9830d178066ff4d9c42e6f1cf686c31c64be614a26b9f982ee006997b01",
    "reuse.py": "23b4e6161403af81f2ec9545ea1027b5232969ee708b382711c8d6938cdaba69",
}


def source(path, digest):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != digest:
        raise ValueError("ORIGINAL_WAVE30_CODE_DRIFT " + str(path))
    return raw.decode()


def substitute(raw, changes):
    for old, new in changes:
        if raw.count(old) != 1:
            raise ValueError("EXACT_WAVE31_CODE_SITE " + old)
        raw = raw.replace(old, new, 1)
    return raw


def execute(namespace, changes=()):
    own = Path(namespace["__file__"]).resolve()
    wrapper = ast.parse(source(PREVIOUS / own.name, WRAPPER_PINS[own.name]))
    reuse = ast.parse(source(PREVIOUS / "reuse.py", WRAPPER_PINS["reuse.py"]))
    pins, = (ast.literal_eval(node.value) for node in reuse.body if isinstance(node, ast.Assign)
             and any(isinstance(t, ast.Name) and t.id == "PINS" for t in node.targets))
    call, = (node.value for node in wrapper.body if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
             and isinstance(node.value.func, ast.Name) and node.value.func.id == "execute")
    wave30 = substitute(source(BASE / own.name, pins[own.name]), ast.literal_eval(call.args[1]) if len(call.args) == 2 else ())
    for keyword in call.keywords:
        if keyword.arg != "delete":
            raise ValueError("UNKNOWN_WAVE30_ADAPTATION")
        first, last = ast.literal_eval(keyword.value)
        start = wave30.index(first)
        wave30 = wave30[:start] + wave30[wave30.index(last, start):]
    exec(compile(substitute(wave30, changes), str(own), "exec"), namespace)
