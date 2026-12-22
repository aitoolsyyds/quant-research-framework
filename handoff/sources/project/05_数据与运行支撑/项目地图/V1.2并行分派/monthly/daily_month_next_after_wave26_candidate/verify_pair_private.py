"""Exercise the original Wave33 joined callback in this candidate's private directory."""
import ast
import contextlib
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
W33 = MONTHLY / "wave33_candidate"
W32 = MONTHLY / "wave32_candidate"
sys.path.insert(0, str(W33))
import controller as source_controller

ROOT_LOCK = MONTHLY.parent / "v12-heavy.lock"
old = W32 / "verify_private.py"
source = old.read_bytes()
assert sha256(source).hexdigest() == "2afc84582c609e3a1b9b500452a50b85efaebc6d951d80d292bddc869c0009c0"
assert sha256((W33 / "controller.py").read_bytes()).hexdigest() == "2fc3e0656779b2f64febfda417030e3ae2a51e30dede3ae093bc37c72736d5d1"
fn = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "private_pair")
text = ast.get_source_segment(source.decode(), fn)
original = 'MONTHLY / "wave31/pair_controller_candidate/PAIR_INPUTS.json"'
assert text.count(original) == 1
text = text.replace(original, 'W33 / "PAIR_INPUTS.json"')
controller = SimpleNamespace(engine=source_controller.engine, DAY="other39-daily6.01.2024")
read = source_controller.read
exec(compile(text, str(old), "exec"))


def watch(folder):
    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("PRIVATE_NO_NETWORK")
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == ROOT_LOCK or (path.suffix == ".lock" and not path.is_relative_to(folder)):
                raise PermissionError("PRIVATE_NO_SHARED_LOCK_OPEN")
            if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(folder) or path == Path(os.devnull), path
    sys.addaudithook(audit)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="pair-private-", dir=HERE) as tmp:
        base = Path(tmp)
        watch(base)
        runs = {name: private_pair(base / name, fail)
                for name, fail in (("both", None), ("daily_failed", "daily"), ("month_failed", "month"))}
    print(json.dumps({"status": "ORIGINAL_WAVE33_JOINED_PRIVATE_REAL_CHILD_EXITS",
                      "runs": runs, "lock_scope": "isolated temporary file",
                      "production_started": False, "production_lock_opened": False,
                      "formal_written": False}, ensure_ascii=False, indent=2))
