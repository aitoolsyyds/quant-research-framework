"""Present the sealed board-recovery proof in the original managed preflight protocol."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
BRIDGE_SHA = "d7ca89ca2f4a00eefe57c1ac8341bdfd1f43f86b363ef3911472dfd50b8341ec"


def pair_bridge():
    path = HERE / "bridge.py"
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != BRIDGE_SHA:
        raise ValueError("EXACT_SEALED_RETRY_BRIDGE_SOURCE_REQUIRED")
    module = ModuleType("_cross2017_sealed_board_retry_bridge")
    module.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def main():
    if not sys.flags.isolated or not sys.flags.dont_write_bytecode or len(sys.argv) != 1:
        raise ValueError("EXACT_NATIVE_PREFLIGHT_INVOCATION_REQUIRED")
    proof, code = pair_bridge().observe(0)
    result = proof.get("original_report")
    if result is None:
        print(json.dumps({"status": "RETRY_READBACK_WITHOUT_ORIGINAL_REPORT",
                          "reason": proof.get("reason", proof["status"])}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
