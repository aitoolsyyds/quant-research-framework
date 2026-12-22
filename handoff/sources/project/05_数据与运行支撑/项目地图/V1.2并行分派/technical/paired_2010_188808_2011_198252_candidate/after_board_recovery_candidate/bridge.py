"""Read-only receipt and original order preflight after the new Cross26 attempt."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
CROSS_MODULE_SHA = "b4ac4aee0caf4595c18d7c1baf13b0054ac4cedbda5a433256d8aa660310b9a0"
PAIR_SHA = "751c75be72e2bf5e291be6a35c274eb87436ca8d3cb5bc7009b7a39e18a7f3a9"


def load():
    path = HERE / "cross_proof.py"
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != CROSS_MODULE_SHA:
        raise ValueError("EXACT_RECOVERY_CROSS_PROOF_REQUIRED")
    module = ModuleType("_new_tech265_dual_readonly_cross_contract")
    module.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("preview", "watch"))
    cli.add_argument("--wait-seconds", type=int, default=0)
    args = cli.parse_args()
    if not 0 <= args.wait_seconds <= 14400 or (args.mode == "preview" and args.wait_seconds):
        cli.error("bounded watch only, up to 14400 seconds")
    if not sys.flags.isolated or not sys.flags.dont_write_bytecode:
        raise ValueError("EXACT_ISOLATED_PYTHON_REQUIRED")
    proof = load()
    proof.B.read_guard()
    report, code = proof.B.observe(proof.CrossReadback(PAIR_SHA), args.wait_seconds)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
