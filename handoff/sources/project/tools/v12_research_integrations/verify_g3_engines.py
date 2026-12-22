"""Verify the open source engines and their native 03 comparison outside the Portal."""

from hashlib import sha256
import json
from pathlib import Path
import subprocess

from shadow_cases import MAP, PORTAL, verify_native_compare


CASES = Path(__file__).with_name("shadow_cases.py")
EVIDENCE = MAP / "同步记录/2026-12-10_Portal实施架构评审/G3_开源引擎隔离实测.json"


def main():
    outputs = {}
    policy = PORTAL / "local/policies.sqlite3"
    ledger_before = sha256(policy.read_bytes()).hexdigest()
    for phase, environment in (("portfolio", "g3-portfolio"), ("execution", "g3-nautilus")):
        folder = PORTAL / "local" / environment
        proc = subprocess.run([str(folder / "venv/bin/python"), "-B", str(CASES), phase], cwd=folder,
                              capture_output=True, text=True, timeout=90, check=False)
        assert proc.returncode == 0, proc.stderr
        outputs[phase] = json.loads(proc.stdout)
    outputs["native_03_comparison"] = verify_native_compare(outputs["execution"], PORTAL / "local/g3-nautilus")
    assert sha256(policy.read_bytes()).hexdigest() == ledger_before
    EVIDENCE.write_text(json.dumps({"scope": "isolated_engines_only", **outputs,
                                   "formal_policy_and_ledger_sha256": ledger_before,
                                   "portal_consumer_verified": False}, ensure_ascii=False, indent=2) + "\n")
    print(EVIDENCE)


if __name__ == "__main__":
    main()
