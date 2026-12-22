"""Run the unchanged stock and Portal admission verification with the candidate 03 file."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

from verify_dividend import HERE, PROJECT, NATIVE

MAP = Path("05_数据与运行支撑/项目地图")
LANES = MAP / "V1.2并行分派"
CONTROL = MAP / "V1.2中控联调"
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
NATIVE_PATH = NATIVE.relative_to(PROJECT)
VERIFIER = CONTROL / "verify_canonical_policy_replay.py"


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("run_name")
    args = cli.parse_args()
    assert re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name)
    root = HERE / args.run_name
    root.mkdir()
    code = [VERIFIER, CONTROL / "historical_03_to_04.py",
            NATIVE_PATH / "paper_ledger.py", NATIVE_PATH / "historical_risk.py", PORTAL / "serve.py",
            LANES / "portal/wave6/policy_replay.py", LANES / "portal/wave6/verify_wave6.py",
            LANES / "portal/wave8/verify_wave8.py", LANES / "portal/wave8/atomic_replay.py",
            LANES / "portal/performance.py", LANES / "portal/history.py"]
    for path in code:
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, destination)
        assert sha(PROJECT / path) == sha(destination)
    candidate = root / NATIVE_PATH / "historical_portfolio.py"
    shutil.copyfile(HERE / candidate.name, candidate)
    adapter = root / CONTROL / "historical_03_to_04.py"
    shutil.copyfile(HERE / adapter.name, adapter)
    shutil.copytree(PROJECT / PORTAL / "domains", root / PORTAL / "domains",
                    ignore=shutil.ignore_patterns("__pycache__"))
    linked = [
        PORTAL / "apps", LANES / "selection", LANES / "portal/wave6/validation", LANES / "research",
        MAP / "V1.2_P1共用测试包_1.0.0", Path("01_投资目标与研究/V1.2判断卡制作"),
        CONTROL / "historical_03_04_run_002", CONTROL / "historical_portal_run_001",
        CONTROL / "asset_growth_portal_run_001",
    ]
    for path in linked:
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.symlink_to(PROJECT / path)
    scratch = root / "tmp"
    scratch.mkdir()
    command = [sys.executable, "-B", str(root / VERIFIER), str(root / "receipt.json")]
    process = subprocess.run(command, capture_output=True, text=True, timeout=90, cwd=root,
                             env={**os.environ, "TMPDIR": str(scratch)})
    (root / "stdout.log").write_text(process.stdout)
    (root / "stderr.log").write_text(process.stderr)
    assert process.returncode == 0, process.stderr
    receipt = json.loads((root / "receipt.json").read_bytes())
    assert receipt["status"] == "PASS" and all(row["identical_native_events"] == 8 for row in receipt["accepted"])
    assert sha(candidate) == sha(HERE / candidate.name)
    assert sha(adapter) == sha(HERE / adapter.name)
    print(f"Canonical stock regression passed: {len(receipt['accepted'])} original positive reads,"
          f" {receipt['final']['replay_admissions']} admissions and {receipt['final']['portfolio_events']} events.")


if __name__ == "__main__":
    main()
