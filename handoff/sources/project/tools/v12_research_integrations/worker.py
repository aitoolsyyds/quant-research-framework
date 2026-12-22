"""Run one reviewed, bounded upstream function in its own interpreter."""

from contextlib import redirect_stdout
from datetime import date, datetime
from hashlib import sha256
from importlib import import_module
from importlib.metadata import distribution
import json
import os
import runpy
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
CHECKOUTS = ROOT / "tools/four_project_sources"
REGISTRY = runpy.run_path(str(ROOT / "05_数据与运行支撑/Investment_OS_2.0/domains/"
                                    "research_integrations/registry.py"))
TOOLS = REGISTRY["TOOLS"]
OPERATIONS = REGISTRY["OPERATIONS"]
PACKAGE_TOOLS = REGISTRY["PACKAGE_TOOLS"]


def checkout_receipt(tool):
    repo, expected, license_id = TOOLS[tool]
    checkout = CHECKOUTS / tool
    observed = subprocess.run(["git", "-C", str(checkout), "rev-parse", "HEAD"],
                              check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    tracked = subprocess.run(["git", "-C", str(checkout), "status", "--porcelain", "--untracked-files=no"],
                             check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    if observed != expected or tracked:
        raise ValueError("PINNED_CHECKOUT_CHANGED")
    return checkout, {"repo": repo, "commit": observed, "license": license_id,
                      "license_sha256": sha256((checkout / "LICENSE").read_bytes()).hexdigest()}


def package_receipt(tool):
    repo, expected, license_id = TOOLS[tool]
    package = distribution(PACKAGE_TOOLS[tool])
    if package.version != expected:
        raise ValueError("PINNED_PACKAGE_VERSION_MISMATCH")
    expression = package.metadata.get("License-Expression")
    license_heading = (package.metadata.get("License") or "").partition("\n")[0].strip()
    licenses = [path for path in package.files or ()
                if path.name.lower().startswith("license") and path.parts[0].endswith(".dist-info")]
    license_bytes = package.locate_file(licenses[0]).read_bytes() if licenses else b""
    matches = expression == license_id if expression else license_heading == f"{license_id} License"
    if not expression and license_id == "Apache-2.0":
        matches = b"Apache License" in license_bytes and b"Version 2.0" in license_bytes
    if not expression and license_id == "BSD-2-Clause":
        matches = license_heading == "BSD-2-Clause" and license_bytes.startswith(b"BSD 2-Clause License")
    if not expression and license_id == "LGPL-3.0-or-later":
        matches = license_heading == license_id and b"GNU LESSER GENERAL PUBLIC LICENSE" in license_bytes
    if not matches or not license_bytes:
        raise ValueError("PINNED_PACKAGE_LICENSE_MISMATCH")
    receipt = {"repo": repo, "commit": package.version, "license": license_id}
    receipt["license_sha256"] = sha256(license_bytes).hexdigest()
    return receipt


def format_extra(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Non-serializable worker value: {type(value).__name__}")


def main():
    operation, work = sys.argv[1:]
    consumer, _, takes_work = OPERATIONS[operation]
    tool, name = operation.split(".")
    if tool in PACKAGE_TOOLS:
        source = package_receipt(tool)
        sys.path.insert(0, str(ROOT / "05_数据与运行支撑/Investment_OS_2.0"))
    else:
        checkout, source = checkout_receipt(tool)
        sys.path.insert(0, str(checkout / "agent" if tool == "vibe" else checkout))
        if operation == "vibe.cashflow":
            sys.path.insert(0, str(ROOT / "05_数据与运行支撑/Investment_OS_2.0"))
    if tool == "knowledge":
        sys.path.insert(0, str(ROOT / "tools/four_project_env/knowledge"))
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    params = json.load(sys.stdin)
    work = Path(work).resolve()
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    if tool in {"quantstats", "pypfopt"}:
        os.environ["MPLCONFIGDIR"] = str(work / "matplotlib")
        os.environ["MPLBACKEND"] = "Agg"
    if tool == "mlflow":
        os.environ["MLFLOW_DISABLE_TELEMETRY"] = "true"
        os.environ["MLFLOW_DISABLE_AGENT_HINT"] = "1"
    with redirect_stdout(sys.stderr):
        run = getattr(import_module(f"{tool}_adapter"), name)
        result = run(ROOT, params, work) if takes_work else run(ROOT, params)
    print(json.dumps({"operation": operation, "consumer": consumer, "upstream": source,
                      "result": result}, ensure_ascii=False, allow_nan=False, default=format_extra))


if __name__ == "__main__":
    main()
