"""Prepare and verify only the next two frozen PRICE265 security-years."""
from datetime import datetime
from pathlib import Path
import shutil
import subprocess
import sys
from zoneinfo import ZoneInfo

import launch

P = launch.prior
WORK = launch.WORK
PRECHECK = WORK / "MODERATOR_NEXT_TWO_FROZEN_PRECHECK.json"
PLAN = WORK / "MODERATOR_PREREGISTERED_SUPPLEMENTAL_ARITHMETIC.json"
RESULT = WORK / "MODERATOR_NATIVE_STAGING.json"


def check_pin(reference):
    assert P.pin(Path(reference["path"])) == reference


def verify_frozen_inputs():
    precheck = P.read(PRECHECK)
    plan = P.read(PLAN)
    assert not plan["producer_output_seen"]
    assert plan["candidate_precheck"] == P.pin(PRECHECK)
    assert precheck["scope"] == plan["scope"] == P.SCOPE_ID
    assert tuple(row["native"] for row in precheck["candidate"]) == launch.CANDIDATES
    for reference in (precheck["frozen_targets"], precheck["frozen_samples"],
                      plan["calendar"], plan["retained_reference_method"], *plan["method_sources"]):
        check_pin(reference)
    item, context = launch.context()
    _, source, targets, _, _, _, _, _ = context
    assert source["calendar"] == plan["calendar"]
    for part in source["parts"]:
        check_pin(part)
    index = launch.E.original.doc(source["native_index"])["observations"]
    for native in launch.CANDIDATES:
        days = targets["targets"][str(native)]
        assert len(days) == 252 and days == sorted(set(days))
        windows = {row["path"]: row["part_sha256"] for row in index[str(native)]["windows"]
                   if row["day_start"] <= days[-1]}
        assert windows == {part["path"]: part["sha256"] for part in source["parts"]}
    return item, context


def check_other_owners():
    candidates = {str(native) for native in launch.CANDIDATES}
    patterns = ["-g", "READY.json", "-g", "COMMIT.json", "-g", "READBACK.json",
                "-g", "CHECK_*.json"]
    command = ["rg", "--files", str(P.GOAL), str(P.PIPE), str(WORK.parent), *patterns]
    paths = subprocess.check_output(command, text=True).splitlines()
    for name in paths:
        path = Path(name)
        if not path.is_relative_to(WORK):
            assert not candidates.intersection(path.parts), path
            assert not any(f"2010_03_{native}" in path.parts or path.name == f"CHECK_{native}.json"
                           for native in candidates), path
    return len(paths)


def candidate_manifest(native):
    manifest = launch.check_manifest(native)
    assert manifest["component_keys"] == 79632 and manifest["blocks"] == 63
    assert manifest["prespecified_keys"] == []
    path = launch.configure(native) / "PREFLIGHT.json"
    return path, manifest


def staged_record(native):
    path, manifest = candidate_manifest(native)
    assert manifest["commands"]["preflight"] == command("verify")
    assert manifest["commands"]["worker_entry"] == manifest["recover_entry"]["path"]
    return {"native": native, "keys": manifest["component_keys"], "blocks": manifest["blocks"],
            "dates": len(manifest["target_days"]), "price_parts": len(manifest["price_parts"]),
            "original_numeric_samples": 0, "manifest": P.pin(path)}


def command(mode):
    return [sys.executable, "-B", "-u", str(Path(__file__).resolve()), mode]


def stage():
    item, context = verify_frozen_inputs()
    owner_paths = check_other_owners()
    assert shutil.disk_usage(WORK).free >= (8 << 30) + len(launch.CANDIDATES) * (256 << 20)
    for native in launch.CANDIDATES:
        assert not launch.configure(native).exists(), "EXISTING_PRIVATE_OWNER"
        launch.duplicate_gate(native)
    for native in launch.CANDIDATES:
        launch.stage(native, item, context)
        path, manifest = candidate_manifest(native)
        manifest["commands"] = {"preflight": command("verify"),
                                "worker_entry": manifest["recover_entry"]["path"]}
        pending = path.with_name("PREFLIGHT_PENDING.json")
        P.write(pending, manifest)
        pending.replace(path)
    stat = P.LOCK.stat()
    openers = subprocess.run(["lsof", "-Fp", str(P.LOCK)], text=True, capture_output=True)
    assert openers.returncode in (0, 1)
    P.write(RESULT, {
        "status": "NATIVE_REQUESTS_STAGED_AND_VERIFIED",
        "observed_at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(timespec="seconds"),
        "frozen_scope": P.SCOPE_ID, "candidate_owner_paths_screened": owner_paths,
        "candidates": [staged_record(native) for native in launch.CANDIDATES],
        "supplemental_plan": P.pin(PLAN), "launcher": P.pin(WORK / "launch.py"),
        "preparation_script": P.pin(Path(__file__).resolve()),
        "lock": {"device": stat.st_dev, "inode": stat.st_ino, "openers": [
            int(line[1:]) for line in openers.stdout.splitlines() if line.startswith("p")]},
        "formula_calls": 0, "formal_credit_delta": 0,
    })


def verify():
    verify_frozen_inputs()
    check_other_owners()
    record = P.read(RESULT)
    for key in ("supplemental_plan", "launcher", "preparation_script"):
        check_pin(record[key])
    assert record["candidates"] == [staged_record(native) for native in launch.CANDIDATES]
    print(record["status"], launch.CANDIDATES)


if __name__ == "__main__":
    mode, = sys.argv[1:]
    {"stage": stage, "verify": verify}[mode]()
