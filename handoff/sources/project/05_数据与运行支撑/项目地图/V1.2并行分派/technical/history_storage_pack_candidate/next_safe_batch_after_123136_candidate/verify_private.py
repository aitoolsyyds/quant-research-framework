"""Use sealed original runtime methods without invoking compute/check on market data."""
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import mkdtemp

sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight as P

HERE = P.HERE
ROOT = Path(mkdtemp(prefix="private-next-safe-", dir=HERE))
START = datetime(2026, 12, 8, tzinfo=timezone.utc)


def at(seconds):
    return (START + timedelta(seconds=seconds)).isoformat()


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as out:
        json.dump(data, out, ensure_ascii=False)
    return P.pin(path)


def custody_fixture():
    scratch = ROOT / "custody"
    scratch.mkdir()
    lock = scratch / "private.lock"
    lock.touch()
    info = lock.lstat()
    inode = {"path": str(lock), "device": info.st_dev, "inode": info.st_ino}
    board, owner = scratch / "controller_launch", scratch / "native_123136_2014"
    missing = False
    try:
        P.predecessor(board, lock)
    except P.Pending as error:
        missing = str(error) == "WAIT_ACTUAL_123136_2014_A_B_PARENT_AND_SAME_INODE_RELEASE"
    assert missing
    scope = "tech265.00.2014.123136"
    slot = save(scratch / "SLOT.json", {"fixture": True})
    call = save(board / "LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "scope": scope, "pid": 12,
                "inherited_exclusive_inode": inode, "slot": slot, "at": at(1)})
    observed = {"source": "ACTUAL_PARENT_WAIT", "pid": 12, "scope": scope, "at": at(2), "native_exit": 7,
                "launch": call, "stdout": save(board / "native.stdout", {}), "stderr": save(board / "native.stderr", {})}
    prior = save(board / "WAIT.json", observed)
    try:
        P.predecessor(board, lock)
    except ValueError as error:
        assert str(error) == "PRESERVE_ACTUAL_123136_NATIVE_FAILURE"
    else:
        raise ValueError("FAILURE_MUST_NOT_ADMIT_SUCCESSOR")
    # Explicitly separate the valid schema fixture from the failed fixture bytes.
    bad_path = board / "WAIT.json"
    bad_path.rename(board / "PRIVATE_INTENTIONALLY_FAILED_WAIT.json")
    original = save(bad_path, observed | {"native_exit": 0})
    phase_roles = [("compute", f"123136_segment{i:03d}") for i in range(1, 7)] + [("check", "123136")]
    phases = []
    for pid, (role, task) in enumerate(phase_roles, 100):
        folder = owner / "native" / task
        argv = ["private", task]
        phases.append({"role": role, "task": task, "pid": pid,
                       "launch": save(folder / (role + ".launch.json"), {"pid": pid, "argv": argv}),
                       "wait": save(folder / (role + ".exit.json"), {"source": "OWN_SUBPROCESS_WAIT",
                                    "pid": pid, "native_exit": 0, "reason": None}),
                       "log": save(folder / (role + ".log"), {}),
                       "intent": save(folder / "INTENT.json", {"parent_pid": 12, "slot": slot, "argv": argv})})
    ready = save(owner / "runs/123136/READY.json", {"fixture": True})
    check = save(owner / "CHECK_123136.json", {"native": 123136, "ready": ready})
    result = save(board / "RESULT.json", {"scope": scope, "same_inode": inode, "slot": slot,
                  "status": "ACTUAL_ORIGINAL_A_AND_B_PASSED", "phases": phases,
                  "checked": {"check": check, "ready": ready, "structure_keys": 79632, "fixed_finite_samples": 12,
                              "committed_blocks": 63, "formal_credit": 0}})
    acquired = save(board / "SAME_INODE_RELEASE.json", inode | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
                    "parent_actual_wait": original, "pair_result": result, "acquired": True, "closed": True,
                    "acquired_at": at(3), "closed_at": at(4)})
    final = save(board / "FINAL_READBACK.json", {"status": "ACTUAL_123136_2014_ORIGINAL_A_B_SAME_INODE_CLOSED",
                    "scope": scope, "formal_credit": 0, "result": result, "parent_wait": original,
                    "same_inode_release": acquired})
    success = P.predecessor(board, lock)
    assert success["final"] == final and P.predecessor(board, lock) == success
    other = scratch / "different.lock"
    other.touch()
    try:
        P.predecessor(board, other)
    except ValueError as error:
        assert str(error) == "EXACT_PREDECESSOR_SAME_INODE_PROOF_REQUIRED"
    else:
        raise ValueError("WRONG_INODE_MUST_NOT_ADMIT_SUCCESSOR")
    return {"missing_waits": missing, "real_production_started": False, "passed_private_projection": final,
            "early_failure_refused": prior["sha256"], "wrong_inode_refused": True, "repeat_same": True}


def fresh_probe():
    target = P.fresh()
    relay = P.sealed(P.EARLIER / "RELEASE.json")
    code = P.exact(relay)["members"]["contract.py"]
    path = P.EARLIER / "contract.py"
    assert P.pin(path) == code
    entry = importlib.util.spec_from_file_location("_prior_2014_exact_binding", path)
    loader = importlib.util.module_from_spec(entry)
    entry.loader.exec_module(loader)
    loader.HERE, loader.NATIVE, loader.SCOPE = HERE, P.NATIVE, target["scope"]
    scope = P.read(P.EXPECTED / "SCOPE_READY.json")
    oracle = P.read(P.EXPECTED / "EXPECTED_READY.json")
    owner = ROOT / "native_123648_2014"
    fixtures = {"source_scope": scope, "controls": [target["oracle"], oracle["ordered_dependencies"],
                 target["expected_actual_wait"], target["original_inventory"]], "inherited_oracle": target["oracle"],
                "calendar": target["public_calendar"], "d74": target["A_first_exact_12_parts"]}
    fallback = save(ROOT / "SYNTHETIC_AUTHORITY_FOR_READONLY_RUNTIME_TEST.json",
                    {"scope": target["scope"], "production_approval": False, "allow_market_body": False})
    loader.bind_owner(owner, fixtures, fallback)
    reads, allowed = loader.install_role_guard(owner, fixtures, "check")
    adapter = loader.original_adapter(owner)
    annual, entry, book, base, req, spec, oracle, targets = adapter.basis(P.NATIVE)
    batch, codec, runtime, _ = base.runtime(req)
    assert set(targets) == {123648} and len(targets[P.NATIVE]) == 252 and req["component_keys"] == 79632
    assert req["parts"] == fixtures["d74"] and req["output_cap"] == (64 << 20) and len(runtime[5]) == 265
    assert len([x for x in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if x["key"][1] == "SHARADAR:123648" and x["state"] == "FINITE"]) == 12
    refused = False
    try:
        Path(req["parts"][0]["path"]).open("rb")
    except ValueError as error:
        refused = str(error).startswith("BODY_OUTSIDE_EXACT_ROLE_ALLOWLIST:")
    assert refused and not allowed and not reads
    return {"status": "ORIGINAL_REAL_MODE_RUNTIME_READY_NO_CALCULATION", "native": P.NATIVE,
            "keys": req["component_keys"], "factor_definitions": len(runtime[5]), "fixed_finite_B": 12,
            "prepared_bodies_opened": len(reads), "B_D74_attempt_refused": refused, "runtime_owner": str(owner),
            "production_lock_opened": False}


if __name__ == "__main__":
    custody = custody_fixture()
    fresh = fresh_probe()
    print(json.dumps({"status": "PRIVATE_NEW_SEAT_NATIVE_CONTRACT_AND_SUCCESSOR_CUSTODY_VERIFIED",
                      "fresh": fresh, "custody": custody}, ensure_ascii=False, indent=2))
