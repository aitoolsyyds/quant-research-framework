"""Check the live ancestry readback and the exact forward protocol without production."""
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed
import recover


def reject(action, text):
    try:
        action()
    except ValueError as ex:
        assert text in str(ex), str(ex)
        return
    raise AssertionError("Missing refusal: " + text)


def fixture_schedule(plan):
    calls, checks = [], []
    budget = {"output_bytes": 256 << 20, "rss_bytes": 1 << 30, "threads": 2,
              "max_new_blocks": 12, "disk_reserve_bytes": 8 << 30}
    def simulate(native, *, max_new):
        calls.append((native, max_new))
        final = 37 + sum(v for _, v in calls)
        return {"published": max_new, "keys": final * 1264, "complete": final == 63, "opens": []}
    adapter = SimpleNamespace(load_plan=lambda: ({"source_map": {"198060": {"budget": budget}}}, None),
                              compute_one_native=simulate)
    with patch.dict(sys.modules, {"adapter": adapter}), \
         patch.object(recover, "verify_ancestors", side_effect=lambda item, start: checks.append(start)):
        for name in ("A-001", "A-002", "A-003"):
            recover.a_phase(plan, name)
        assert calls == [(198060, 12), (198060, 12), (198060, 2)]
        assert checks == [37, 49, 49, 61, 61, 63]
        adapter.compute_one_native = lambda *a, **kw: {"published": 12, "keys": 49*1264, "complete": False,
                                                      "opens": ["fake prepared part reopen"]}
        reject(lambda: recover.a_phase(plan, "A-001"), "COLD_RESUME_CHANGED_QUOTA_OR_REOPENED_INPUT")
    return {"chunks": [v for _, v in calls], "readbacks": checks[:6], "unexpected_prepared_open_refused": True}


def private_phase(root):
    root.mkdir()
    (root / "tmp").mkdir()
    fake_lock = root / "fixture.lock"
    fake_lock.touch()
    (root / "recover.py").write_text(
        "import fcntl,os,sys\nfrom pathlib import Path\n"
        "fd=int(os.environ['V12_PRICE265_SHARED_LOCK_FD'])\n"
        "assert os.fstat(fd).st_ino==Path('fixture.lock').stat().st_ino\n"
        "fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)\n"
        "assert os.environ['ARROW_NUM_THREADS']=='2'\n"
        "raise SystemExit(0 if sys.argv[2]=='A-001' else 7)\n")
    with fake_lock.open("rb") as opened:
        fcntl.flock(opened.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        supervise = managed.original_phase(root, managed.now()+timedelta(seconds=12))
        supervise(opened, "compute", "A-001")
        reject(lambda: supervise(opened, "compute", "A-002"), "NATIVE_PHASE_FAILED")
    observed = []
    for name, expected in [("A-001", 0), ("A-002", 7)]:
        phase = root / "native" / name
        launch, exited = [json.loads((phase / f"compute.{kind}.json").read_bytes()) for kind in ("launch", "exit")]
        assert launch["identity"] == exited["identity"] and launch["pid"] == exited["pid"]
        assert exited["native_exit"] == expected and exited["source"] == "OWN_SUBPROCESS_WAIT"
        assert launch["lock_fd_inherited"] is True and launch["rss_cap"] == 1 << 30
        observed.append({"role": name, "native_exit": expected, "original_wait": True})
    return observed


def gate_tests(plan):
    recover.verify_ancestors(plan, start=37)
    reject(lambda: recover.verify_ancestors(plan, start=49), "EXACT_COMMITTED_PREFIX_REQUIRED")
    fake = [dict(r) for r in plan["old_ancestor_refs"]]
    fake[0]["sha256"] = "0"*64
    reject(lambda: recover.verify_ancestors(plan | {"old_ancestor_refs": fake}, start=37), "OLD_ANCESTOR_SHA_DRIFT")
    t = managed.now()
    binding, _ = managed.contract()
    private = binding | {"start_at": (t-timedelta(seconds=1)).isoformat(), "end_at": (t+timedelta(minutes=1)).isoformat()}
    assert managed.verify_slot(binding, private, t) > t
    reject(lambda: managed.verify_slot(binding, private | {"native": 198188}, t), "EXACT_198060_COORDINATOR_SLOT_BINDING")
    reject(lambda: managed.verify_slot(binding, private | {"end_at": (t+timedelta(minutes=51)).isoformat()}, t),
           "EXPIRED_OR_OVERLONG_198060_SLOT")
    with patch.dict(os.environ, {"CODEX_THREAD_ID": "private-incorrect"}):
        reject(lambda: managed.dispatch("0"*64), "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    return {"live_37_ancestor_pins": True, "wrong_block_prefix": "REFUSED", "old_ancestor_hash_drift": "REFUSED",
            "wrong_native": "REFUSED", "overlong_slot": "REFUSED", "wrong_coordinator": "REFUSED"}


if __name__ == "__main__":
    plan = recover.preflight()
    with TemporaryDirectory(dir=recover.HERE, prefix="private-cold-198060-") as temp:
        result = {"status": "PASS_198060_READ_ONLY_AND_PRIVATE_RECOVERY_PROTOCOL", "gates": gate_tests(plan),
                  "quotas": fixture_schedule(plan), "private_original_phase": private_phase(Path(temp) / "supervisor"),
                  "production_started": False, "production_lock_opened": False, "new_price_data_body_opened": False,
                  "formal_write": False}
    print(json.dumps(result, ensure_ascii=False, indent=2))
