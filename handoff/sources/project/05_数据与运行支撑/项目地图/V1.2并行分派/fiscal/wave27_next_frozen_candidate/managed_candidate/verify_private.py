"""Exercise the original supervisor with private processes and read the real metadata gates."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import managed as M

C = M.custody


def rejected(call, reason):
    try:
        call()
    except (ValueError, TypeError, KeyError) as issue:
        assert reason in str(issue), str(issue)
    else:
        raise ValueError("Unexpected private success: " + reason)


def old_harness():
    path = M.BORROW.with_name("verify_managed_private.py")
    source = path.read_bytes()
    assert M.sha256(source).hexdigest() == "1558f9763295aa8818d7ba52fac9e08dd0ba7aa6a2805e86518d781dbc1feb85"
    module = SimpleNamespace()
    exec(compile(source.replace(b"WAVE23_", b"WAVE27_"), str(path), "exec"), vars(module))
    return module


def private_frozen_plan(stage, ns):
    with TemporaryDirectory(dir=M.HERE, prefix="freeze-private-") as folder:
        root = Path(folder).resolve()
        path = root / "STAGING.json"
        path.write_text(json.dumps(stage, ensure_ascii=False))
        anchor = M.bound(M.bound(stage["source_preflight"])["older_licensed_anchor"])
        origin = M.bound(anchor["frozen_anchor"])
        original_guard, opens = M.P.input_guard(origin, Path(origin["prior_same_readset_trace"]["path"]))
        enabled = True

        def audit(event, args):
            if enabled:
                M.F.W.guard(event, args)
                original_guard(event, args)

        sys.addaudithook(audit)
        M.runtime.cache_clear()
        try:
            with patch.object(M, "STAGING", path):
                _, _, _, plan = M.runtime()["frozen_controls"]()
        finally:
            enabled = False
            M.runtime.cache_clear()
    before = json.dumps(stage["calendar"])
    wrong = deepcopy(stage["calendar"])
    wrong["202008"]["keys_by_bucket"]["00"] += 162
    wrong["202008"]["keys_by_bucket"]["01"] -= 162
    rejected(lambda: M.verify_month_buckets(plan, wrong), "WAVE27_WRONG_FROZEN_BUCKET_OR_MONTH:202008")
    wrong = deepcopy(stage["calendar"])
    wrong["202008"], wrong["202009"] = wrong["202009"], wrong["202008"]
    rejected(lambda: M.verify_month_buckets(plan, wrong), "WAVE27_WRONG_FROZEN_BUCKET_OR_MONTH:202008")
    assert before == json.dumps(stage["calendar"])
    assert len(stage["prepared_manifest"]) == 709 and stage["expected_samples"] == 5832
    months = {month: {"rows": row["total_keys"], "sample": stage["expected"][month]["frozen_sample_count"],
                     "nonempty_buckets": len(stage["calendar"][month]["keys_by_bucket"])}
              for month, row in plan["calculation_plan"]["months"].items()}
    return {"actual_original_frozen_month_plan": months, "exact_prepared_objects": 709,
            "metadata_opens": dict(opens), "forbidden_raw_body_opens": 0,
            "swapped_month_and_equal_total_cross_bucket_refused": True}


def private_failed_a(ns, folder):
    home = folder / "failed-a"
    home.mkdir()
    run = home / "run-001"
    lock = home / "private.lock"
    lock.write_text("")
    stub = home / "native.py"
    stub.write_text("import fcntl, os, sys, time\n"
                    "assert sys.argv[1] == 'child' and sys.argv[2] == 'compute'\n"
                    "fcntl.flock(int(sys.argv[3]), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                    "time.sleep(0.20)\nsys.exit(13)\n")
    inode = lock.stat()
    lease = {"path": str(lock), "device": inode.st_dev, "inode": inode.st_ino}
    proof = {"fixture": True}
    staged = {"shared_lock": lease, "caps": {"rss_bytes": 0, "disk_reserve_bytes": 0, "output_bytes": 0},
              "predecessors": proof}
    source = {"sha256": "private-digest", "path": str(home / "PRIVATE_STAGE")}
    signed = {"sha256": "private-test-only", "path": str(home / "PRIVATE_ORDER")}
    python = SimpleNamespace(**{k: getattr(ns["A"], k) for k in ("process_identity", "now", "pin", "read")}, HEAVY=lock)
    save = M.rebind(ns["save"], ns["save"].__globals__ | dict(HOME=home, A=python))
    proof_reader = SimpleNamespace(terminal=lambda *_: proof)
    adapter = SimpleNamespace(lock_ref=lambda: lease, archive_progress=ns["R"].archive_progress, memory_available=lambda: 0)
    function = M.rebind(ns["run"], ns["run"].__globals__ | dict(
        A=python, R=adapter, CODE=stub, HOME=home, RUN=run, save=save, predecessor=proof_reader,
        pre_admission=lambda *_: (staged, source, {}, signed), actual_dispatch=lambda *_: None,
        baseline=lambda: ({}, {ns["GUARD"].PROGRESS: b"{}"}, {}),
        compare_baseline=lambda *_: None, resources=lambda: {},
        read_order=lambda *_: ({}, signed), check_order=lambda *_, **__: None, fresh_output=lambda: None))
    with redirect_stdout(StringIO()):
        assert function("private-digest", "private-test-only") == 1
    wait = M.P.read(run / "compute.exit.json")
    assert wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["exit_code"] == 13
    assert not (run / "check.launch.json").exists() and not (home / "VERIFICATION.json").exists()
    assert (run / "admission.json").is_file()
    with lock.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return {"actual_A_exit": 13, "B_started": False, "old_attempt_and_A_wait_preserved": True,
            "private_inode_reacquired": True}


def main():
    state, _ = M.live_preflight()
    ns = M.runtime()
    assert sys.modules[ns["__name__"]] is M and callable(M.time.monotonic)
    assert ns["run"].__globals__["time"].monotonic is M.time.monotonic
    stage = ns["stage_value"]()
    assert (stage["scope"], stage["expected_keys"], stage["baseline"]["official_months"],
            stage["baseline"]["official_keys"]) == (M.SCOPE, 797040, 128, 49305672)
    actual = stage["predecessors"]
    wrong = actual["same_inode"] | {"inode": actual["same_inode"]["inode"] + 1}
    rejected(lambda: C.ready(state, ns["resources"]() | {"shared_lock": wrong}),
             "WAVE27_EXACT_ORIGINAL_LOCK_METADATA_REQUIRED")
    plan = private_frozen_plan(stage, ns)
    old = old_harness()
    with TemporaryDirectory(dir=M.HERE, prefix="lifecycle-private-") as tmp:
        folder = Path(tmp).resolve()
        lifecycle = old.run(folder)
        native = folder / "native-0"
        private_board = native / "controller_launch"
        stage_ref, order_ref = (M.P.pin(native / name) for name in ("STAGING.json", "CONTROLLER_ORDER.json"))
        saved = M.P.read(private_board / "WAIT.json")
        own = M.bound(saved["launch"])["identity"]
        _, reused_pid = M.saved_parent(private_board, native / "stub.py", ns["A"].PYTHON, stage_ref, order_ref,
                                      lambda _: (own[0], "different-process-start"))
        assert reused_pid == saved
        rejected(lambda: C.ordered("2026-12-08T21:38:14", "2026-12-08T21:38:15+00:00"),
                 "WAVE27_ACTUAL_TIMEZONE_REQUIRED")
        rejected(lambda: C.stamp(None), "argument must be str")
        few = folder / "no-technical-terminal"
        with patch.object(C, "ATTEMPT", few):
            try:
                C.technical_final(state, actual["same_inode"], actual["cross26"])
            except M.readiness.Waiting as issue:
                assert "COORDINATOR_LAUNCH.json" in str(issue)
            else:
                raise ValueError("Accepted missing Tech predecessor")
        failed_a = private_failed_a(ns, folder)
    assert not M.HOME.exists()
    print(json.dumps({"status": "WAVE27_PRIVATE_AND_ACTUAL_READ_ONLY_VERIFIED", "actual_predecessor": {
        "fiscal128": actual["fiscal128"]["final"], "daily_month": actual["daily_month"],
        "cross_terminal": actual["cross26"]["final"], "cross_release": actual["cross26"]["same_inode_release"],
        "tech_parent": actual["tech265"]["parent"], "tech_pair": actual["tech265"]["pair"],
        "tech_release": actual["tech265"]["release"], "tech_release_wait": actual["tech265"]["release_wait"],
        "same_inode": actual["same_inode"], "earliest_order_start": actual["cross_release_at"]},
        "actual_stage_validated_in_memory": True, "private_plan": plan, "private_lifecycle": lifecycle,
        "private_failed_a": failed_a, "same_historical_pid_distinct_start_identity_accepted": True,
        "missing_tech_wrong_inode_and_invalid_clocks_refused": True, "runtime_time_and_module_registration": True,
        "issued": False, "production_started": False, "production_lock_opened": False,
        "formal_written": False}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
