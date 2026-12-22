"""Offer 188808's exact original A/B to the current coordinator's leased lane."""
from datetime import datetime, timedelta
import fcntl
import os
from pathlib import Path
import re
import sys

from read_checkpoint import BRIDGE, HERE, NATIVE, OUTPUT, OWNER, PRODUCT, need, module, pin, read
import future

PLAN = HERE / "INSPECT_002.json"
PLAN_SHA = "a8e7af2feb2dc39597196cc60daf4cc0a47b4737b04d88f0ae56efdc8d8713ef"
LOCK = future.LOCK
SCOPE = "tech265.8.2010.188808"
PHASES = (("compute", "A-001"), ("check", "B-001"))


def plan():
    need(pin(PLAN)["sha256"] == PLAN_SHA, "SEALED_CHECKPOINT_REVIEW_CHANGED")
    data = read(PLAN)
    need(data["status"] == "ORIGINAL_2010_188808_C140_COMMITTED_PREFIX_VERIFIED"
         and data["task"] == SCOPE and data["missing_offsets"] == [8, 4, 0]
         and data["future_check_samples"] == 0, "WRONG_EXACT_NATIVE_PLAN")
    return data | {"scope": SCOPE}


def verify_checkpoint(data, complete):
    for ref in [data["frozen_catalogue"], *data["source_frame"], *data["commits"]]:
        need(pin(Path(ref["path"])) == ref, "SEALED_SOURCE_OR_COMMIT_DRIFT:" + ref["path"])
    for phase in data["a_original_phases"]:
        for kind in ("launch", "wait", "report_or_error"):
            ref = phase[kind]
            need(pin(Path(ref["path"])) == ref, "SEALED_OLD_NATIVE_PHASE_DRIFT")
    operator = data["former_operator_error_now_resolves"]
    path = Path(operator["operator"]["path"])
    need(pin(path) == operator["operator"] and pin(Path(operator["registry"]["path"])) == operator["registry"]
         and path.samefile(Path(operator["old"])), "RESOLVED_ORIGINAL_OPERATOR_DRIFT")
    expected = set(range(248, -1 if complete else 8, -4))
    need(set(PRODUCT.glob("block_*")) == {PRODUCT / f"block_{off:03}" for off in expected}
         and not list(PRODUCT.glob(".*pending*")) and read(OUTPUT / "SCOPE.json") == data["binding"]
         and (OUTPUT / "READY.json").exists() is complete and (PRODUCT / "READY.json").exists() is complete,
         "ORIGINAL_OUTPUT_PHASE_BOUNDARY_CHANGED")
    if complete:
        ready = read(OUTPUT / "READY.json")
        need(ready["keys"] == 79632 and ready["binding"] == data["binding"]
             and ready["natives"] == [pin(PRODUCT / "READY.json")], "ORIGINAL_A_READY_BINDING_CHANGED")
        for off in data["missing_offsets"]:
            row = read(PRODUCT / f"block_{off:03}/COMMIT.json")
            need(row["dates"] == data["frozen_days"][off:off + 4] and row["window"] == data["window"]
                 and row["keys"] == 1264 and row["binding"] == data["binding"], "BAD_RESUMED_NATIVE_COMMIT")


def guard(home, data, role):
    calendar = Path(read(OWNER / "SCOPE_READY.json")["calendar"]["path"]).resolve()
    public_metadata = {Path(ref["path"]).resolve() for ref in read(OWNER / "PRODUCTION_RELEASE.json")["pins"]
                       if Path(ref["path"]).suffix == ".json" and "parts" in Path(ref["path"]).parts}
    prior_blocks = {Path(ref["path"]).parent for ref in data["commits"]}
    check = OWNER / f"CHECK_{NATIVE}.json"

    def audit(event, args):
        targets = ()
        if event.startswith("socket."):
            raise PermissionError("NATIVE_CONTINUATION_IS_OFFLINE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(("parts" not in path.parts or path in public_metadata) and path.suffix != ".lock"
                 and (not path.name.endswith((".parquet", ".npz", ".npy", ".csv", ".csv.gz"))
                      or path == calendar or path.is_relative_to(PRODUCT)), f"NO_NEW_QUOTE_OR_PREPARED_READ:{path}")
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                targets = (path,)
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.chmod"):
            targets = args[:1]
            if event == "os.mkdir" and Path(os.fsdecode(args[0])).resolve() == OUTPUT.parent and OUTPUT.parent.is_dir():
                return
        elif event in ("os.rename", "os.link", "os.symlink"):
            targets = args[:2]
        for target in targets:
            path = Path(os.fsdecode(target)).resolve()
            need(path.is_relative_to(home) or (role == "check" and path == check)
                 or (role == "compute" and path.is_relative_to(OUTPUT)
                     and path.name != "SCOPE.json" and path.name != "coordinate_window.parquet"
                     and not path.is_relative_to(PRODUCT / "source_frame")
                     and not any(path.is_relative_to(block) for block in prior_blocks)),
                 f"OLD_OUTPUT_OR_WRONG_OWNER_WRITE:{path}")

    sys.addaudithook(audit)


def worker(home, role, task):
    need(os.environ.get("CODEX_THREAD_ID") == future.ISSUER and (role, task) in PHASES,
         "EXACT_RESEARCH_COORDINATOR_AND_PHASE_REQUIRED")
    dispatch_path = home / "DISPATCH.json"
    dispatch = read(dispatch_path)
    need(pin(dispatch_path)["sha256"] == os.environ.get("PRICE265_188808_DISPATCH_SHA")
         and dispatch["parent"] == os.getppid() and dispatch["plan"] == pin(PLAN)
         and dispatch["runner"] == pin(Path(__file__)) and dispatch["worker"] == pin(Path(sys.argv[0])),
         "ACTUAL_PARENT_AND_DISPATCH_IDENTITY_MISMATCH")
    start, end = [datetime.fromisoformat(dispatch[k]) for k in ("start", "end")]
    need(start <= future.now() < end, "ORIGINAL_PHASE_WINDOW_EXPIRED")
    descriptor = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    actual, root = os.fstat(descriptor), LOCK.stat()
    need(dispatch["lease"] == [actual.st_dev, actual.st_ino] == [root.st_dev, root.st_ino],
         "WRONG_INHERITED_HEAVY_LEASE")
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    data = plan()
    complete = role == "check"
    if complete:
        future.validate_wait(home, "compute", "A-001", data, expected_parent=os.getppid())
    verify_checkpoint(data, complete)
    need(not (OWNER / f"CHECK_{NATIVE}.json").exists(), "ORIGINAL_B_RECEIPT_ALREADY_EXISTS")
    guard(home, data, role)
    sys.path.insert(0, str(BRIDGE))
    adapter = module(BRIDGE / "generic.py", "_original_bucket08_lane").bound("adapter", OWNER)
    if role == "compute":
        result = adapter.compute(NATIVE)
        need(result["complete"] is True and result["published"] == 3 and result["keys"] == 79632
             and result["opens"] == [], "ORIGINAL_A_REOPENED_INPUT_OR_WRONG_NEW_SCOPE")
    else:
        result = adapter.check(NATIVE, allow_empty=True)
        need(result["counts"] == {"structure": {"mode": "full", "checked": 79632, "expected": 79632, "differences": 0},
                                  "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}}
             and result["ready"] == pin(OUTPUT / "READY.json"), "ORIGINAL_NATIVE_B_CHECK_SCOPE_CHANGED")
    verify_checkpoint(data, True)
    future.write(home / f"{task}.json", {"scope": SCOPE, "role": role, "task": task,
                                        "pid": os.getpid(), "parent": os.getppid(), "result": result})


def supervise(home, lease, start, end):
    """Run under a real descriptor already held by the coordinator, after earlier work releases it."""
    need(os.environ.get("CODEX_THREAD_ID") == future.ISSUER and home.resolve() == home and home.parent == HERE
         and re.fullmatch(r"attempt-[0-9]{3}", home.name) and not home.exists()
         and start.utcoffset() is not None and end.utcoffset() is not None
         and start <= future.now() < end <= start + timedelta(minutes=30), "WRONG_COORDINATOR_NATIVE_ATTEMPT")
    l, real = os.fstat(lease.fileno()), LOCK.stat()
    need((l.st_dev, l.st_ino) == (real.st_dev, real.st_ino), "WRONG_INHERITED_HEAVY_LEASE")
    fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    data = plan()
    verify_checkpoint(data, False)
    home.mkdir()
    (home / "tmp").mkdir()
    stub = home / "recover.py"
    stub.write_text(f"from pathlib import Path\nimport sys\nsys.path.insert(0, {str(HERE)!r})\n"
                    f"from run_original import worker\nworker(Path({str(home)!r}), *sys.argv[1:])\n")
    dispatch = future.write(home / "DISPATCH.json", {"parent": os.getpid(), "plan": pin(PLAN),
                            "runner": pin(Path(__file__)), "worker": pin(stub), "start": start.isoformat(),
                            "end": end.isoformat(), "lease": [l.st_dev, l.st_ino]})
    os.environ["PRICE265_188808_DISPATCH_SHA"] = dispatch["sha256"]
    phase = future.original_phase(home, end)
    results = []
    for role, key in PHASES:
        phase(lease, role, key)
        results.append(future.validate_wait(home, role, key, data, expected_parent=os.getpid()))
    return future.write(home / "LANE_RESULT.json", {"status": "ACTUAL_188808_ORIGINAL_A_B_PASSED",
                        "keys": 79632, "new_keys": 3792, "frozen_numeric_samples": 0,
                        "dispatch": dispatch, "results": results})


if __name__ == "__main__":
    data = plan()
    verify_checkpoint(data, False)
    print(f"{SCOPE} original commitments intact. Requires the coordinator's inherited production descriptor.")
