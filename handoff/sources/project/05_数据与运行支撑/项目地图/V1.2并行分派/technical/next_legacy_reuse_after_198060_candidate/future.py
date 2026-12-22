"""Original A/B worker for the top-level controller's future inherited lease."""
import argparse
import ast
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

from preflight import HERE, LANES, OWNERS, PROJECT, exact, module, need, pin, read, stat_only

TECHNICAL = HERE.parent
LOCK = TECHNICAL.parent / "v12-heavy.lock"
ISSUER = "REF_REDACTED"
CAP = 1 << 30
SUPERVISOR = TECHNICAL / "resume_price265.py"
SUPERVISOR_SHA = "ac9d7ff7284154722bba9790e0009c3ab9168a3bb093df1251f3f04d125f7f72"
PLANS = {
    "2012": "06d37fd29863f5873318554859ce5fafdfed7852e37dcdb8b8f632a9ced3ef5f",
    "2013": "753b08a3d8ee5e50eddf774712c97afff5c0eab4e55a7d926a88ee79bc9168a1",
}


def now():
    return datetime.now(timezone.utc)


def write(path, receipt):
    with path.open("x", encoding="utf-8") as output:
        json.dump(receipt, output, ensure_ascii=False, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    return pin(path)


def plan_for(year):
    native = LANES[year][0]
    ref, raw = exact(HERE / f"PREFLIGHT_{year}_{native}.json")
    need(ref["sha256"] == PLANS[year], "SEALED_YEAR_PREFLIGHT_DRIFT")
    return ref, json.loads(raw)


def expected_contract(year):
    ref, plan = plan_for(year)
    return {
        "scope": plan["scope"], "issuer": ISSUER, "preflight": ref, "supervisor": pin(SUPERVISOR),
        "candidate_code": [pin(HERE / "future.py"), pin(HERE / "preflight.py")],
        "lease_path": str(LOCK), "max_minutes": 50,
    }, plan


def check_state(plan, complete):
    sources = plan["a_b_source"]
    refs = [sources["annual"], sources["entry"], *sources["adapter_and_control"], plan["date_catalogue"],
            *plan["frame"], *plan["old_commit_metadata"]]
    for phase in plan["old_actual_a"]:
        refs.extend(phase[k] for k in ("launch", "wait", "run", "result", "error") if k in phase)
    migration = plan["recovery"]
    refs += [migration["operator"], migration["source"], migration["registry"]]
    for ref in refs:
        need(pin(Path(ref["path"])) == ref, "SEALED_ANCESTOR_DRIFT:" + ref["path"])
    for ref in plan["old_body_identity_without_read"]:
        need(stat_only(Path(ref["path"]), ref["bytes"]) == ref, "OLD_BODY_INODE_DRIFT:" + ref["path"])
    op = Path(migration["operator"]["path"])
    need(Path(migration["old"]).samefile(op) and [op.stat().st_dev, op.stat().st_ino] == migration["same_device_inode"],
         "ORIGINAL_MIGRATION_ALIAS_DRIFT")
    out = Path(plan["old_output"])
    folder = out / str(plan["native"])
    offsets = plan["old_offsets"] + (plan["missing_offsets"] if complete else [])
    need(set(folder.glob("block_*")) == {folder / f"block_{off:03}" for off in offsets}
         and not list(folder.glob(".*pending*"))
         and (out / "READY.json").is_file() is complete and (folder / "READY.json").is_file() is complete,
         "EXACT_PHASE_BOUNDARY_OR_UNSEALED_PARTIAL_REQUIRED")
    if complete:
        ready = read(out / "READY.json")
        need(ready["binding"] == plan["retained_binding"] and ready["keys"] == plan["frozen_observation_keys"]
             and ready["natives"] == [pin(folder / "READY.json")], "ORIGINAL_FINAL_READY_BINDING")
        for off in plan["missing_offsets"]:
            found = read(folder / f"block_{off:03}/COMMIT.json")
            days = plan["frozen_days"][off:off + 4]
            need(found["binding"] == plan["retained_binding"] and found["native"] == plan["native"]
                 and found["dates"] == days and found["keys"] == len(days) * 316,
                 "NATIVE_A_NEW_COMMIT_DOES_NOT_MATCH_FROZEN_DAYS")


def read_guard(plan, destination, role):
    out = Path(plan["old_output"])
    product = out / str(plan["native"])
    old_dirs = [product / f"block_{off:03}" for off in plan["old_offsets"]]
    protected = set(Path(r["path"]) for r in plan["old_body_identity_without_read"] + plan["frame"])
    forbidden = {Path(r["path"]).resolve() for r in plan["prepared_parts_prohibited"]}
    calendar = Path(plan["calendar_metadata"]["path"]).resolve()

    def audit(event, args):
        paths = ()
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path not in forbidden and "parts" not in path.parts and not path.name.endswith(".lock"),
                 "NO_RAW_PREPARED_OR_LOCK_OPEN")
            need(not path.name.endswith((".parquet", ".npz", ".npy", ".csv", ".csv.gz"))
                 or path == calendar or path.is_relative_to(product), "ONLY_OWNED_FACTOR_OUTPUT_OR_FROZEN_CALENDAR")
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                paths = (path,)
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.chmod"):
            paths = args[:1]
            if event == "os.mkdir" and Path(os.fsdecode(paths[0])).resolve() == out.parent and out.parent.is_dir():
                return
        elif event in ("os.rename", "os.link", "os.symlink"):
            paths = args[:2]
        for value in paths:
            if not isinstance(value, (str, bytes, os.PathLike)):
                continue
            path = Path(os.fsdecode(value)).resolve()
            need(path.is_relative_to(destination) or (role == "compute" and path.is_relative_to(out)
                 and path not in protected and not path.is_relative_to(product / "source_frame")
                 and not any(path.is_relative_to(block) for block in old_dirs)), "WRITE_OUTSIDE_NEW_OWNER:" + str(path))
    sys.addaudithook(audit)


def run_a(plan, adapter):
    check_state(plan, complete=False)
    result = adapter.compute(plan["native"])
    need(result["complete"] is True and result["published"] == len(plan["missing_offsets"])
         and result["keys"] == plan["frozen_observation_keys"] and result["opens"] == [],
         "A_MUST_COMPLETE_ONLY_MISSING_BLOCKS_WITH_NO_PREPARED_REOPEN")
    check_state(plan, complete=True)
    return result


def bind_original_b(adapter_path):
    source = adapter_path.read_text()
    node = next(x for x in ast.parse(source).body if isinstance(x, ast.FunctionDef) and x.name == "check")
    body = ast.get_source_segment(source, node)
    sink = " with (HERE/f'CHECK_{native}.json').open('x') as f:json.dump(r,f,ensure_ascii=False,indent=2)"
    need(body.count(sink) == 1, "EXACT_ORIGINAL_B_RECEIPT_SINK_REQUIRED")
    namespace = vars(module(adapter_path, "_original_year_checker_adapter"))
    exec(compile(body.replace(sink, ""), str(adapter_path), "exec"), namespace)
    return namespace["check"]


def run_b(plan, check):
    check_state(plan, complete=True)
    result = check(plan["native"], allow_empty=True)
    wanted = plan["frozen_observation_keys"]
    need(result["native"] == plan["native"] and result["counts"] == {
        "structure": {"mode": "full", "checked": wanted, "expected": wanted, "differences": 0},
        "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0},
    } and result["ready"] == pin(Path(plan["old_output"]) / "READY.json"), "EXACT_ORIGINAL_B_FULL_GRID_AND_ZERO_SAMPLES")
    check_state(plan, complete=True)
    return result


def validate_wait(home, role, task, plan, *, expected_parent):
    folder = home / "native" / task
    launch, wait, rec = folder / f"{role}.launch.json", folder / f"{role}.exit.json", home / f"{task}.json"
    a, w, r = map(read, (launch, wait, rec))
    need(a["pid"] == w["pid"] == r["pid"] and a["identity"] == w["identity"] and a["identity"][0] == w["pid"]
         and a["argv"][-3:] == [str(home / "recover.py"), role, task]
         and w["source"] == "OWN_SUBPROCESS_WAIT" and type(w["native_exit"]) is int and w["native_exit"] == 0
         and w["reason"] is None and r["parent"] == expected_parent
         and (r["scope"], r["role"], r["task"]) == (plan["scope"], role, task), "ACTUAL_MATCHING_NATIVE_WAIT_REQUIRED")
    return {"launch": pin(launch), "wait": pin(wait), "receipt": pin(rec)}


def authorize_worker(home, role, task, year):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_ORIGINAL_CONTROLLER_CHAT_REQUIRED")
    need((role, task) in {("compute", "A-001"), ("check", "B-001")}, "EXACT_NATIVE_LANE_PHASE_REQUIRED")
    binding, plan = expected_contract(year)
    need(home == home.resolve() and home.parent.parent == HERE
         and re.fullmatch(r"attempt-[0-9]{3}", home.parent.name)
         and home.name == f"{year}-{plan['native']}" and Path(sys.argv[0]).resolve() == home / "recover.py",
         "REQUIRE_EXCLUSIVE_YEAR_LANE_OWNER")
    ref, raw = exact(home / "DISPATCH.json")
    need(ref["sha256"] == os.environ.get("PRICE265_YEAR_LANE_DISPATCH_SHA"), "EXACT_CONTROLLER_DISPATCH_PIN_REQUIRED")
    request = json.loads(raw)
    need(request["binding"] == binding and binding["supervisor"]["sha256"] == SUPERVISOR_SHA
         and request["source"] == "ORIGINAL_CONTROLLER_SHARED_LEASE_LANE"
         and request["lane_supervisor_pid"] == os.getppid() and request["worker"] == pin(home / "recover.py"),
         "ACTUAL_PARENT_SCOPE_CODE_OR_WORKER_RECEIPT_MISMATCH")
    start, end = (datetime.fromisoformat(request[k]) for k in ("start_at", "end_at"))
    need(start.utcoffset() is not None and end.utcoffset() is not None and start <= now() < end
         and end - start <= timedelta(minutes=binding["max_minutes"]), "SHORT_CONTROLLER_SLOT_NOT_ACTIVE")
    st = os.fstat(int(os.environ["V12_PRICE265_SHARED_LOCK_FD"]))
    lease = request["lease"]
    need(lease == {"path": str(LOCK), "device": st.st_dev, "inode": st.st_ino}
         and LOCK.stat().st_dev == st.st_dev and LOCK.stat().st_ino == st.st_ino,
         "EXACT_INHERITED_PRODUCTION_INODE_REQUIRED")
    fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return plan


def worker(home, year, role, task):
    home = Path(home)
    plan = authorize_worker(home, role, task, year)
    receipt = home / f"{task}.json"
    need(not receipt.exists(), "PRESERVE_PRIOR_PHASE_RESULT")
    if role == "check":
        validate_wait(home, "compute", "A-001", plan, expected_parent=os.getppid())
    read_guard(plan, home, role)
    adapter_path = OWNERS / year / "adapter.py"
    result = (run_a(plan, module(adapter_path, "_original_year_compute_adapter")) if role == "compute"
              else run_b(plan, bind_original_b(adapter_path)))
    write(receipt, {"scope": plan["scope"], "role": role, "task": task, "pid": os.getpid(),
                    "parent": os.getppid(), "result": result, "formal_credit": 0})


def original_phase(home, deadline, lock_path=LOCK):
    ref, raw = exact(SUPERVISOR)
    need(ref["sha256"] == SUPERVISOR_SHA, "ORIGINAL_RESOURCE_PHASE_SOURCE_DRIFT")
    original = next(x for x in ast.parse(raw).body if isinstance(x, ast.FunctionDef) and x.name == "phase")
    source = ast.get_source_segment(raw.decode(), original)
    for old, new in (("time.monotonic() - start > 7200", "time.monotonic() - start > 7200 or now() >= deadline"),
                     ('[sys.executable, "-B", "-u"', '[sys.executable, "-I", "-B", "-u"')):
        need(source.count(old) == 1, "ORIGINAL_RESOURCE_PHASE_ADAPT_POINT_DRIFT")
        source = source.replace(old, new)
    sys.path.insert(0, str(PROJECT / "因子研究与量化选股/本地自动流水线_2026-12-03/scheduler_v2"))
    from processes import group_rss, process_identity
    ns = globals() | {"RUN": home, "LOCK": lock_path, "evidence": SimpleNamespace(need=need),
                      "deadline": deadline, "group_rss": group_rss, "process_identity": process_identity}
    exec(compile(source, str(SUPERVISOR), "exec"), ns)
    return ns["phase"]


def supervise_lane(home, year, lease, start, end):
    """Attach this lane to the controller's already authorized, inherited descriptor."""
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_ORIGINAL_CONTROLLER_CHAT_REQUIRED")
    binding, plan = expected_contract(year)
    need(home == home.resolve() and home.parent.parent == HERE
         and re.fullmatch(r"attempt-[0-9]{3}", home.parent.name)
         and home.name == f"{year}-{plan['native']}" and not home.exists(),
         "REQUIRE_FRESH_EXCLUSIVE_YEAR_LANE_OWNER")
    need(start.utcoffset() is not None and end.utcoffset() is not None and start <= now() < end
         and end - start <= timedelta(minutes=binding["max_minutes"]), "SHORT_CONTROLLER_SLOT_NOT_ACTIVE")
    info, live = os.fstat(lease.fileno()), LOCK.lstat()
    need((info.st_dev, info.st_ino) == (live.st_dev, live.st_ino) and LOCK.resolve() == LOCK,
         "EXACT_INHERITED_PRODUCTION_INODE_REQUIRED")
    fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    check_state(plan, complete=False)
    home.mkdir()
    (home / "tmp").mkdir()
    wrapper = home / "recover.py"
    with wrapper.open("x", encoding="utf-8") as stream:
        stream.write(f"import sys\nsys.path.insert(0, {str(HERE)!r})\nfrom future import worker\n"
                     f"worker({str(home)!r}, {year!r}, *sys.argv[1:])\n")
    dispatch = write(home / "DISPATCH.json", {"binding": binding, "source": "ORIGINAL_CONTROLLER_SHARED_LEASE_LANE",
                     "lane_supervisor_pid": os.getpid(), "worker": pin(wrapper), "start_at": start.isoformat(),
                     "end_at": end.isoformat(), "lease": {"path": str(LOCK), "device": info.st_dev, "inode": info.st_ino}})
    os.environ["PRICE265_YEAR_LANE_DISPATCH_SHA"] = dispatch["sha256"]
    phase = original_phase(home, end)
    actual = []
    for role, task in (("compute", "A-001"), ("check", "B-001")):
        need(now() < end, "SHORT_CONTROLLER_SLOT_EXPIRED_BEFORE_NEXT_PHASE")
        phase(lease, role, task)
        actual.append(validate_wait(home, role, task, plan, expected_parent=os.getpid()))
    return write(home / "LANE_RESULT.json", {"status": "ACTUAL_ORIGINAL_A_AND_B_PASSED", "scope": plan["scope"],
                 "dispatch": dispatch, "actual": actual, "keys": plan["frozen_observation_keys"],
                 "frozen_numeric_samples": 0, "formal_credit": 0})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("template", "verify-retained"))
    parser.add_argument("year", choices=LANES)
    args = parser.parse_args()
    contract, plan = expected_contract(args.year)
    from preflight import protected_reads
    protected_reads()
    check_state(plan, complete=False)
    if args.mode == "template":
        print(json.dumps({"status": "TEMPLATE_ONLY", "binding": contract,
                          "controller_supplies": ["source", "lane_supervisor_pid", "worker", "start_at", "end_at", "lease"]},
                         ensure_ascii=False, indent=2))
    else:
        print(json.dumps({"status": "VERIFIED_RETAINED_INCOMPLETE", "scope": plan["scope"],
                          "blocks": len(plan["old_offsets"]), "missing": plan["missing_offsets"], "formal_credit": 0},
                         ensure_ascii=False))
