"""Exercise real metadata callbacks against a private owner with no production child."""
import ast
import builtins
from datetime import datetime, timedelta, timezone
import dis
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract as c
import controller as ctl
from derive import DONOR
import fiscal_gate
import native
import release

PRIVATE_SOURCE = DONOR.parents[1] / "next_after_day908_month666_candidate/managed_day06_month31_candidate/verify_private.py"
root = Path(mkdtemp(prefix="private-day09-month36-", dir=HERE))


def audit(event, args):
    if event.startswith(("fcntl.", "socket.", "subprocess.")) or event in {"os.fork", "os.posix_spawn"}:
        raise PermissionError("NO_CHILD_OR_LOCK_IN_PRIVATE_REPLAY")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        c.need(path.suffix.lower() not in {".lock", ".parquet", ".npz", ".npy", ".gz", ".zip", ".csv",
                                           ".arrow", ".feather", ".zst", ".sqlite", ".db"}, "NO_PAYLOAD_IN_PRIVATE_REPLAY")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            c.need(path.is_relative_to(root), "ONLY_PRIVATE_REPLAY_WRITES")
    if event in ("os.mkdir", "os.link", "os.rename", "os.unlink", "os.remove"):
        c.need(all(Path(arg).resolve().is_relative_to(root) for arg in args[:2] if isinstance(arg, (str, bytes, Path))),
               "ONLY_PRIVATE_REPLAY_MUTATIONS")


def expect(action, reason):
    try:
        action()
    except (OSError, ValueError) as error:
        c.need(str(error) == reason, "WRONG_REFUSAL:" + str(error))
    else:
        raise ValueError("UNEXPECTEDLY_ACCEPTED:" + reason)
    return reason


def original_private_models(case):
    source = Path(c.pinned(PRIVATE_SOURCE, "e135ad5e53307d228d03a516a9397fc988ca82d14274ec1f80cc68e79fb29c1b")["path"])
    nodes = [fn for fn in ast.parse(source.read_bytes()).body
             if isinstance(fn, ast.FunctionDef) and fn.name in {"month_model", "day_model"}]
    c.need(len(nodes) == 2, "ORIGINAL_PRIVATE_METADATA_MODELS_CHANGED")
    scope = globals().copy()
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec"), scope)
    return {name: scope[name + "_model"](case) for name in ("day", "month")}


def inspect_argv(case):
    source = ast.parse((HERE / "controller.py").read_bytes())
    dispatcher = next(fn for fn in source.body if isinstance(fn, ast.FunctionDef) and fn.name == "dispatch")
    command = next(line.value for line in dispatcher.body if isinstance(line, ast.Assign)
                   and isinstance(line.targets[0], ast.Name) and line.targets[0].id == "cmd")
    jobname = "day09-month36-after-cross112-120"
    job = ctl.open_job(jobname)
    private_args = ctl.SimpleNamespace(job=jobname, formal=root / "private-fixture-path", formal_sha256="PRIVATE_ONLY",
                                       contract_sha256=case[1], wait_seconds=180)
    parent = eval(compile(ast.Expression(command), str(HERE / "controller.py"), "eval"),
                  vars(ctl), {"args": private_args})
    c.need(parent == [str(c.PY), "-I", "-B", "-u", str(HERE / "controller.py"), "parent", "--job", jobname,
                      "--formal", str(private_args.formal), "--formal-sha256", private_args.formal_sha256,
                      "--contract-sha256", case[1], "--wait-seconds", "180"], "CONTROLLER_DISPATCH_ARGV_DRIFT")
    pair = next(fn for fn in source.body if isinstance(fn, ast.FunctionDef) and fn.name == "run_pair")
    argv = {}
    for name in ("start_day", "start_month"):
        function = next(fn for fn in pair.body if isinstance(fn, ast.FunctionDef) and fn.name == name)
        statement = next(line for line in function.body if isinstance(line, ast.Return))
        command = statement.value.elts[0]
        value = eval(compile(ast.Expression(command), str(HERE / "controller.py"), "eval"), vars(ctl),
                     {"job": job, "ticket": {"sha256": "PRIVATE_ONLY"}})
        role = "daily" if name == "start_day" else "month"
        c.need(value == [str(c.PY), "-I", "-B", "-u", str(HERE / "native.py"), role, str(job), "PRIVATE_ONLY"],
               "NATIVE_BRANCH_ARGV_DRIFT:" + role)
        argv[role] = value
    return {"parent": parent, "branches": argv}


def callback_globals(case):
    callbacks = ctl.engine(case[2])
    missing = {}
    for name, fn in vars(callbacks).items():
        seen = {item.argval for item in dis.get_instructions(fn) if item.opname == "LOAD_GLOBAL"}
        missing[name] = sorted(seen - set(fn.__globals__) - set(vars(builtins)))
    c.need(not any(missing.values()), "ORIGINAL_CALLBACK_GLOBALS_NOT_BOUND:" + str(missing))
    return missing


def negatives(case):
    now = datetime.now(timezone.utc)
    elapsed = (now - timedelta(seconds=20)).isoformat()
    trust = {key: elapsed for key in ("closed_at", "posted_at", "last_predecessor_released_at")}
    binding = {"controller_pid": 123, "controller_identity": [123, "private"]}
    good = binding | {"start_at": elapsed, "end_at": (now + timedelta(seconds=60)).isoformat()}
    c.need(ctl.verify_slot(good, binding, 123, (123, "private"), trust, now) > 0, "PRIVATE_VALID_SLOT_REFUSED")
    early = good | {"start_at": (now - timedelta(minutes=1)).isoformat()}
    foreign_scope = case[0] | {"month": case[0]["month"] | {"scope": "month61.32.2019"}}
    return [
        expect(lambda: ctl.verify_slot(early, binding, 123, (123, "private"), trust, now), "PAIR_EXPIRED_OR_PREMATURE_SLOT"),
        expect(lambda: ctl.verify_slot(good, binding, 124, (123, "private"), trust, now), "WRONG_LIVE_PAIR_PARENT"),
        expect(lambda: native.authorize("daily", root, "wrong"), "NATIVE_REQUIRES_CONTROLLER_JOB"),
        expect(lambda: ctl.open_job("day06-month31-after-cross080-088"), "EXACT_JOB_NAME"),
        expect(lambda: c.shape(foreign_scope["month"], case[6]), "MONTH36_FROZEN_OWNER_CONTRACT"),
        expect(lambda: release.actual(ctl.open_job("day09-month36-after-cross112-120")), "WAITING_FOR_REAL_PAIR_PARENT"),
    ]


if __name__ == "__main__":
    c.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATED_PRIVATE_ONLY")
    sys.addaudithook(audit)
    refs, day, month, queue = c.preview_inputs()
    private = {"queue_directory": str(c.DEFAULT_READBACK), "books": queue["formal_three_books"], "queue_baseline_books": queue["formal_three_books"],
               "fiscal": {"final": None}, "shared_lock": c.lock_stat(c.REAL_LOCK)}
    case = c.build_case(private)
    ctl.runtime(case[0]["installed"])
    asked = []
    with patch.object(fiscal_gate, "fiscal_gate", side_effect=lambda lock, formal: asked.append((lock, formal))), \
         patch.object(ctl, "observed_openers", return_value=[]):
        ctl.fresh(case)
    c.need(asked == [(case[0]["shared_lock"], None)], "FRESH_MUST_CALL_SHARED_FISCAL_GATE")
    print(json.dumps({"status": "PRIVATE_ORIGINAL_METADATA_AND_ARGV_PASSED", "fixture_only": True,
                      "source_queue": refs["queue_scan"], "upstream_formal_bound": False,
                      "original_native_models": original_private_models(case),
                      "exact_forward_argv": inspect_argv(case), "unbound_globals": callback_globals(case),
                      "refused": negatives(case), "production_started": False,
                      "production_lock_opened": False, "formal_written": False}, ensure_ascii=False, indent=2))
