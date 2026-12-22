"""Independent read-only PRICE77 fixed-date adoption check for real predecessor and live metadata."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
NINE = HERE.parent
sys.path[:0] = [str(NINE / "adoption_candidate"), str(NINE)]
import adopt
import native_proof as native
from inventory import BATCHES, ELEVEN, ELEVEN_SHA, LOCK, PROJECT, need, raw_pin, read
from priority import PRICE

BASE = PRICE.parent
SEALED = PRICE
NATIVE_CODE = NINE / "managed.py"
OLD_CHECK = adopt.CONTROL / "verify_C100_fixed_prefix_bucket_v1.py"
OLD_CHECK_SHA = "6968dcb50622abb785dc1148faa3abff775317e6636dee9478041e4c75d527ca"
DATE = "2020-12-31"


def guard_project(*, body_allow=(), private_writes=False):
    body_allow = set(body_allow)
    def gate(event, args):
        if event.startswith("socket.") or event in {"fcntl.lockf", "fcntl.flock"}:
            raise PermissionError("INDEPENDENT_PRICE77_OFFLINE_NO_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            p = Path(os.fsdecode(args[0])).resolve()
            need(p != LOCK and not p.name.endswith(".lock"), "INDEPENDENT_PRICE77_NO_PRODUCTION_LEASE_OPEN")
            writing = args[2] & (os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_CREAT | os.O_APPEND)
            if p.is_relative_to(PROJECT):
                need(not writing or private_writes and p.is_relative_to(HERE), "INDEPENDENT_PRICE77_PRIVATE_WRITES_ONLY")
                need(not p.name.endswith((".parquet", ".npz", ".csv", ".gz", ".duckdb", ".sqlite"))
                     or p in body_allow, "INDEPENDENT_PRICE77_EXACT_SEALED_BODY_WHITELIST")
        if event in ("os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink"):
            values = args[:2] if event in ("os.rename", "os.link", "os.symlink") else args[:1]
            need(private_writes and all(Path(os.fsdecode(v)).resolve().is_relative_to(HERE) for v in values),
                 "INDEPENDENT_PRICE77_PRIVATE_MUTATION_ONLY")
    sys.addaudithook(gate)


def frozen():
    raw_pin(ELEVEN, ELEVEN_SHA)
    fref, freeze = read(ELEVEN)
    source = freeze["references"]
    main = read(Path(source["c96_scope_and_readplan"]["path"]), source["c96_scope_and_readplan"])[1]
    plan = read(Path(source["c98_batch_plan"]["path"]), source["c98_batch_plan"])[1]
    need(freeze["endpoint"] == main["date_axis"] and freeze["endpoint"]["observation"] == DATE and plan["sources"] == 77
         and plan["components"] == 107, "INDEPENDENT_PRICE77_FIXED_ENDPOINT_SOURCE_DRIFT")
    return fref, freeze, main, plan


def axis_readback(ctl):
    ledger = adopt.load_ledger()
    raw = adopt.snapshot(ledger, ctl)
    _, axis = adopt.axis_state(raw, adopt.BEFORE)
    old = adopt.selected_events(raw, adopt.BASE_TASKS)
    need([row["task_id"] for row in old] == list(adopt.BASE_TASKS)
         and [row["accepted_keys"] for row in old] == [228338, 243960]
         and not adopt.selected_events(raw, [adopt.TASK]), "INDEPENDENT_PRICE77_ACTUAL_BASELINE_55_OR_WRONG_ACTIVE_STATE")
    return ledger, raw, {"books": adopt.hashes(ledger, raw), "old_formal_events": old, "buckets": len(axis["accepted_buckets"]),
                         "keys": axis["accepted_keys"], "natives": axis["accepted_natives"],
                         "finite": axis["independent_numeric_cases"], "nonfinite": axis["independent_nonfinite_cases"]}


def process_row(runtime, launch):
    actual = runtime.process_identity(launch["pid"])
    need(actual is None or tuple(launch["identity"]) == actual, "INDEPENDENT_PRICE77_STALE_LIVE_PID")
    if actual is None:
        return {"exact_pid_live": False, "ppid": None}
    value = subprocess.run(["/bin/ps", "-p", str(launch["pid"]), "-o", "ppid="], capture_output=True,
                           text=True, check=False, timeout=5)
    need(value.returncode == 0 and int(value.stdout) == launch.get("parent_pid", launch.get("dispatcher_pid")),
         "INDEPENDENT_PRICE77_ACTUAL_PROCESS_PARENT_CHANGED")
    return {"exact_pid_live": True, "ppid": int(value.stdout)}


def closed_bucket(board, home, official, native_ids, order_ref, launch_ref, launch, files):
    a_path = board / "WAIT.json"
    b_path = board / "INDEPENDENT_REVIEW.json"
    audit_path = board / "BODY_OPEN_AUDIT.json"
    state = {}
    if not a_path.is_file():
        need(not b_path.exists(), "INDEPENDENT_PRICE77_B_WITHOUT_ACTUAL_A")
        return state
    a_ref, a = read(a_path)
    need(a["source"] == "OWN_SUBPROCESS_WAIT" and a["launch"] == launch_ref and a["pid"] == launch["pid"]
         and a["scope"] == launch["scope"] and raw_pin(board / "native.log")[0] == a["stdout"],
         "INDEPENDENT_PRICE77_ACTUAL_A_WAIT_DRIFT")
    state["a_wait"] = a_ref
    state["a_exit"] = a["native_exit"]
    if not native.zero(a["native_exit"]):
        need(not b_path.exists(), "INDEPENDENT_PRICE77_FAILED_A_MUST_NOT_HAVE_B")
        return state
    audit_ref, audit = read(audit_path)
    expected = sorted(item["frozen_body_reference"]["path"] for item in official["d74"]["prepared_parts"])
    need(audit["data_bodies"] == expected and audit["bucket"] == official["bucket"]
         and native.zero(audit["raw_vendor_body_opens"]) and native.zero(audit["expected_exit"]),
         "INDEPENDENT_PRICE77_FORMAL_BODY_AUDIT_SHOULD_BE_PINNED")
    state["body_audit"] = audit_ref
    commit_ref, commit = read(home / "bucket_commit.json")
    result_ref, result = read(home / "run1/result.json")
    need(commit["status"] == "COMPLETE_MATCH" and commit["authority"] == order_ref["sha256"]
         and commit["bucket"] == official["bucket"] and commit["output_dir"] == str(home / "run1")
         and commit["result"] == {k: result_ref[k] for k in ("bytes", "sha256")}
         and result["pid"] == launch["pid"] and result["planned_scope"] == DATE
         and result["keys"] == official["keys"] and result["key_sha256"] == official["frozen_key_sha256"]
         and all(Path(name).name == name for name in commit["members"])
         and [item["native"] for item in result["outputs"]] == native_ids and set(files) == set(native_ids)
         and all((home / "run1" / name).stat().st_size == pin["bytes"] for name, pin in commit["members"].items()),
         "INDEPENDENT_PRICE77_SEALED_A_RESULT_METADATA_OR_RANGE_DRIFT")
    state.update(commit=commit_ref, result=result_ref)
    if b_path.is_file():
        b_ref, b = read(b_path)
        need(b["native_wait"] == a_ref, "INDEPENDENT_PRICE77_B_WRONG_PARENT_A")
        state["b_review"] = b_ref
        state["b_exit"] = b["actual_exit"]
        if native.zero(b["actual_exit"]):
            finite, nonfinite = native.bounded_samples(b["result"], official)
            state.update(finite=finite, nonfinite=nonfinite)
    return state


def live(batch):
    guard_project()
    fref, freeze, c96, _ = frozen()
    wanted = {r["bucket"]: r for r in freeze["buckets"]}
    census = {r["bucket"]: r for r in c96["buckets"]}
    runtime = native.managed.runtime(batch)
    stage_ref, stage = read(runtime.STAGE)
    order_ref, order = read(runtime.ORDER)
    parent_ref, parent = read(runtime.BOARD / "LAUNCH.json")
    lease_ref, lease = read(runtime.BOARD / "LEASE.json")
    expect = BATCHES[batch]
    target = runtime.BINDING
    need(parent["source"] == "ACTUAL_CHILD_LAUNCH" and parent["scope"] == order["schema"] == target
         and parent["pid"] == lease["pid"] and parent["identity"] == lease["identity"]
         and parent["argv"][-5:] == [str(NATIVE_CODE), batch, "run", stage_ref["sha256"], order_ref["sha256"]]
         and parent["stage"] == lease["stage"] == order["stage"] == stage_ref
         and parent["order"] == lease["order"] == order_ref
         and lease["same_inode"] == order["same_inode"] == stage["input"]["predecessor_old_pair"]["same_inode"]
         and stage["input"]["scope"]["endpoint"] == DATE and stage["input"]["scope"]["full_history"] is False
         and stage["input"]["scope"]["selection"] == order["buckets"] == list(expect)
         and stage["input"]["approved_sources"]["c96_scope_and_readplan"] == freeze["references"]["c96_scope_and_readplan"]
         and order["entry"] == raw_pin(NATIVE_CODE, native.RUNNER_SHA)[0]
         and order["raw_vendor_reads_allowed"] is False, "INDEPENDENT_PRICE77_STAGE_ORDER_OR_DECLARED_LEASE_DRIFT")
    native.priority.ordered(order["start_at"], parent["at"], lease["at"], order["end_at"])
    parent_state = process_row(runtime, parent)
    rows = []
    for bucket in expect:
        official, = (r for r in stage["input"]["buckets"] if r["bucket"] == bucket)
        need(official == wanted[bucket], "INDEPENDENT_PRICE77_WRONG_ORIGINAL_FROZEN_BUCKET")
        board = runtime.BOARD / f"bucket_{bucket:02d}"
        home = runtime.BUCKETS / f"bucket_{bucket:02d}"
        output = home / "run1"
        launch_ref, launch = read(board / "LAUNCH.json")
        ident_ref, ident = read(board / "IDENTITY.json")
        need(launch["parent_pid"] == ident["parent_pid"] == parent["pid"] and launch["pid"] == ident["pid"]
             and launch["scope"] == ident["scope"] == bucket and launch["source"] == "ACTUAL_CHILD_LAUNCH"
             and ident["same_inode"] == lease["same_inode"] and ident["stage"] == stage_ref and ident["order"] == order_ref
             and launch["argv"][-7:-2] == [str(NATIVE_CODE), batch, "child", str(bucket), launch["argv"][-3]]
             and launch["argv"][-2:] == [stage_ref["sha256"], order_ref["sha256"]],
             "INDEPENDENT_PRICE77_CHILD_INHERITED_BINDING_DRIFT")
        child_state = process_row(runtime, launch)
        stref, start = read(output / "started.json")
        cache_ref, cache = read(output / "cache_receipt.json")
        need(start["pid"] == launch["pid"] and start["resume"] is False and start["release"] == order_ref["sha256"]
             and cache == {"mode": "PREPARED_WINDOW_ONE_PASS", "body_opens": len(official["d74"]["prepared_parts"]),
                            "bytes": official["bytes_planned_first_consumer_pass"]},
             "INDEPENDENT_PRICE77_ORIGINAL_STARTED_OR_PREPARED_CACHE_DRIFT")
        pins = [item["frozen_body_reference"] for item in official["d74"]["prepared_parts"]]
        ledger_ref, raw = raw_pin(output / "read_ledger.jsonl")
        order_rows = [dict(path=ref["path"], bytes=ref["bytes"], sha256=ref["sha256"], event=status)
                      for ref in pins for status in ("STARTED", "RETURNED")]
        need([json.loads(line) for line in raw.splitlines()] == order_rows,
             "INDEPENDENT_PRICE77_PREPARED_READ_LEDGER_WRONG_ORIGINAL_BOUNDARY")
        logging = (board / "native.log").read_bytes().decode().splitlines()
        stamped = [int(m.group(1)) for line in logging if (m := re.match(r"^C98_NATIVE_COMMITTED ([0-9]+) ", line))]
        natives = [r["native"] for r in census[bucket]["targets"]]
        files = sorted(int(path.name.removesuffix(".jsonl.gz")) for path in output.glob("*.jsonl.gz"))
        need(stamped == natives[:len(stamped)] and set(stamped) <= set(files) <= set(natives),
             "INDEPENDENT_PRICE77_NATIVE_COMMIT_METADATA_RANGE")
        closed = closed_bucket(board, home, official, natives, order_ref, launch_ref, launch, files)
        rows.append({"bucket": bucket, "pid": launch["pid"], **child_state, "launch": launch_ref, "identity": ident_ref,
                     "started": stref, "cache": cache_ref, "read_ledger": ledger_ref, "prepared_parts_verified_metadata": len(pins),
                     "observed_native_commit_log_count": len(stamped), "observed_native_output_file_count": len(files),
                     "expected_natives": official["target_natives"], "expected_keys": official["keys"],
                     "fixed_independent_expected": 2 * len(natives), "closed_metadata": closed})
    expected_wait = runtime.BOARD / "WAIT.json"
    actual_parent = read(expected_wait)[1] if expected_wait.is_file() else None
    if actual_parent:
        need(actual_parent["launch"] == parent_ref and actual_parent["source"] == "ACTUAL_PARENT_WAIT"
             and actual_parent["pid"] == parent["pid"] and not parent_state["exact_pid_live"],
             "INDEPENDENT_PRICE77_REAL_PARENT_WAIT_MISMATCH")
    release_ref = None
    release_path = runtime.BOARD / "SAME_INODE_RELEASE.json"
    if release_path.is_file():
        release_ref, release = read(release_path)
        need(actual_parent and native.zero(actual_parent["native_exit"])
             and all(native.zero(row["closed_metadata"].get(k)) for row in rows for k in ("a_exit", "b_exit")),
             "INDEPENDENT_PRICE77_RELEASE_WITHOUT_ACTUAL_A_B_PARENT")
        accepted = [{"bucket": row["bucket"], "wait": row["closed_metadata"]["a_wait"],
                     "independent": row["closed_metadata"]["b_review"], "keys": row["expected_keys"]} for row in rows]
        terminal = {"same_inode": lease["same_inode"], "parent_wait": raw_pin(expected_wait)[0], "accepted": accepted}
        native.check_release(release, terminal, actual_parent, lease["at"])
    return {"status": "LIVE_ORIGINAL_PRICE77_A_METADATA_ONLY" if not actual_parent else "NATIVE_PARENT_TERMINAL_OBSERVED_METADATA_ONLY",
            "at": datetime.now(timezone.utc).isoformat(), "scope": target, "fixed_endpoint": DATE, "frozen": fref,
            "parent": parent_ref, "parent_process": parent_state, "parent_wait": actual_parent,
            "lease_receipt": lease_ref, "release": release_ref, "same_inode_from_original_receipts": lease["same_inode"],
            "rows": rows, "production_lock_opened": False, "inflight_payload_opens": 0, "formal_credit": 0}


def original_old_b(home, c96, bucket, report):
    # Apply the same original B body as the actual formal old review, without its final receipt writer.
    code_ref, raw = raw_pin(OLD_CHECK, OLD_CHECK_SHA)
    source = raw.decode()
    old = source[:source.index("r=Path.cwd()")]
    logic = source[source.index("for name,pin in m['members'].items():"):source.index("with receipt_path.open('x')")]
    data = next(row for row in c96["buckets"] if row["bucket"] == bucket)
    _, m = read(home / "bucket_commit.json")
    env = {"p": home, "s": c96, "m": m, "expected_bucket": data,
           "expected_natives": {r["native"] for r in data["targets"]}, "bucket_id": bucket}
    exec(compile(old + logic, str(OLD_CHECK), "exec"), env)
    need(env["out"] == report, "INDEPENDENT_PRICE77_ORIGINAL_B_REAL_READBACK_CHANGED")
    return code_ref


def historical(replay):
    fref, freeze, c96, c98 = frozen()
    source = freeze["references"]
    directory = Path(source["c100_entry"]["path"]).parent / "buckets"
    buckets = (19, 23)
    old = [(k, directory / f"bucket_{k:02d}") for k in buckets]
    plus = [home / "run1" / name for _, home in old for name in read(home / "bucket_commit.json")[1]["members"]]
    guard_project(body_allow=plus + [Path(c96["date_axis"]["calendar_pin"]["path"])])
    official_ref, official = read(SEALED / "FINAL_READBACK.json")
    ledger, baseline, coverage = axis_readback(SEALED)
    need(official["status"] == "PRICE77_55_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
         and official["formal_written"] is True and official["books"] == coverage["books"]
         and official["transactions"] == list(adopt.BASE_TASKS), "INDEPENDENT_PRICE77_SEALED_55_BOOKS_CHANGED")
    aggregate = read(BASE / "RESULT.json")[1]
    rows = []
    for bucket, home in old:
        wait_ref, wait = read(BASE / f"BUCKET_{bucket:02d}_WAIT.json")
        need(wait in aggregate["actual_exits"] and native.zero(wait["exit"]) and wait["bucket"] == bucket
             and read(Path(wait["receipt"]["path"]), wait["receipt"])[1] == wait["result"]
             and raw_pin(Path(wait["log"]["path"]))[0] == wait["log"],
             "INDEPENDENT_PRICE77_ORIGINAL_HISTORICAL_WAIT_AND_B_CHANGED")
        scope = next(q for q in c96["buckets"] if q["bucket"] == bucket)
        book = next(q for q in c98["buckets"] if q["bucket"] == bucket)
        natives = [r["native"] for r in scope["targets"]]
        ar = read(home / "run1/result.json")[1]
        start = read(home / "run1/started.json")[1]
        want = {"target_natives": len(natives), "keys": book["keys"], "bucket": bucket,
                "frozen_key_sha256": book["key_sha256"], "bytes_planned_first_consumer_pass": book["encoded_bytes"],
                "d74": {"prepared_parts": book["authorized_parts_candidate"]}}
        need(natives == book["ids"] and ar["pid"] == start["pid"] and start["resume"] is False
             and start["release"] == source["original_c100_authority"]["sha256"], "INDEPENDENT_PRICE77_OLD_FIRST_PASS_A_CUSTODY")
        number, state = native.bounded_samples(wait["result"], want)
        commit, result = native.output_refs(home, want, natives, wait["result"], source["original_c100_authority"], ar["pid"])
        rows.append({"bucket": bucket, "native_result_pid": ar["pid"], "independent_b_pid": wait["pid"], "actual_b_wait": wait_ref,
                     "result": result, "commit": commit, "keys": ar["keys"], "finite": number, "nonfinite": state,
                     "member_file_sha_reopened": len(read(home / "bucket_commit.json")[1]["members"]),
                     "actual_original_b_replay_code": original_old_b(home, c96, bucket, wait["result"]) if replay == bucket else None})
    live_ledger, current, live = axis_readback(adopt.CONTROL)
    need(live["old_formal_events"] == coverage["old_formal_events"], "INDEPENDENT_PRICE77_55_EVENT_CHANGED_IN_CURRENT_BOOKS")
    return {"status": "HISTORICAL_FORMAL_C100_OUTPUT_AND_B_SCHEMA_READBACK_COMPATIBLE", "old_formal_55": official_ref,
            "frozen": fref, "old_books": {k: v for k, v in coverage.items() if k != "old_formal_events"},
            "current_books": {k: v for k, v in live.items() if k != "old_formal_events"},
            "current_books_same_as_historical_snapshot": current == baseline,
            "historical_first_pass": rows, "full_history": False, "produced_new_factors": 0, "formal_credit": 0}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="mode", required=True)
    now = sub.add_parser("live")
    now.add_argument("batch", choices=BATCHES)
    old = sub.add_parser("historical")
    old.add_argument("--replay-original-b", type=int, choices=(19, 23))
    args = cli.parse_args()
    os.nice(12)
    output = live(args.batch) if args.mode == "live" else historical(args.replay_original_b)
    print(json.dumps(output, ensure_ascii=False, indent=2))
