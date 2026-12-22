"""Read the next frozen fiscal scope, its existing inputs and promotion dependencies."""

from collections import Counter
from datetime import datetime, time, timezone
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ROOT = HERE.parents[4]
PREVIOUS = HERE.with_name("wave21") / "controller_candidate"
LAST_SCOPE = "fiscal162.201908.201909"
SCOPE = "fiscal162.201910.201911"
FOLLOWING_SCOPE = "fiscal162.201912.202001"
PERIODS = ["201910", "201911"]
TECH = LANES / "technical/parallel_native_candidate/stage_gate_candidate/after_fiscal_candidate"
PAIR = LANES / "monthly/wave32_candidate"
GUARD_SCRIPT = """
import os
from pathlib import Path
import runpy
import sys

def guard(event, args):
    if event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("preflight may not acquire locks")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0]))
        if path.name in {"v12-heavy.lock", "export.lock"}:
            raise PermissionError("preflight may not open production locks")
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("native preflight may not write")
    if event.startswith("socket."):
        raise PermissionError("preflight may not use network")

sys.addaudithook(guard)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def local_guard(event, args):
    if event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("readback may not acquire locks")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.name in {"v12-heavy.lock", "export.lock"}:
            raise PermissionError("readback may not open production locks")
        if not path.is_relative_to(HERE) and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("readback may write only in private candidate directory")
    if event.startswith("socket."):
        raise PermissionError("readback may not use network")


sys.addaudithook(local_guard)
sys.path.insert(0, str(HERE.with_name("wave20")))
import preflight20 as precedent

A, FROZEN, GUARD = precedent.A, precedent.R.frozen, precedent.GUARD


def read_ref(ref):
    return A.read(A.checked(ref))


def native_queue():
    ready = A.read(A.QUEUE / "READY.json")
    queue = read_ref(ready["config"])
    original = read_ref(ready["original_config"])
    order = [row["id"] for row in queue["tasks"] if row["id"] in ready["changed79"]]
    assert order == [row["id"] for row in original["tasks"] if row["id"] in ready["changed79"]]
    n = order.index(SCOPE)
    assert len(order) == 79 and n == 42 and order[n-1:n+2] == [LAST_SCOPE, SCOPE, FOLLOWING_SCOPE]
    task, = [row for row in queue["tasks"] if row["id"] == SCOPE]
    captured = A.scheduler_capture()["tasks"][SCOPE]
    assert captured["identity"] == ready["changed79"][SCOPE]["new"] and captured["state"] == "pending"
    assert captured["phase"] == "compute" and captured["compute_attempts"] == captured["check_attempts"] == captured["calculated"] == 0
    assert all(captured[key] is None for key in ("pid", "claim_token", "result_identity", "receipt"))
    output, = map(Path, task["outputs"])
    attempt = A.LIVE / "attempts" / SCOPE
    assert output.resolve() == output and attempt.resolve() == attempt and not output.exists() and not attempt.exists()
    inputs = [A.pin(Path(item["path"])) for item in task["inputs"]]
    assert all(item.items() <= observed.items() for item, observed in zip(task["inputs"], inputs, strict=True))
    return {"frozen_queue": ready["config"], "original_queue": ready["original_config"], "whitelist_index": n,
            "neighbors": order[n-1:n+2], "queue_dependencies": task["dependencies"], "task": captured,
            "native_input_refs": inputs, "original_output": str(output), "original_attempt": str(attempt)}, task


def books_state():
    files = {name: A.pin(A.CTL / name) for name in GUARD.NAMES}
    progress = read_ref(files[GUARD.PROGRESS])
    fiscal = progress["FISCAL162_formal_axis_current"]
    index = read_ref(files[GUARD.INDEX])
    events_path = A.checked(files[GUARD.EVENTS])
    with events_path.open(encoding="utf-8") as stream:
        events = [json.loads(line) for line in stream if f'"{LAST_SCOPE}"' in line or f'"{SCOPE}"' in line]
    prior_event, = [row for row in events if row.get("task_id") == LAST_SCOPE]
    assert not any(row.get("task_id") == SCOPE for row in events)
    assert LAST_SCOPE in index["pairs"] and SCOPE not in index["pairs"]
    assert (len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (118, 45401796)
    assert set(PERIODS).isdisjoint(fiscal["accepted_periods"])
    return files, prior_event


def terminal_state():
    receipt = A.read(PREVIOUS / "FORMAL_ACCEPTANCE.json")
    assert receipt["status"] == "PASS_FISCAL_201908_201909_OFFICIAL" and receipt["scope"] == LAST_SCOPE
    assert (receipt["official_months"], receipt["official_keys"], receipt["keys_this_pair"]) == (118, 45401796, 778248)
    assert receipt["samples_this_pair"] == 5832 and receipt["repeat_added"] == 0
    native = read_ref(receipt["actual_native_terminal"])
    release = read_ref(native["release"])
    assert release["acquired"] is release["closed"] is True
    for key in ("original_journal_review", "actual_native_terminal"):
        A.checked(receipt[key])
    artifacts = {}
    for key, path in {
        "technical_native_wait": TECH / "NATIVE_WAIT.json",
        "technical_supplement": TECH / "SUPPLEMENT_RESULT.json",
        "technical_same_inode_release": TECH / "SAME_INODE_RELEASE.json",
        "wave32_formal_joint_post": PAIR / "accepted_native_pair/FORMAL_POST.json",
    }.items():
        artifacts[key] = A.pin(path) if path.is_file() else {"status": "PENDING", "path": str(path)}
    pair_receipt = artifacts["wave32_formal_joint_post"]
    if "sha256" in pair_receipt:
        pair = read_ref(pair_receipt)
        assert pair["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and pair["repeat_added"] == 0
        assert [event["slots"] for event in pair["events"]] == [["month61.36.2017"], ["other39-daily6.63.2023"]]
        for key in ("parent_actual_wait", "same_inode_release"):
            A.checked(pair[key])
        artifacts["wave32_native_wait_and_release"] = {
            key: pair[key] for key in ("parent_actual_wait", "same_inode_release")}
    return {"last_fiscal_confirmed": A.pin(PREVIOUS / "FORMAL_ACCEPTANCE.json"),
            "last_fiscal_same_inode_release": native["release"], "downstream_predecessor_records": artifacts,
            "technical_required": [196163, 196419], "wave32_required": ["other39-daily6.63.2023", "month61.36.2017"]}


def expected_month(expected_ref, period, plan):
    frozen = read_ref(expected_ref)["months"][period]
    path = A.checked(frozen["expected_rows"])
    seen, natives, sources, states = set(), set(), set(), Counter()
    publication, availability = 0, 0
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            key = tuple(row[k] for k in ("source_id", "security_id", "period_id", "signal_available_at"))
            assert key not in seen and row["period_id"] == period
            assert instant(row["signal_available_at"]) == instant(frozen["decision_at"])
            seen.add(key)
            sources.add(row["source_id"])
            natives.add(row["security_id"])
            states[row["state"]] += 1
            publication += row["actual_published_at"] is not None
            availability += row["actual_available_at"] is not None
    local = instant(frozen["decision_at"]).astimezone(ZoneInfo("America/New_York"))
    assert (len(seen), len(sources), len(natives)) == (frozen["keys"], frozen["source_count"], frozen["native_count"])
    assert set(frozen["asof_candidate_counts"]) == natives and dict(states) == frozen["states"]
    assert frozen["decision_at"] == plan["decision_at"] and local.time() == time(16, 0, 1)
    return {"expected_oracle_ref": expected_ref, "expected_rows": frozen["expected_rows"],
            "read_keys": len(seen), "source_components": len(sources), "securities": len(natives),
            "observed_actual_publication_times": publication, "observed_actual_availability_times": availability,
            "states": dict(states), "native_key_pin": frozen["expected_key_sha256"],
            "calendar_cutoff": frozen["decision_at"], "calendar_cutoff_ny": local.isoformat(),
            "full_scope_keys": plan["total_keys"]}


def instant(value):
    return datetime.fromisoformat(value)


def inputs(task):
    policy_ref, policy, factory = FROZEN.context()
    _, _, _, _, _, handle = factory(policy, PERIODS, execution=True)
    plan = handle["calculation_plan"]
    wrapper = Path(task["command"][3])
    argv = ["preflight", SCOPE, policy_ref["path"], policy_ref["sha256"]]
    assert task["command"][4:8] == ["compute", *argv[1:]]
    assert wrapper == FROZEN.VERSIONED / "versioned.py"
    process = subprocess.run([str(A.PYTHON), "-I", "-B", "-c", GUARD_SCRIPT, str(wrapper), *argv],
                             cwd=ROOT, capture_output=True, text=True, timeout=40, check=True)
    cli = json.loads(process.stdout)
    assert cli["scope"] == SCOPE and cli["periods"] == PERIODS and cli["keys"] == plan["month_keys"] == 779868
    assert cli["ready"] == handle["independent_ready"] and not any((cli["effects"], cli["numeric_body_opens"], handle["effects"]))
    prepared = plan["prepared"]
    actual = PREVIOUS / "production_candidate_resume_002"
    previous_staging = A.read(actual / "STAGING.json")
    assert previous_staging["policy"] == policy_ref and previous_staging["prepared_manifest"] == prepared
    previous_verification = A.read(actual / "VERIFICATION.json")
    actual_prior_io = previous_verification["observed_approved_io"]
    trace_ref = actual_prior_io["compute_ledger"]
    with A.checked(trace_ref).open(encoding="utf-8") as stream:
        opened = [row for line in stream if (row := json.loads(line))["event"] == "PREPARED_RETURNED"]
    plan_by_path = {item["path"]: item for item in prepared}
    assert len(opened) == len(prepared) == len(plan_by_path) == 709
    assert {row["path"]: {field: row[field] for field in ("path", "bytes", "sha256")} for row in opened} == plan_by_path
    assert all(Path(item["path"]).resolve() == Path(item["path"]) and
               Path(item["path"]).is_relative_to(ROOT) and Path(item["path"]).stat().st_size == item["bytes"]
               for item in prepared)
    assert sum(item["bytes"] for item in prepared) == cli["prepared_bytes"] == actual_prior_io["compute_prepared_bytes"] == 350760923
    samples = {period: expected_month(pin, period, plan["months"][period]) for period, pin in cli["ready"].items()}
    assert sum(row["full_scope_keys"] for row in samples.values()) == cli["keys"]
    assert sum(row["read_keys"] for row in samples.values()) == 5832
    return {"policy": policy_ref, "versioned_preflight_code": A.pin(wrapper), "calculation_metadata": plan["inputs"],
            "native_argument_vector": [str(A.PYTHON), "-B", str(wrapper), *argv], "native_exit": process.returncode,
            "native_stdout_sha256": sha256(process.stdout.encode()).hexdigest(), "native": cli,
            "input_release_reuse": {"actual_previous_prepared_trace": trace_ref, "same_objects": len(prepared),
               "bytes": cli["prepared_bytes"], "current_body_reads": 0, "current_path_and_size": "all_709_checked",
               "confirmed_prior_raw_original_reads": actual_prior_io["raw_original_inputs"],
               "confirmed_prior_producer_oracle_reads": actual_prior_io["compute_kernel_oracle_reads"]},
            "independent_expected_samples_reopened_for_keys_only": samples,
            "independent_check_completed_on_new_producer_output": False}


def run():
    books, previous_book_event = books_state()
    queue, task = native_queue()
    evidence = inputs(task)
    terminal = terminal_state()
    assert books == books_state()[0] and queue["task"] == A.scheduler_capture()["tasks"][SCOPE]
    return {"status": "PASS_NATIVE_READONLY_PRECHECK_AWAITING_ORDER_AND_PREDECESSORS", "at": A.now(), "scope": SCOPE,
            "original_queue": queue, "formal_three_books_at_readback": books, "previous_fiscal_event": previous_book_event,
            "predecessors": terminal, "precheck": evidence, "current_formal_months": 118, "current_formal_keys": 45401796,
            "expected_months_after_independent_admission": 120,
            "expected_keys_after_independent_admission": 45401796 + evidence["native"]["keys"],
            "strict_publication_pit_independently_proved_in_this_preflight": False,
            "all_keys_independent_arithmetic_verified": False,
            "production_lock_opened_or_acquired": False, "production_started": False, "formal_written": False}


if __name__ == "__main__":
    assert __debug__
    result = run()
    out = Path(mkdtemp(dir=HERE, prefix="readonly-")) / "RESULT.json"
    with out.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert A.read(out) == result
    print(out)
