"""Read the first unposted fiscal pair using its original validated scope."""
from datetime import datetime, time, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PRIOR = HERE.with_name("wave19")
sys.path.insert(0, str(PRIOR / "production_candidate"))
import wave19_run as previous

A, R, GUARD = previous.A, previous.R, previous.GUARD
PERIODS = ["201906", "201907"]
SCOPE = "fiscal162." + ".".join(PERIODS)
KEYS = 778086
PRECHECK = HERE / "MODERATOR_ORIGINAL_PREFLIGHT.json"
PRIOR_SNAPSHOT = PRIOR / "production_candidate/STAGING.json"
PRIOR_VERIFICATION = PRIOR / "production_candidate/VERIFICATION.json"
PRIOR_FORMAL = PRIOR / "adoption_candidate/FORMAL_ACCEPTANCE.json"
PAIR = HERE.parents[1] / "monthly/wave30/accepted_native_pair/FORMAL_POST.json"
BOUNDARY = (114, 43845462)


def checked(ref):
    return A.read(A.checked(ref))


def read_ledger():
    previous_receipt = A.read(PRIOR_FORMAL)
    pair = A.read(PAIR)
    assert previous_receipt["task"] == previous.SCOPE and previous_receipt["repeat_added"] == 0
    assert (previous_receipt["official_months"], previous_receipt["official_keys"]) == BOUNDARY
    index_ref = previous_receipt["formal_index"]
    control = A.checked(index_ref).parent
    files = {filename: A.pin(control / filename) for filename in GUARD.NAMES}
    assert files[GUARD.INDEX] == index_ref
    progress = checked(files[GUARD.PROGRESS])
    index = checked(index_ref)
    fiscal = progress["FISCAL162_formal_axis_current"]
    assert (len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == BOUNDARY
    assert set(PERIODS).isdisjoint(fiscal["accepted_periods"]) and SCOPE not in index["pairs"]
    events = [json.loads(line) for line in A.checked(files[GUARD.EVENTS]).read_bytes().splitlines()]
    assert pair["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and events[-2:] == pair["events"]
    assert [event["slots"] for event in events[-2:]] == [["month61.31.2017"], ["other39-daily6.61.2023"]]
    assert all([progress[key]["accepted_bucket_years"], progress[key]["accepted_keys"]] == totals
               for key, totals in pair["counts"].items())
    event, = [row for row in events if row.get("task_id") == previous.SCOPE]
    assert event["accepted_keys"] == fiscal["accepted_keys"]
    return files, fiscal, index, event


def source_scope(fiscal):
    status = A.read(A.QUEUE / "READY.json")
    queue = checked(status["config"])
    original = checked(status["original_config"])
    whitelist = status["changed79"]
    order = [task["id"] for task in queue["tasks"] if task["id"] in whitelist]
    assert len(order) == 79 and order == [task["id"] for task in original["tasks"] if task["id"] in whitelist]
    booked = set(fiscal["accepted_periods"])
    index = order.index(SCOPE)
    assert order[index - 1] == previous.SCOPE
    assert all(set(scope.split(".")[1:]) <= booked for scope in order[:index])
    assert set(PERIODS).isdisjoint(booked)
    task, = [task for task in queue["tasks"] if task["id"] == SCOPE]
    found = A.scheduler_capture()["tasks"][SCOPE]
    assert found["identity"] == whitelist[SCOPE]["new"] and found["phase"] == "compute"
    assert found["state"] == "pending" and found["compute_attempts"] == found["check_attempts"] == found["calculated"] == 0
    assert all(found[key] is None for key in ("pid", "claim_token", "receipt", "result_identity"))
    output = Path(task["outputs"][0])
    attempt = A.LIVE / "attempts" / SCOPE
    assert output.resolve() == output and attempt.resolve() == attempt
    assert not output.exists() and not attempt.exists()
    input_refs = []
    for ref in task["inputs"]:
        observed = A.pin(Path(ref["path"]))
        assert all(observed[key] == value for key, value in ref.items())
        input_refs.append(observed)
    return {"index_zero_based": index, "first_pending": SCOPE, "previous": order[index - 1],
            "frozen_queue": status["config"], "identity": found["identity"], "original_row": found,
            "original_output": str(output), "original_attempt": str(attempt),
            "resume_policy": task["resume_policy"], "max_attempts": task["max_attempts"],
            "native_inputs": input_refs}


def inputs():
    policy_ref, policy, factory = R.frozen.context()
    _, _, _, _, _, handle = factory(policy, PERIODS, execution=True)
    plan = handle["calculation_plan"]
    prior = A.read(PRIOR_SNAPSHOT)
    prior_result = A.read(PRIOR_VERIFICATION)
    prepared = plan["prepared"]
    assert prior["policy"] == policy_ref and prior["prepared_manifest"] == prepared and len(prepared) == 709
    assert sum(ref["bytes"] for ref in prepared) == plan["read_once_prepared_bytes"] == 350760923
    assert plan["month_keys"] == KEYS and not handle["effects"]
    trace_path = Path(prior_result["producer_ready"]["path"]).with_name("ledger.jsonl")
    trace_ref = A.pin(trace_path)
    rows = [json.loads(line) for line in A.checked(trace_ref).read_bytes().splitlines()]
    actual_opened = [row for row in rows if row["event"] == "PREPARED_RETURNED"]
    assert len(actual_opened) == len(prepared)
    assert {r["path"]: {k:r[k] for k in ("path", "bytes", "sha256")} for r in actual_opened} == {
        r["path"]: r for r in prepared}
    for ref in prepared:
        path = Path(ref["path"])
        assert path.resolve() == path and path.is_relative_to(A.ROOT) and path.stat().st_size == ref["bytes"]
    cmd = [str(A.ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(R.frozen.VERSIONED / "versioned.py"),
           "preflight", SCOPE, policy_ref["path"], policy_ref["sha256"]]
    run = subprocess.run(cmd, capture_output=True, text=True, timeout=25, check=True, cwd=A.ROOT)
    preflight = json.loads(run.stdout)
    assert preflight["scope"] == SCOPE and preflight["keys"] == KEYS and preflight["periods"] == PERIODS
    assert preflight["ready"] == handle["independent_ready"] and preflight["numeric_body_opens"] == 0
    expected, calendar = {}, {}
    for period, pinned in preflight["ready"].items():
        oracle = checked(pinned)["months"][period]
        A.checked(oracle["expected_rows"])
        count = plan["months"][period]["total_keys"]
        clock = oracle["decision_at"]
        local = datetime.fromisoformat(clock).astimezone(ZoneInfo("America/New_York"))
        assert (oracle["keys"], oracle["source_count"], oracle["native_count"]) == (2916, 162, 18)
        assert clock == plan["months"][period]["decision_at"] and local.time() == time(16, 0, 1)
        expected[period] = {"ready": pinned, "expected_rows": oracle["expected_rows"],
                            "frozen_key_sha256": oracle["expected_key_sha256"], "frozen_sample_count": oracle["keys"]}
        calendar[period] = {"decision_at": clock, "keys": count}
    assert sum(item["keys"] for item in calendar.values()) == KEYS
    checks = {"policy": policy_ref, "producer": A.pin(R.frozen.ADAPTER / "entry.py"),
              "wrapper": A.pin(R.frozen.VERSIONED / "versioned.py"),
              "independent_adapter": A.pin(R.frozen.ADAPTER / "check_fiscal.py"),
              "comparator": policy["adapter_controls"]["fiscal_comparator"], "calendar": calendar,
              "expected": expected, "prepared_manifest": prepared, "metadata_inputs": plan["inputs"],
              "prior_same_readset_trace": trace_ref}
    return checks, {"argv": cmd, "exit": run.returncode, "stdout": preflight,
                    "stdout_sha256": sha256(run.stdout.encode()).hexdigest()}


def prepare():
    before, fiscal, _, _ = read_ledger()
    owner = source_scope(fiscal)
    bindings, native = inputs()
    assert before == read_ledger()[0]
    return {"status": "FROZEN_FISCAL_JUNE_JULY_NATIVE_PREFLIGHT_PASSED", "scope": SCOPE,
            "at": datetime.now(timezone.utc).isoformat(), "frozen_scheduler": owner,
            "formal_three_books": before, "native": native, "bindings": bindings,
            "prior_fiscal": A.pin(PRIOR_FORMAL), "previous_daily_monthly": A.pin(PAIR),
            "prepared_body_hash_scope": "prior actual read ledger; current path and size checked",
            "expected_keys": KEYS, "fixed_samples": 5832, "formal_write": False, "production_started": False}


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] == ["preflight"]
    result = prepare()
    with PRECHECK.open("x", encoding="utf-8") as out:
        json.dump(result, out, ensure_ascii=False, indent=2)
        out.write("\n")
    assert A.read(PRECHECK) == result
    print(PRECHECK, result["bindings"]["calendar"])
