"""Read-only Wave23 freeze from the registered financial adapter and previous read ledger."""
from collections import Counter
from contextlib import closing
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ROOT = HERE.parents[4]
OLD = HERE.with_name("wave22_controller")
NATIVE = OLD / "native_candidate/attempt-001"
FACTOR = ROOT / "因子研究与量化选股"
ADAPTER = FACTOR / "本地自动流水线_2026-12-03/adapters"
LIVE = ADAPTER.parent / "runtime/state"
WRAPPER = ADAPTER / "author_rule_v2/versioned.py"
POLICY = WRAPPER.with_name("queue_adoption.json")
PRIOR = "fiscal162.201910.201911"
SCOPE = "fiscal162.201912.202001"
PERIODS = ["201912", "202001"]
KEYS = 779868
SAMPLES = 5832
OWNER_ID = "9b399fecedf80e800f0301d5d4bb8dd6057ca7bbc22d8290081dc5f26ad6ed00"
FINGERPRINTS = {
    "201912": ("2019", "2020-01-02T21:00:01+00:00", "ca23230699a3ba33829ebb1fed8fec14faa717016b2ce49d26b1b81dbceef112"),
    "202001": ("2020", "2020-02-03T21:00:01+00:00", "db79b66aa0e377a59e5568a3010cadd46a2a6e174cd62f2545d96f14a81d34b3"),
}
LOCK = LANES / "v12-heavy.lock"
WRITE = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
NO_EFFECTS = {"fcntl.flock", "fcntl.lockf", "os.mkdir", "os.rename", "os.remove",
              "os.rmdir", "os.symlink", "os.link", "os.chmod", "os.truncate", "os.utime"}


def require(valid, reason):
    if not valid:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    require(path.is_absolute() and path.resolve() == path, f"NONCANONICAL_EVIDENCE:{path}")
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def exact(path, ref):
    require(path == Path(ref["path"]) and pin(path) == ref, f"BINDING_DRIFT:{path.name}")
    decoded = read(path)
    require(pin(path) == ref, f"CONCURRENT_EVIDENCE_DRIFT:{path.name}")
    return decoded


def guard(event, args):
    if event in NO_EFFECTS or event.startswith("socket.") or event.startswith("os.exec"):
        raise PermissionError("WAVE23_READ_ONLY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.name.endswith(".lock") or args[2] & WRITE:
            raise PermissionError("WAVE23_FORBIDDEN_OPEN:" + str(path))


def input_guard(previous, trace):
    axis = Path(previous["metadata_inputs"]["axis"]["path"])
    checkpoint = axis.parent.parent / "B_REAL财报162共享接入_v36/public_metadata_checkpoint"
    approved_manifest = read(checkpoint.parent / "delivery_manifest.json")
    allowed_checkpoints = {Path(row["path"]) for row in approved_manifest["files"]
                           if Path(row["path"]).parent == checkpoint}
    counts = Counter()

    def audit(event, args):
        if event.startswith(("sqlite3.", "subprocess.")):
            raise PermissionError("WAVE23_NATIVE_NO_OTHER_ENTRY:" + event)
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        p = Path(os.fsdecode(args[0])).resolve()
        if p.is_relative_to(ROOT):
            require(p.suffix in {".py", ".pyc", ".json"} or p in {axis, trace} or p in allowed_checkpoints,
                    f"WAVE23_VALUE_BODY_OPEN_REFUSED:{p}")
            counts[p.suffix] += 1

    return audit, counts


def source_queue():
    fiscal = read(FACTOR / "中控/新中控接手_2026-12-01/阶段进度百分比_当前.json")["FISCAL162_formal_axis_current"]
    require((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (120, 46181664),
            "FISCAL120_REQUIRED")
    queue = read(FACTOR / "Goal接手推进_2026-12-03/fiscal_queue_v2/READY.json")
    config = exact(Path(queue["config"]["path"]), queue["config"])
    prior = exact(Path(queue["original_config"]["path"]), queue["original_config"])
    whitelist = queue["changed79"]
    order = [task["id"] for task in config["tasks"] if task["id"] in whitelist]
    original_order = [task["id"] for task in prior["tasks"] if task["id"] in whitelist]
    accepted = set(fiscal["accepted_periods"])
    require(order == original_order and len(set(order)) == 79
            and order[42:45] == [PRIOR, SCOPE, "fiscal162.202002.202003"]
            and all(set(item.split(".")[1:]) <= accepted for item in order[:43])
            and accepted.isdisjoint(PERIODS) and whitelist[SCOPE]["new"] == OWNER_ID,
            "FROZEN_QUEUE_IDENTITY")
    task, = [row for row in config["tasks"] if row["id"] == SCOPE]
    db_uri = (LIVE / "pipeline.sqlite3").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(db_uri, uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        found = db.execute("SELECT * FROM tasks WHERE id=?", (SCOPE,)).fetchone()
    require(found is not None, "WAVE23_MISSING_ORIGINAL_SCHEDULER_TASK")
    row = dict(found)
    require((row["identity"], row["state"], row["phase"]) == (OWNER_ID, "pending", "compute")
            and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
            and all(row[k] is None for k in ("pid", "claim_token", "receipt", "result_identity"))
            and (task["resume_policy"], task["max_attempts"]) == ("fresh_only", 1),
            "WAVE23_ORIGINAL_FRESH_OWNER_REQUIRED")
    output, = map(Path, task["outputs"])
    attempt = LIVE / "attempts" / SCOPE
    require(output == ADAPTER / "runs" / SCOPE and output.resolve() == output and not output.exists()
            and attempt.resolve() == attempt and not attempt.exists(), "WAVE23_ORIGINAL_OUTPUT_ALREADY_OWNED")
    inputs = [pin(Path(ref["path"])) for ref in task["inputs"]]
    require(all(ref.items() <= actual.items() for ref, actual in zip(task["inputs"], inputs, strict=True)),
            "WAVE23_ORIGINAL_QUEUE_INPUT_DRIFT")
    return dict(index_zero_based=43, first_pending=SCOPE, previous=PRIOR, frozen_queue=queue["config"],
                identity=OWNER_ID, original_row=row, original_output=str(output), original_attempt=str(attempt),
                resume_policy=task["resume_policy"], max_attempts=task["max_attempts"], native_inputs=inputs,
                dependencies=task["dependencies"], compute_command=task["command"], check_command=task["check_command"])


def native_freeze(previous, trace):
    # Pin the adopted producer before it installs the versioned expectation map.
    require(pin(WRAPPER) == previous["wrapper"] and pin(POLICY) == previous["policy"],
            "FROZEN_PRODUCER_OR_POLICY_DRIFT")
    audit, counts = input_guard(previous, trace)
    sys.addaudithook(audit)
    sys.path.insert(0, str(WRAPPER.parent))
    import versioned
    context = versioned.install()
    policy_ref, policy = versioned.original.config(POLICY, previous["policy"]["sha256"], execution=True)
    _, _, _, _, _, handle = context(policy, PERIODS, execution=True)
    sys.path.remove(str(WRAPPER.parent))
    plan = handle["calculation_plan"]
    prepared = plan["prepared"]
    require(plan["inputs"] == previous["metadata_inputs"] and prepared == previous["prepared_manifest"]
            and len(prepared) == len({row["path"] for row in prepared}) == 709
            and sum(row["bytes"] for row in prepared) == plan["read_once_prepared_bytes"] == 350760923
            and plan["month_keys"] == KEYS and handle["effects"] is False, "FROZEN_FINANCIAL_READSET_OR_PLAN_DRIFT")
    for row in prepared:
        path = Path(row["path"])
        require(path.is_relative_to(ROOT) and path.resolve() == path and path.stat().st_size == row["bytes"],
                f"PREPARED_INPUT_METADATA_DRIFT:{path}")
    expected, calendar = {}, {}
    for month, (year, decision, digest) in FINGERPRINTS.items():
        ready = handle["independent_ready"][month]
        path = Path(ready["path"])
        require(path.name == f"expected_{year}.json" and ready["sha256"] == digest,
                f"WRONG_FROZEN_ORACLE_YEAR:{month}")
        oracle = exact(path, ready)["months"][month]
        body = Path(oracle["expected_rows"]["path"])
        require(body.name == f"{month}.ndjson.gz" and body.is_relative_to(ROOT) and body.resolve() == body
                and body.stat().st_size == oracle["expected_rows"]["bytes"]
                and oracle["decision_at"] == plan["months"][month]["decision_at"] == decision
                and (oracle["keys"], oracle["source_count"], oracle["native_count"]) == (2916, 162, 18)
                and sum(oracle["states"].values()) == 2916
                and plan["months"][month]["total_keys"] == {"201912": 389286, "202001": 390582}[month], f"FROZEN_MONTH_AXIS_OR_SAMPLE_DRIFT:{month}")
        expected[month] = {"ready": ready, "expected_rows": oracle["expected_rows"],
                           "frozen_key_sha256": oracle["expected_key_sha256"],
                           "frozen_sample_count": oracle["keys"], "states": oracle["states"], "year": int(year)}
        calendar[month] = {"decision_at": decision, "keys": plan["months"][month]["total_keys"]}
    require(expected["201912"]["ready"] != expected["202001"]["ready"], "CROSS_YEAR_EXPECTATIONS_MUST_BE_DISTINCT")
    command = [str(WRAPPER), "preflight", SCOPE, str(POLICY), policy_ref["sha256"]]
    sys.argv = command
    versioned.original.main()
    return {"policy": policy_ref, "expected": expected, "calendar": calendar,
            "metadata_inputs": plan["inputs"], "prepared_manifest": prepared, "guarded_project_open_counts": dict(counts)}


def main():
    require(sys.flags.optimize == 0, "UNOPTIMIZED_OWNER_REQUIRED")
    sys.addaudithook(guard)
    previous = read(NATIVE / "STAGING.json")
    queue = source_queue()
    wave22 = pin(OLD / "adoption_candidate/FORMAL_ACCEPTANCE.json")
    trace = read(NATIVE / "VERIFICATION.json")["observed_approved_io"]["compute_ledger"]
    trace_path = Path(trace["path"])
    require(trace_path == NATIVE / "run-001/output/ledger.jsonl" and pin(trace_path) == trace,
            "ORIGINAL_WAVE22_ACTUAL_TRACE_DRIFT")
    opened = [row for line in trace_path.read_bytes().splitlines()
              if (row := json.loads(line))["event"] == "PREPARED_RETURNED"]
    require(len(opened) == 709 and {row["path"]: {k: row[k] for k in ("path", "bytes", "sha256")} for row in opened}
            == {row["path"]: row for row in previous["prepared_manifest"]}, "WAVE22_PREPARED_OPEN_LIST_DRIFT")
    from contextlib import redirect_stdout
    from io import StringIO
    stdout = StringIO()
    with redirect_stdout(stdout):
        freeze = native_freeze(previous, trace_path)
    cli = json.loads(stdout.getvalue())
    require(cli == dict(scope=SCOPE, periods=PERIODS, keys=KEYS, prepared_bytes=350760923,
                        ready={m: r["ready"] for m, r in freeze["expected"].items()},
                        numeric_body_opens=0, effects=False), "ORIGINAL_CLI_NATIVE_PREFLIGHT_MISMATCH")
    require(pin(Path(wave22["path"])) == wave22 and pin(trace_path) == trace,
            "WAVE22_EVIDENCE_CHANGED_WHILE_STAGING")
    result = dict(status="WAVE23_NATIVE_READONLY_STAGING_PASSED", scope=SCOPE, periods=PERIODS,
                  at=datetime.now().astimezone().isoformat(), expected_keys=KEYS, expected_samples=SAMPLES,
                  source_queue=queue, wave22_formal=wave22, prior_same_readset_trace=trace,
                  caps=previous["caps"], shared_lock=previous["shared_lock"],
                  wrapper=previous["wrapper"], producer=previous["producer"], comparator=previous["comparator"],
                  independent_adapter=previous["independent_adapter"],
                  native_preflight={"exit": 0, "stdout": cli, "stdout_sha256": sha256(stdout.getvalue().encode()).hexdigest()},
                  **freeze, numeric_body_opens=0, lock_opened=False, authorization_issued=False,
                  production_started=False, formal_written=False)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
