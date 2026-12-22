"""Reread original D111 item 53 without opening the production lock or financial bodies."""
from contextlib import closing, redirect_stdout
from datetime import datetime
from io import StringIO
import inspect
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
FISCAL = HERE.parent
LANES = FISCAL.parent
SCOPE = "fiscal162.202107.202108"
PRIOR = "fiscal162.202105.202106"
PERIODS = ["202107", "202108"]
KEYS = 980262
W29 = FISCAL / "wave29_next_frozen_candidate"
W30 = FISCAL / "wave30_202103_202104_readonly_candidate"
W31 = FISCAL / "wave31_next_frozen_readonly_candidate"
CROSS = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate"
PAIR = LANES / "monthly/next_after_day908_month666_candidate"


def module(path, digest, name):
    from hashlib import sha256
    from importlib.util import module_from_spec, spec_from_file_location
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("ORIGINAL_SOURCE_CHANGED:" + str(path))
    obj = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = obj
    exec(compile(raw, str(path), "exec"), vars(obj))
    return obj


def scheduler(old, native):
    # Copy only the scheduler database and WAL, leaving SQLite's shared-memory
    # bookkeeping confined to the candidate directory.
    db = native.LIVE / "pipeline.sqlite3"
    files = (db, db.with_name(db.name + "-wal"))
    refs = [old.pin(path) for path in files]
    with TemporaryDirectory(prefix="scheduler-readonly-", dir=HERE) as directory:
        for path, ref in zip(files, refs, strict=True):
            snapshot = Path(directory) / path.name
            snapshot.write_bytes(path.read_bytes())
            old.need(old.pin(snapshot)["sha256"] == ref["sha256"], "SCHEDULER_CAPTURE_MOVED")
        local_db = Path(directory) / db.name
        with closing(sqlite3.connect(local_db.as_uri() + "?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only=ON")
            row = dict(conn.execute("SELECT * FROM tasks WHERE id=?", (SCOPE,)).fetchone())
    old.need(refs == [old.pin(path) for path in files], "ORIGINAL_SCHEDULER_CHANGED_DURING_CAPTURE")
    status_pin = old.pin(native.LIVE / "status.json")
    board = old.exact(status_pin)
    entry, = [item for item in board["issues"] if item["id"] == SCOPE]
    old.need(entry["state"] == row["state"] and entry["reason"] == row["reason"] and
             not [item for item in board["active_tasks"] if item.get("id") == SCOPE or item.get("task_id") == SCOPE],
             "ORIGINAL_SCHEDULER_SUMMARY_DISAGREES")
    return {"database_and_wal_original": refs, "original_status": status_pin, "task": row}


def queue(old, draft, state):
    revisions = old.exact(draft["queue"]["queue_revision"])
    changed = revisions["changed79"]
    original, effective = [old.exact(revisions[key]) for key in ("original_config", "config")]
    orders = [[task["id"] for task in layer["tasks"] if task["id"] in changed]
              for layer in (original, effective)]
    old.need(orders[0] == orders[1] and len(set(orders[0])) == 79
             and orders[0][51:53] == [PRIOR, SCOPE], "WRONG_D111_FROZEN_ORDER")
    task, = [item for item in effective["tasks"] if item["id"] == SCOPE]
    original_task, = [item for item in original["tasks"] if item["id"] == SCOPE]
    row = state["task"]
    old.need(task["dependencies"] == original_task["dependencies"] == []
             and (task["resume_policy"], task["max_attempts"], task["timeout_seconds"]) == ("fresh_only", 1, 7200)
             and (row["identity"], row["state"], row["phase"]) == (changed[SCOPE]["new"], "pending", "compute")
             and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
             and all(row[key] is None for key in ("pid", "claim_token", "receipt", "result_identity")),
             "ORIGINAL_FRESH_SLOT_ALREADY_TOUCHED_OR_CHANGED")
    for expected_ref in task["inputs"]:
        old.need(expected_ref.items() <= old.pin(Path(expected_ref["path"])).items(), "ORIGINAL_TASK_INPUT_CHANGED")
    result = {"ordinal": 53, "original_revision": draft["queue"]["queue_revision"],
              "original_config": revisions["original_config"], "effective_config": revisions["config"],
              "neighbors_52_54": orders[0][51:54], "current_owner": changed[SCOPE],
              "role_policy": {key: task[key] for key in ("dependencies", "resume_policy", "max_attempts", "resource_class",
                                                       "timeout_seconds", "cwd")}}
    return task, result


def scope_status(old, ledger):
    watch = {"wave31_real_launch": W31 / "managed_retry003/attempt-003/controller_launch/LAUNCH.json",
             "wave31_real_parent": W31 / "managed_retry003/attempt-003/controller_launch/WAIT.json",
             "wave31_real_terminal": W31 / "managed_retry003/attempt-003/controller_launch/NATIVE_TERMINAL_READBACK.json",
             "wave31_real_release": W31 / "managed_retry003/attempt-003/controller_launch/SAME_INODE_RELEASE.json",
             "wave31_formal_138": W31 / "adoption_candidate/FINAL_READBACK.json",
             "cross_real_parent": CROSS / "attempt-001/WAIT.json",
             "cross_real_terminal": CROSS / "attempt-001/NATIVE_TERMINAL_READBACK.json",
             "cross_real_release": CROSS / "attempt-001/SAME_INODE_RELEASE.json"}
    refs = {name: old.pin(path) for name, path in watch.items() if path.is_file()}
    pair_ref = old.pin(PAIR / "RELEASE.json", "08e76548f7733b86bcc221c1ed59b8c2c8e3004265ba2e2da6d80e46d65e3c6f")
    pair = old.exact(pair_ref)
    old.need(pair["shared_priority"] == [PRIOR, "cross26.00.2017.segment.080_088",
                                        "other39-daily6.06.2024", "month61.31.2019"], "CONTROLLER_SELECTED_PAIR_CHANGED")
    axis = old.exact(ledger["阶段进度百分比_当前.json"])
    index = old.exact(ledger["自动财报162阶段验收索引_v1.json"])
    fiscal = axis["FISCAL162_formal_axis_current"]
    accepted = set(fiscal["accepted_periods"])
    observed = {"fiscal": [len(accepted), fiscal["accepted_keys"]]}
    for role, key in (("daily", "OTHER39_daily6_formal_axis_current"), ("monthly", "MONTH61_formal_axis_current")):
        observed[role] = [axis[key]["accepted_bucket_years"], axis[key]["accepted_keys"]]
    old.need(set(PERIODS).isdisjoint(accepted) and SCOPE not in index["pairs"],
             "TARGET_ALREADY_FORMAL_REQUIRE_NEW_QUEUE_READBACK")
    return {"observed_live": observed, "actual_receipt_metadata_found": refs,
            "canonical_receipts_missing": {name: str(path) for name, path in watch.items() if name not in refs},
            "joint_candidate_selection_only": pair_ref,
            "joint_next_requires_real": ["daily06 actual parent and A/B", "month31 actual parent and A/B",
                                         "joint actual same-inode release and formal daily909/month667"],
            "bound_chain": [*pair["shared_priority"], SCOPE],
            "current_canonical_book_snapshot": ledger}


def original_native(old, checker, draft, task, original_output):
    import versioned
    anchor_ref = old.pin(checker.previous.PRIOR_PIN, checker.previous.PRIOR_SHA)
    anchor = old.exact(old.exact(old.exact(anchor_ref)["approved_source_anchor"])["frozen_anchor"])
    audit, _ = checker.P.input_guard(anchor, Path(anchor["prior_same_readset_trace"]["path"]))
    watch = True

    def fence(event, args):
        if watch:
            audit(event, args)

    sys.addaudithook(fence)
    argv = draft["native_preflight"]["argv"].copy()
    old.need(argv[3] == "preflight" and Path(argv[2]) == checker.P.WRAPPER and Path(argv[-2]) == checker.P.POLICY,
             "ONLY_THE_ORIGINAL_READ_ONLY_SELECTOR")
    argv[4] = SCOPE
    out = StringIO()
    previous_args = sys.argv
    try:
        sys.argv = argv[2:]
        with redirect_stdout(out):
            versioned.main()
    finally:
        sys.argv = previous_args
        watch = False
    native = json.loads(out.getvalue())
    matched, = [row for row in old.exact(draft["queue"]["prior_ALL79_exact_metadata"])["results"] if row["scope"] == SCOPE]
    old.need(native["periods"] == PERIODS and native["scope"] == SCOPE and native["keys"] == matched["keys"] == KEYS
             and native["ready"] == matched["ready"] and native["numeric_body_opens"] == 0 and native["effects"] is False,
             "ORIGINAL_TASK53_PLAN_DIFFERS_FROM_APPROVED_ALL79")
    body = inspect.getsource(old.native_months)
    old.need(body.count("910116") == 2, "ORIGINAL_MONTH_VERIFIER_SOURCE_SITE_CHANGED")
    env = vars(old) | {"PERIODS": PERIODS, "SCOPE": SCOPE}
    exec(compile(body.replace("910116", str(KEYS)), old.__file__, "exec"), env)
    verified = env["native_months"](checker, draft, {"native": native, "original_output_absent": str(original_output)}, task)
    return argv, verified


def main():
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("RUN_ISOLATED_READ_ONLY_PREVIEW")
    old = module(W30 / "preflight.py", "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1",
                 "_wave30_proven_frozen_manifest")
    checker = module(W29 / "controller_handoff_repair/check_next_fiscal_metadata.py", old.CHECKER_SHA,
                     "_original_fiscal_metadata_dependencies")
    P, W = checker.P, checker.W
    draft_ref = old.pin(W29 / "ACTUAL_PREFLIGHT.json", old.W29_METADATA_SHA)
    draft = old.exact(draft_ref)
    state = scheduler(old, P)
    old.metadata_guard({Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]})
    old.need(not (W.JOURNAL / "active.json").exists(), "WAIT_ACTUAL_SHARED_JOURNAL")
    books = {name: old.pin(W.CONTROL / name) for name in W.BOOKS}
    task, task_order = queue(old, draft, state)
    output, = map(Path, task["outputs"])
    attempt = P.LIVE / "attempts" / SCOPE
    old.need(output == P.ADAPTER / "runs" / SCOPE and all(path.resolve() == path and not path.exists() and not path.is_symlink()
                                                          for path in (output, attempt)), "ORIGINAL_OWNER_ALREADY_PRESENT")
    sys.path.insert(0, str(P.WRAPPER.parent))
    argv, verified = original_native(old, checker, draft, task, output)
    roles = {"A": "D111 frozen production and complete structural keys", "B": "C119 2021 original independent fixed expectations",
             "controller": "unique shared lock handoff, real parent/A/B receipts and formal three-book publication"}
    overlap = P.FACTOR / "Goal接手推进_2026-12-03/fiscal_annual_overlap_full_audit/slice_202107_202109/expected_candidate/READY.json"
    overlap_pin = old.pin(overlap)
    prior_overlap = old.exact(overlap_pin)
    old.need(prior_overlap["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE" and prior_overlap["effects"] is False,
             "OLDER_OVERLAP_STUDY_PROMOTED")
    pending = scope_status(old, books)
    old.need(all(old.pin(W.CONTROL / name) == ref for name, ref in books.items())
             and not (W.JOURNAL / "active.json").exists() and not output.exists() and not attempt.exists(),
             "LIVE_FORMAL_OR_OWNER_MOVED")
    return {"status": "PASS_FROZEN_TASK53_READ_ONLY_WAIT_ACTUAL_PREDECESSORS", "at": datetime.now().astimezone().isoformat(),
            "scope": SCOPE, "queue": task_order, "native_preflight_argv": argv, "native_preflight_exit": 0,
            "keys": KEYS, "fixed_samples": 5832, "verified_original_inputs": verified, "roles": roles,
            "inventory": state | {"original_output_absent": str(output), "original_attempt_absent": str(attempt),
                                  "older_overlapping_material": overlap_pin, "older_material_can_credit_output": False},
            "original_licensed_metadata_precedent": draft_ref, "licenses": draft["license_receipts"],
            "predecessors": pending, "production_started": False, "production_lock_opened": False,
            "numeric_body_opens": 0, "signed": False, "formal_written": False}


if __name__ == "__main__":
    try:
        answer, code = main(), 0
    except (AssertionError, KeyError, OSError, ValueError, TypeError, IndexError, sqlite3.Error) as issue:
        answer, code = {"status": "REFUSED_READ_ONLY_PRESERVE", "scope": SCOPE, "reason": str(issue)}, 2
    print(json.dumps(answer, ensure_ascii=False, indent=2))
    raise SystemExit(code)
