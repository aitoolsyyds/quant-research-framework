"""Controller entry for retaining one formally accepted slot outside native production."""
from contextlib import closing
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3
import sys

import fiscal201708_mixed as mixed

WORK = Path(__file__).resolve().parent
ROOT = WORK.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
QUEUE = GOAL / "fiscal_queue_v2"
TARGET = GOAL / "fiscal201606_201607_target_post_v1/target.py"

sys.path.insert(0, str(PIPE / "scheduler_v2"))
import state


def load_target():
    spec = spec_from_file_location("_wave3_mixed_queue_target", TARGET)
    target = module_from_spec(spec)
    sys.modules[spec.name] = target
    spec.loader.exec_module(target)
    return target


def load_queue(core):
    root, _, plan, _ = core.load_plan(QUEUE / "config.json", QUEUE / "registry.json")
    mixed.need(mixed.TASK in plan, "MIXED_RETIRED_TASK_MISSING_FROM_ORIGINAL_PLAN")
    mixed.need(all(mixed.TASK not in n["task"]["dependencies"] for n in plan.values()),
               "MIXED_RETIRED_TASK_HAS_DOWNSTREAM_DEPENDENCIES")
    return root, plan


def slot(db, node, reason):
    row = db.execute("SELECT * FROM tasks WHERE id=?", (mixed.TASK,)).fetchone()
    mixed.need(row is not None and row["identity"] == node["identity"]
               and row["family"] == node["task"]["family"]
               and json.loads(row["outputs"]) == node["task"]["outputs"], "MIXED_SLOT_IDENTITY_DRIFT")
    row = dict(row)
    pristine = (
        row["phase"] == "compute"
        and all(row[k] == 0 for k in ("compute_attempts", "check_attempts", "compute_failures",
                                     "check_failures", "calculated"))
        and all(row[k] is None for k in ("pid", "pgid", "start_identity", "claim_token",
                                         "claim_argv_sha256", "receipt", "result_identity", "mode",
                                         "held_state"))
    )
    prior_reason = ("CANONICAL_PATH_REVALIDATED_AFTER_MIXED_RECOVERY; ORIGINAL_REASON="
                    f"NONCANONICAL_PATH {node['task']['outputs'][0]}")
    allowed = row["state"] == "pending" and row["reason"] in (None, prior_reason)
    held = reason is not None and row["state"] == "blocked" and row["reason"] == reason
    mixed.need(pristine and (allowed or held), "MIXED_SLOT_ALREADY_CLAIMED_OR_HAS_OTHER_HISTORY")
    mixed.need(all(not Path(p).exists() for p in node["task"]["outputs"]),
               "MIXED_ORIGINAL_OUTPUT_EXISTS")
    return row


def hold_slot(db, node, record):
    mixed.need(state.is_paused(db), "MIXED_NATIVE_QUEUE_MUST_BE_PAUSED")
    mixed.need(record is not None and record["task_id"] == mixed.TASK
               and record["identity"] == node["identity"], "MIXED_FORMAL_ACCEPTANCE_REQUIRED")
    reason = mixed.exclusion_reason(record)
    before = slot(db, node, reason)
    if before["state"] == "pending":
        state.update(db, mixed.TASK, "blocked", reason, previous="pending")
    after = slot(db, node, reason)
    mixed.need(after == before | {"state": "blocked", "reason": reason},
               "MIXED_UNEXPECTED_SLOT_TRANSITION")
    return before, after


def readonly_database(root):
    db = sqlite3.connect((root / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def current(target):
    context, _ = target.lc.load()
    base = context["base"]
    root, plan = load_queue(base["core"])
    mixed.need(root == base["root"], "MIXED_WRONG_STATE_DIRECTORY")
    ctl = target.v1.evidence.CTL
    official = mixed.read_ledger(target, ctl, base)
    record = mixed.accepted_record(target, base, official)
    return root, plan, record


def inspect(target, require_held):
    root, plan, record = current(target)
    reason = mixed.exclusion_reason(record) if record is not None else None
    with closing(readonly_database(root)) as db:
        row = slot(db, plan[mixed.TASK], reason)
        paused = state.is_paused(db)
    if require_held:
        mixed.need(record is not None and row["state"] == "blocked", "MIXED_EXCLUSION_NOT_INSTALLED")
    return dict(task_id=mixed.TASK, state_directory=str(root), official=record is not None,
                sqlite_state=row["state"], refusal_reason=row["reason"], pause_flag=paused,
                result_identity=row["result_identity"], compute_attempts=row["compute_attempts"],
                check_attempts=row["check_attempts"], no_downstream_dependencies=True,
                official_write=False, state_write=False)


def hold(target, candidate_sha):
    mixed.need(candidate_sha == mixed.CANDIDATE_SHA, "MIXED_CONTROLLER_RECORD_SHA_REQUIRED")
    root, _, record = current(target)
    mixed.need(record is not None, "MIXED_FORMAL_ACCEPTANCE_REQUIRED")
    work = target.v1.previous.WORK
    with target.L.writer(work), state.conductor(root), state.owner(root):
        mixed.need(not (work / "active.json").exists(), "MIXED_FINISH_FORMAL_JOURNAL_FIRST")
        checked_root, plan, record = current(target)
        mixed.need(checked_root == root and record is not None, "MIXED_FORMAL_STATE_CHANGED")
        stats = {}
        target.closure(record, stats)
        target.recheck(stats)
        with closing(state.connect(root)) as db:
            before, after = hold_slot(db, plan[mixed.TASK], record)
    return dict(task_id=mixed.TASK, receipt_sha256=candidate_sha, before=before, after=after,
                official_write=False, state_write=before != after)


def main():
    mixed.need(__debug__, "MIXED_REQUIRES_NONOPTIMIZED_PYTHON")
    target = load_target()
    match sys.argv[1:]:
        case ["plan"]:
            result = inspect(target, require_held=False)
        case ["check-resume"]:
            result = inspect(target, require_held=True)
        case ["hold", candidate_sha]:
            result = hold(target, candidate_sha)
        case _:
            raise ValueError("usage: queue_hold.py plan | check-resume | hold CANDIDATE_SHA")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
