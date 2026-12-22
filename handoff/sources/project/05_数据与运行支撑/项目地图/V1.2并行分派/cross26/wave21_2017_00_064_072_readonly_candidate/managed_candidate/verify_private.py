"""Recheck the original frozen route and confirm refusal paths without any production call."""
import ast
import json
from pathlib import Path
import sys
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed

P = managed.P
sys.addaudithook(P.R.fence)


def refuse(label, function, expected, report):
    try:
        function()
    except (ValueError, OSError) as error:
        P.need(expected in str(error), f"{label}: unexpected refusal: {error}")
        report[label] = {"status": "REJECTED", "reason": str(error)}
    else:
        raise AssertionError("Unexpected acceptance: " + label)


def inspect_route():
    queue_ref, queue, job, original = managed.archived()
    manifest = P.frozen_report()
    original_children = queue["jobs"]
    P.need([member["id"] for member in original_children[:5]]
           == ["000_008", "016_024", "032_040", "048_056", "064_072"]
           and original_children[5]["id"] == "080_088"
           and queue_ref == manifest["original_queue"] and job["plan"] == manifest["original_plan"]
           and original["selected_endpoint_dates"] == manifest["selected"]["exact_dates"],
           "ORIGINAL_FIFTH_QUEUE_ENTRY_CHANGED")
    supervisor = ast.parse(managed._code)
    calls = {item.name: item for item in supervisor.body if isinstance(item, ast.FunctionDef)}
    body = ast.unparse(calls["production_steps"])
    P.need('fourth_job = M.actual_job(orig, queue, queue[\'jobs\'][3], retained_fourth, P.FOURTH_OWNER)' in body
           and "[prefix, middle, previous_job, fourth_job, job]" in body
           and "serial.completed_phases == [(TASK, 'compute'), (TASK, 'check')]" in body,
           "ORIGINAL_FOUR_RETAINED_STEPS_AND_A_THEN_B_REQUIRED")
    return {"queue": queue_ref, "plan": job["plan"], "offsets": job["offsets"],
            "expected_keys": job["expected_keys"], "fixed_HELD_samples": job["sample_count"],
            "prefix": [member["id"] for member in original_children[:4]], "native_supervisor_reused": True}


def rejections():
    report = {}
    base = P.G.frozen_report()
    inode = {key: base["lock"][key] for key in ("path", "device", "inode")}
    cross, code = P.cross048(base)
    P.need(code == 0, "ACTUAL_048_PREDECESSOR_REPLAY")
    older = P.FISCAL.with_name("wave29_next_frozen_candidate")
    old_home = older / "managed_candidate/attempt-001"
    refuse("actual_old_fiscal_parent", lambda: P.wave30_receipts(
        inode, cross, board=old_home / "controller_launch", adopt=older / "adoption_candidate", home=old_home),
        "WAVE21_FOREIGN_WAVE30_PARENT", report)

    missing = HERE / "isolated-nonexistent"
    P.need(not missing.exists(), "PRIVATE_MISSING_PATH_OCCUPIED")
    pending, rc = P.wave30_receipts(inode, cross, board=missing, adopt=missing, home=missing)
    P.need(rc == 75 and len(pending["missing_actual_control_receipts"]) == 4,
           "MISSING_ACTUAL_CUSTODY_MUST_WAIT")
    report["missing_actual_custody"] = {"exit": rc, "status": pending["status"]}

    refused_instead = lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("unexpected live guard access"))
    saved_guard = managed.M.lock_identity
    managed.M.lock_identity = refused_instead
    try:
        for name, status, pair_status, pids, held, reason in (
            ("awaiting_fiscal", P.PENDING, P.PENDING, [], False, "WAIT_FOR_REAL_WAVE30_FORMAL136_AND_RELEASE"),
            ("other_descriptor", "WAIT_OTHER_PRODUCTION_INODE_OPENERS", "WAIT_OTHER_PRODUCTION_INODE_OPENERS",
             [-1], True, "EXCLUSIVE_SELF_DESCRIPTOR_OR_ORIGINAL_READINESS_CHANGED"),
            ("predecessor_status_mismatch", managed.READY, "ORIGINAL_WAVE29_FORMAL134_AND_THREE_CROSS_RELEASES_VERIFIED",
             [], False, "WAIT_FOR_REAL_WAVE30_FORMAL136_AND_RELEASE"),
        ):
            state = {"status": status, "wave30_priority_predecessors": {
                "status": pair_status, "observed_open_pids": pids}}
            refuse(name, lambda: managed.stage_fields(state, held=held), reason, report)
    finally:
        managed.M.lock_identity = saved_guard

    prior_preflight = managed.preflight
    prior_attempt = managed.ATTEMPT
    try:
        managed.preflight = lambda: (0, {"status": managed.READY})
        managed.ATTEMPT = SimpleNamespace(exists=lambda: True)
        refuse("existing_attempt_preserved", managed.preview, "PRESERVE_EXISTING_2017_ATTEMPT", report)
    finally:
        managed.preflight = prior_preflight
        managed.ATTEMPT = prior_attempt

    refuse("raw_path_fence", lambda: P.R.fence("open", (P.R.R.OWNER_ROOT / "anything.json", "r", 0)),
           "WAVE21_NO_LIVE_BOOK_OR_PRODUCTION_OWNER_OPEN", report)
    refuse("production_lock_open_fence", lambda: P.R.fence("open", (P.LOCK, "r", 0)), "LOCK_OR_MARKET_BODY_FORBIDDEN",
           report)
    return report


if __name__ == "__main__":
    result = {"status": "CROSS064_072_STATIC_ROUTE_AND_ISOLATED_REFUSALS_PASSED",
              "route": inspect_route(), "cases": rejections(),
              "formal_receipts_created": 0, "production_started": False,
              "production_lock_opened": False, "live_books_opened": False, "formal_credit": 0}
    print(json.dumps(result, ensure_ascii=False, indent=2))
