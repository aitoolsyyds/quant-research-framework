"""Read the original day/month queue and plan-only entries after the actual retry002 post."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PRIOR = MONTHLY / "next_after_day907_month665_candidate"
CROSS = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate"
FORMAL = PRIOR / "managed_candidate/controller_wiring_recovery_candidate/adoption_candidate/FINAL_READBACK.json"
FORMAL_SHA = "6c751ef9e7ba6ede31b5e84c29e292cdbc2ab59b6e70fd1e8e0dad1c33cec561"
DAILY_SCOPE = "other39-daily6.06.2024"
MONTH_SCOPE = "month61.31.2019"
CROSS_ATTEMPT = CROSS / "attempt-001"
CROSS_READER_SHA = "f85d20276dc15418098f9e96833b434809deb8d30a9f74576bd8cb9b06f38145"


def load(path, name, digest):
    from importlib.util import module_from_spec, spec_from_file_location
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("ORIGINAL_SOURCE_CHANGED:" + str(path))
    module = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


R = load(PRIOR / "preflight.py", "_previous_exact_day_month_scan",
         "25b38f854adea808a7d31b466668d17b8454f77095c8f5fe197242247475e497")
V = load(CROSS / "gate.py", "_selected_wave31_then_cross080",
         "7b168b08b522a09d971ebebc5f3407bf7205a65e46569cd6f1abf75ea379cf7f")
C = V.C


def original_actual_pair():
    wave30_ref, wave30, cross_ref, cross, release, inode = C.upstream()
    prior = V.Q.actual_cross(wave30_ref, wave30, cross_ref, cross, release, inode)
    fiscal_terminal = V.Q.fiscal31_pending()
    pair = V.Q.current_pair_and_books(wave30_ref, wave30, cross, release, inode,
                                     after_fiscal=fiscal_terminal is None)
    C.need(pair["formal"] == C.pin(FORMAL, FORMAL_SHA), "ORIGINAL_908_666_FINAL_CHANGED")
    if fiscal_terminal is None:
        running = V.retry003(pair["formal_books"], inode, pair, prior)
        approved, _ = V.final_custody(inode, pair, prior, running)
        return pair, approved["books"]
    return pair, pair["formal_books"]


def original_entries(output):
    original, guard = R.original_entries(output)
    original.PAIR_POST = FORMAL
    remembered = None
    baseline = None

    def validate(snapshot):
        nonlocal remembered, baseline
        current = original.formal_pins(snapshot)
        if remembered != current:
            pair, books = original_actual_pair()
            original.need(books == current, "LIVE_THREE_BOOKS_DO_NOT_MATCH_EXACT_908_666_OR_WAVE31")
            final = original.W.checked(pair["formal"])
            formal = original.W.checked(final["formal_post"])
            day, month = [original.W.checked(formal[role + "_candidate"]) for role in ("daily", "month")]
            original.need(tuple(final["scope"]) == (day["task_id"], month["scope"]) ==
                          ("other39-daily6.05.2024", "month61.29.2019")
                          and (day["keys"], day["samples"], month["formal_keys"], month["independent_samples"]) ==
                          (59868, 72, 26169, 1464), "ACTUAL_PRIOR_CANDIDATE_BOUNDS_CHANGED")
            remembered, baseline = current, ({"events": final["formal_events"]}, day, month)
        return baseline

    original.verify_pair = validate
    return original, guard


def exact_head(queue):
    C.need((queue["daily"]["first_unposted"], queue["daily"]["original_first_ordinal"],
            queue["daily"]["pending"][0]["state"]) ==
           (DAILY_SCOPE, 203, "NO_FOUND_OWNER_CONTROL_OR_WORKER")
           and queue["monthly"]["unowned_in_frozen_order"][0] == MONTH_SCOPE
           and queue["monthly"]["retained"]["read_only_adoption_candidates"] == [],
           "FROZEN_HEAD_OR_OWNER_CHANGED_HOLD")


def cross_receipts(fiscal, paths, independent, digest):
    refs = {role: V.pin(path) for role, path in paths.items()}
    terminal = V.at_path(refs["terminal"], paths["terminal"])
    receipt = V.at_path(refs["release"], paths["release"])
    parent = V.at_path(refs["parent_wait"], paths["parent_wait"])
    launch = V.at_path(parent["launch"], CROSS_ATTEMPT / "LAUNCH.json")
    inode = V.O.same_inode()
    phases = terminal["native_phases"]
    C.need(terminal["native_wait"] == receipt["parent_wait"] == refs["parent_wait"]
           and terminal["same_inode_release"] == refs["release"]
           and V.O.closure(receipt, inode) and V.zero(parent["native_exit"])
           and parent["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
           and parent["pid"] == launch["pid"]
           and all((row["scope"], row["segment"]) == (V.SCOPE, V.SEGMENT)
                   for row in (terminal, receipt, parent, launch))
           and (terminal["keys"], terminal["fixed_HELD_samples"], terminal["full_bucket_year"], terminal["formal_credit"])
           == (15652, 21, False, 0), "ORIGINAL_CROSS080_TERMINAL_OR_RELEASE_CHANGED")
    V.O.timestamps(fiscal["formal_at"], launch["at"], parent["at"], receipt["acquired_at"], receipt["closed_at"])
    evidence = refs | {"native_phases": phases}
    if independent is None:
        return evidence, 75
    bound_path = independent.absolute()
    C.need(bound_path.resolve() == bound_path and bound_path.is_relative_to(CROSS)
           and not bound_path.is_relative_to(CROSS_ATTEMPT) and bound_path.suffix == ".json",
           "ROOT_INDEPENDENT_CROSS_REVIEW_REQUIRED_IN_EXACT_WAVE22")
    independent_ref = V.Q.sealed(bound_path, digest)
    review = V.at_path(independent_ref, bound_path)
    C.need(review["status"] == "CROSS080_088_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
           and review["terminal"] == refs["terminal"] and review["same_inode_release"] == refs["release"]
           and review["actual_original_AB"] == phases and review["wave31_fiscal_release"] == fiscal["same_inode_release"]
           and review["wave31_fiscal_formal"] == fiscal["formal"]
           and (review["structure_keys"], review["fixed_HELD_samples"], review["formal_bucket_credit"],
                review["production_lock_opened"]) == (15652, 21, 0, False),
           "INDEPENDENT_CROSS_READBACK_DOES_NOT_BIND_WAVE31_AND_ORIGINAL_TERMINALS")
    for ref in phases.values():
        V.exact(ref)
    return evidence | {"independent_readback": independent_ref}, 0


def status(output, independent, digest):
    sys.addaudithook(V.Q.fence)
    controls = {name: V.pin(output / name) for name in ("QUEUE_SCAN.json", "DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json")}
    queue, daily, month = [V.exact(item) for item in controls.values()]
    exact_head(queue)
    C.need(daily["queue"] == month["queue"] == controls["QUEUE_SCAN.json"]
           and (daily["scope"], daily["frozen"]["keys"], daily["frozen"]["samples"]) == (DAILY_SCOPE, 57936, 72)
           and (month["scope"], month["frozen_B"]["full_keys"], month["frozen_B"]["sample_keys"]) ==
           (MONTH_SCOPE, 27206, 1464)
           and daily["three_books_unchanged"] is month["three_books_unchanged"] is True,
           "EXACT_ORIGINAL_PREFLIGHT_RECEIPTS_REQUIRED")
    result, code = V.assessment(live=False)
    pair = result["day_month_formal"]
    C.need(pair["formal"] == C.pin(FORMAL, FORMAL_SHA), "ORIGINAL_908_666_FINAL_CHANGED")
    reader = V.Q.sealed(CROSS / "terminal_readback.py", CROSS_READER_SHA)
    paths = {role: CROSS_ATTEMPT / name for role, name in
             (("parent_wait", "WAIT.json"), ("terminal", "NATIVE_TERMINAL_READBACK.json"),
              ("release", "SAME_INODE_RELEASE.json"))}
    missing = {role: str(path) for role, path in paths.items() if not path.is_file()}
    report = {"selected_pair": [DAILY_SCOPE, MONTH_SCOPE], "private_preflights": controls,
              "prior_formal_908_666": pair["formal"], "prior_three_books": pair["formal_books"],
              "wave31": result["wave31_priority_predecessors"],
              "wave31_retry003": {key: result["retry003"][key] for key in ("parent_pid", "children", "bucket_metadata")},
              "cross080": {"reader": reader, "missing": missing},
              "production_lock_opened": False, "production_started": False, "issued": False, "formal_write": False}
    if result["status"] != "ACTUAL_FISCAL138_CONTROL_CUSTODY_VERIFIED_AWAIT_CONTROLLER_LIVE_PREVIEW":
        return report | {"status": result["status"]}, code
    if paths["parent_wait"].is_file():
        wait = V.at_path(V.pin(paths["parent_wait"]), paths["parent_wait"])
        C.need(wait["source"] == "ACTUAL_PARENT_WAIT" and (wait["scope"], wait["segment"]) == (V.SCOPE, V.SEGMENT)
               and V.zero(wait["native_exit"]), "ORIGINAL_CROSS080_PARENT_NONZERO_OR_WRONG_PRESERVE")
    if missing:
        return report | {"status": "WAIT_ACTUAL_CROSS080_PARENT_A_B_AND_SAME_INODE_RELEASE"}, 75
    evidence, rc = cross_receipts(report["wave31"], paths, independent, digest)
    report["cross080"].update(evidence)
    return report | {"status": "ALL_PREDECESSORS_READ_BACK_CONTROLLERS_NEXT_PREFLIGHT_ONLY" if rc == 0
                     else "WAIT_INDEPENDENT_ORIGINAL_CROSS080_TERMINAL_READBACK"}, rc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly", "status"))
    parser.add_argument("label")
    parser.add_argument("--cross-readback", type=Path)
    parser.add_argument("--cross-readback-sha")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("REQUIRE_ISOLATED_METADATA_ONLY")
    output = HERE / args.label
    if output.parent != HERE or not output.name.startswith("readback-") or output.resolve() != output:
        raise ValueError("NEW_LOCAL_READBACK_NAME_REQUIRED")
    if (args.cross_readback is None) != (args.cross_readback_sha is None) or (args.cross_readback and args.action != "status"):
        parser.error("give both Cross readback path and SHA only to status")
    if args.action == "status":
        try:
            report, code = status(output, args.cross_readback, args.cross_readback_sha)
        except (ValueError, OSError, KeyError, TypeError, AssertionError, IndexError) as issue:
            report, code = {"status": "REFUSED_READ_ONLY", "reason": str(issue)}, 2
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return code
    if args.action == "scan":
        output.mkdir()
    original, guard = original_entries(output)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    queue = original.baseline()
    exact_head(queue)
    if args.action == "daily":
        task = queue["daily"]["first_unposted"]
        ready = original.read(original.S.FROZEN / task / "execution_v1/READY.json")
        plan = original.read(original.checked(ready["first_bucket_plan"]))
        controls = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        original.need({path.name for path in controls} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"},
                      "ONLY_ORIGINAL_CALENDAR_AND_QUALIFICATION_AXIS_ALLOWED")
        guard.read_guard(controls)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    raise SystemExit(main())
