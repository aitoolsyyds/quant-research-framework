"""Check only D111 task 51 and the exact Wave29 receipt using original read-only services."""
from collections import Counter
from datetime import datetime, time, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
W29 = HERE.with_name("wave29_next_frozen_candidate")
REPAIR = W29 / "controller_handoff_repair"
HOME = W29 / "managed_candidate/attempt-001"
BOARD = HOME / "controller_launch"
FINAL = W29 / "adoption_candidate/FINAL_READBACK.json"
PAIR = LANES / "monthly/after_day906_month664_original_queue_candidate/managed_wiring"
CROSS = LANES / "cross26/wave20_2017_00_048_056_readonly_candidate"
CROSS_NEXT = CROSS.with_name("wave21_2017_00_064_072_readonly_candidate")
SCOPE, PRIOR, NEXT = "fiscal162.202103.202104", "fiscal162.202101.202102", "fiscal162.202105.202106"
PERIODS = ["202103", "202104"]
BEFORE, UPSTREAM, PROJECTED = (132, 50_920_974), (134, 51_782_490), (136, 52_692_606)
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
OWNER = "ffe830ccf06ba8931c4bf67e9e5fa43d64b8f7bc936fc4d9ca5638cf1dc5f9ae"
ORIGINAL_NEXT_SHA = "d704a4b2bcfa6949b03c6c82240c6db9fdad0d3b32f5684a8a26dc295d9337e0"
CHECKER_SHA = "5751a980bb6be5231463382e619de1606fec7e511b6ec54f6d681b5416f1c1a3"
W29_METADATA_SHA = "b100d8a930b92f706b16b0c82a4a384f74586d99f34680691b113a0ba2dd26b5"
PAIR_RELEASE_SHA = "6ac62fe023617ef7c03c9186f93da631cd30e1389214fe1671ef563d524880be"
CROSS_RELEASE_SHA = "a54a52a5e05316f734e90f09392fdf202bafcd3bb448aa2e1ba50cf462e8d29c"
CROSS_NEXT_RELEASE_SHA = "49042efc71db6437853c3541a2897c4edfeb3fc7b4965be2b4f66d2c902fae3c"


def need(ok, message):
    if not ok:
        raise ValueError(message)


def pin(path, digest=None):
    raw = path.read_bytes()
    now = sha256(raw).hexdigest()
    need(path.resolve() == path and (digest is None or now == digest), "WAVE30_EXACT_SOURCE_DRIFT:" + path.name)
    return {"path": str(path), "bytes": len(raw), "sha256": now}


def exact(ref):
    path = Path(ref["path"])
    raw = path.read_bytes()
    need(path.resolve() == path and ref["bytes"] == len(raw) and ref["sha256"] == sha256(raw).hexdigest(),
         "WAVE30_EXACT_READBACK_DRIFT:" + path.name)
    return json.loads(raw)


def load(path, digest, name):
    ref = pin(path, digest)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module, ref


def bookmark(progress):
    axis = progress["FISCAL162_formal_axis_current"]
    accepted = set(axis["accepted_periods"])
    current = (len(accepted), axis["accepted_keys"])
    prior_periods = set(PRIOR.split(".")[1:])
    need(len(accepted) == len(axis["accepted_periods"])
         and (axis["planned_periods"], axis["planned_keys"]) == (192, 79_327_674)
         and current in {BEFORE, UPSTREAM}
         and set(PERIODS + NEXT.split(".")[1:]).isdisjoint(accepted)
         and ((current == UPSTREAM and prior_periods <= accepted) or
              (current == BEFORE and prior_periods.isdisjoint(accepted))), "WAVE30_PREDECESSOR_AXIS_CHANGED")
    return accepted, current


def metadata_guard(prepared):
    def fence(event, args):
        if event.startswith(("socket.", "os.exec", "subprocess.")) or event in {
            "fcntl.flock", "fcntl.lockf", "os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"
        }:
            raise PermissionError("WAVE30_NO_PROCESS_OR_MUTATION:" + event)
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        mode = args[2] or 0
        need(not mode & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_WRONLY | os.O_RDWR)
             and path.suffix not in {".lock", ".gz", ".npy", ".zip", ".zst", ".feather", ".csv"}
             and path not in prepared, "WAVE30_BODY_OR_LOCK_OR_WRITE_FORBIDDEN:" + path.name)
        need(path.suffix != ".parquet" or path.name == "qualification_axis.parquet"
             or "public_metadata_checkpoint" in path.parts, "WAVE30_NO_NUMERIC_BODY:" + path.name)
    sys.addaudithook(fence)


def frozen_queue(draft, accepted):
    queue = draft["queue"]
    revision = exact(queue["queue_revision"])
    old, revised = (exact(revision[name]) for name in ("original_config", "config"))
    changed = revision["changed79"]
    order = [row["id"] for row in revised["tasks"] if row["id"] in changed]
    baseline = [row["id"] for row in old["tasks"] if row["id"] in changed]
    need(order == baseline and len(set(order)) == len(order) == 79 and order[49:52] == [PRIOR, SCOPE, NEXT]
         and all(set(row.split(".")[1:]) <= accepted for row in order[:49]) and changed[SCOPE]["new"] == OWNER,
         "WAVE30_ORIGINAL_D111_SEQUENCE_OR_PRIOR_PERIOD_CHANGED")
    task, = [row for row in revised["tasks"] if row["id"] == SCOPE]
    need(task["dependencies"] == [] and (task["resume_policy"], task["max_attempts"], task["timeout_seconds"]) ==
         ("fresh_only", 1, 7200), "WAVE30_ORIGINAL_D111_OWNER_POLICY_CHANGED")
    return task, {"ordinal": 51, "scope": SCOPE, "prior": PRIOR, "next": NEXT, "revision": queue["queue_revision"],
                  "original_config": revision["original_config"], "applicable_config": revision["config"],
                  "task_identity": changed[SCOPE], "declared_scheduler_dependencies": task["dependencies"],
                  "original_prior_queue_items_present_in_formal_axis": 49}


def native_months(checker, draft, new, task):
    P = checker.P
    oracle_ref = next(iter(new["native"]["ready"].values()))
    oracle = exact(oracle_ref)
    prior_oracle = exact(oracle["original_ready"])
    license_refs = draft["license_receipts"]
    allowed_2021 = exact(license_refs["approved_c119_2021"])
    released_2021 = exact(license_refs["original_C119_2021_release"])
    for name in ("local_vendor_purchase_handoff", "D91_prepared_shape_receipt"):
        ref = license_refs[name]
        need(pin(Path(ref["path"])) == ref, "WAVE30_LOCAL_LICENSE_ANCHOR_CHANGED:" + name)
    need(oracle_ref["sha256"] == checker.previous.ANNUAL_SHA and
         oracle["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and oracle["effects"] is False
         and allowed_2021["status"] == "ACCEPTED_YEAR_PRESPECIFIED_REAL_INDEPENDENT_EXPECTATIONS_ONLY"
         and released_2021["status"] == "ROOT_RELEASED_C118_EXPLICIT_YEAR_SLICE" and
         set(PERIODS) <= set(released_2021["periods"]), "WAVE30_NOT_EXACT_ORIGINAL_2021_C119")
    earlier = exact(pin(checker.previous.PRIOR_PIN, checker.previous.PRIOR_SHA))
    anchor = exact(exact(earlier["approved_source_anchor"])["frozen_anchor"])
    audit, opens = P.input_guard(anchor, Path(anchor["prior_same_readset_trace"]["path"]))
    active = True

    def only_metadata(event, args):
        if active:
            audit(event, args)

    sys.addaudithook(only_metadata)
    try:
        import versioned

        # The original CLI replay just installed the author-rule expectation mapping.
        context = versioned.original.fiscal_context
        policy_ref, policy = versioned.original.config(P.POLICY, anchor["policy"]["sha256"], execution=True)
        shim, _, runtime, plans, _, handle = context(policy, PERIODS, execution=True)
        calculation = handle["calculation_plan"]
        cards = checker.previous.bound(runtime.provider.pins["D89_sources"])["all_162_individual_rows"]
        ids = {card["source_id"] for card in cards}
        grid = checker.previous.bound(runtime.plan["qualification_grid"])
        need(len(ids) == 162 and all(runtime.stack.d51.base.UNITS[key]["components"] == ["raw_exact"] for key in ids)
             and grid["strict_PIT"] is False and grid["actual_source_publication"] is None
             and calculation["prepared"] == draft["A_metadata"]["frozen_members"] and
             (len(calculation["prepared"]), calculation["read_once_prepared_bytes"], calculation["month_keys"]) ==
             (709, 350760923, 910116) and calculation["inputs"] == anchor["metadata_inputs"]
             and calculation["independent_answer_body_reads"] == 0 and handle["effects"] is False
             and new["native"]["ready"] == handle["independent_ready"] == dict.fromkeys(PERIODS, oracle_ref),
             "WAVE30_NATIVE_A_B_INPUT_CONTRACT_DRIFT")
        for item in calculation["prepared"]:
            path = Path(item["path"])
            need(path.resolve() == path and path.is_relative_to(P.ROOT) and path.stat().st_size == item["bytes"],
                 "WAVE30_PREPARED_MEMBER_METADATA_DRIFT:" + path.name)

        months = {}
        for period in PERIODS:
            member = calculation["months"][period]
            sample = oracle["months"][period]
            earlier = prior_oracle["months"][period]
            clock = datetime.fromisoformat(member["decision_at"]).astimezone(ZoneInfo("America/New_York"))
            roster = member["targets"]
            buckets = Counter(int(security.split(":")[1]) % 64 for security in roster)
            ready = sample["expected_rows"]
            body = Path(ready["path"])
            need(len(buckets) == 64 and len(set(roster)) == len(roster) == member["eligible_natives"]
                 and len(roster) * 162 == member["total_keys"] and set(plans[period]["sources"]) == ids
                 and len(set(member["sample_natives"])) == 18 and
                 (sample["keys"], sample["source_count"], sample["native_count"]) == (2916, 162, 18)
                 and sum(sample["states"].values()) == allowed_2021["months"][period]["keys"] == 2916
                 and clock.time() == time(16, 0, 1) and member["next_session_date"] == clock.date().isoformat()
                 and member["decision_at"] == sample["decision_at"] == earlier["decision_at"]
                 and sample["expected_key_sha256"] == earlier["expected_key_sha256"] == member["sample_key_sha256"]
                 == shim.sample_digest(runtime, plans[period]) and body.name == period + ".ndjson.gz"
                 and body.resolve() == body and body.is_relative_to(P.ROOT) and body.stat().st_size == ready["bytes"],
                 "WAVE30_FROZEN_MONTH_KEYS_OR_CLOCK_DRIFT:" + period)
            months[period] = {"keys": member["total_keys"], "securities": len(roster), "keys_by_bucket": {
                f"{bucket:02}": count * 162 for bucket, count in sorted(buckets.items())},
                "source_observation_day": member["source_observation_day"], "modeled_decision_at": member["decision_at"],
                "full_key_sha256": member["key_sha256"], "sample_key_sha256": sample["expected_key_sha256"],
                "samples": sample["keys"], "states": sample["states"], "expected_rows_ref_metadata_only": ready}
        prefix = [sys.executable, "-B", "-u", str(P.WRAPPER)]
        args = [SCOPE, str(P.POLICY), policy_ref["sha256"]]
        need(task["command"] == prefix + ["compute", *args, new["original_output_absent"]]
             and task["check_command"] == prefix + ["check", *args]
             and sum(row["keys"] for row in months.values()) == 910116, "WAVE30_EXACT_ORIGINAL_COMMAND_OR_KEY_TOTAL_CHANGED")
    finally:
        active = False
    return {"A_scope": handle["factory_d111_code"], "A_frozen_entry": handle["frozen_d111_entry"],
            "prepared_manifest_source": draft["A_metadata"]["original_manifest"], "same_prepared_members_as_Wave29": 709,
            "prepared_bytes": 350760923, "B_annual_2021": oracle_ref, "B_original_expected_2021": oracle["original_ready"],
            "B_C119_2021": license_refs["approved_c119_2021"], "per_month": months, "strict_publication_PIT": False,
            "A_command_reference_only": task["command"], "B_command_reference_only": task["check_command"],
            "prepared_or_answer_body_opens": 0, "audited_metadata_opens": dict(opens)}


def possible(path):
    return pin(path) if path.is_file() else {"path": str(path), "present": False}


def fences(gate, refs, progress, event_bytes, events):
    stage = exact(pin(HOME / "STAGING.json"))
    need(stage["scope"] == PRIOR and stage["periods"] == PRIOR.split(".")[1:]
         and stage["expected_keys"] == 861516 and stage["expected_samples"] == 5832,
         "WAVE30_WAVE29_STAGED_OWNER_OR_COUNTS_DRIFT")
    stage_lock = stage["shared_lock"]
    prior = {"native_parent_launch": possible(BOARD / "LAUNCH.json"), "A_launch": possible(HOME / "run-001/compute.launch.json"),
             "A_exit": possible(HOME / "run-001/compute.exit.json"), "B_launch": possible(HOME / "run-001/check.launch.json"),
             "B_exit": possible(HOME / "run-001/check.exit.json"), "original_parent_wait": possible(BOARD / "WAIT.json"),
             "native_terminal": possible(BOARD / "NATIVE_TERMINAL_READBACK.json"), "release": possible(BOARD / "SAME_INODE_RELEASE.json"),
             "final_formal": possible(FINAL), "one_month_January_independent": possible(REPAIR / "JANUARY_INDEPENDENT_142739_105073.json")}
    if "sha256" in prior["one_month_January_independent"]:
        january = exact(prior["one_month_January_independent"])
        measured = january["result"]
        need(january["scope"] == PRIOR and january["formal_pair_B_or_post"] is False
             and (measured["period"], measured["keys"], measured["independent_cases"], measured["difference_count"]) ==
             ("202101", 426060, 2916, 0), "WAVE30_ONE_MONTH_ONLY_WAVE29_READBACK_DRIFT")
        prior["one_month_January_independent"] |= {"keys": 426060, "fixed_samples": 2916, "differences": 0,
                                                  "pair_formal_proof": False}
    historical = False
    if prior["final_formal"].get("sha256"):
        f29 = exact(prior["final_formal"])
        if f29["formal_books"] != refs:
            day_path = PAIR / "adoption_candidate/FINAL_READBACK.json"
            need(day_path.is_file(), "WAVE30_THREE_BOOKS_CHANGED_REQUIRE_EXACT_CURRENT_CHAIN_REBIND")
            day = exact(pin(day_path))
            day_counts = {name: [progress[name]["accepted_bucket_years"], progress[name]["accepted_keys"]]
                          for name in gate.PROJECTION}
            cross_terminal = day["cross_predecessor"]["terminal"]
            expected_cross = CROSS / "attempt-001/NATIVE_TERMINAL_READBACK.json"
            day_job = PAIR / "controller_runs/day04-month43-after-cross048-056"
            need(day["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
                 and day["scope"] == gate.PAIR and day["counts"] == day_counts == gate.PROJECTION
                 and day["fiscal_final"] == prior["final_formal"]
                 and all(events.count(event) == 1 for event in day["formal_events"])
                 and cross_terminal == pin(expected_cross)
                 and day["same_inode_release"] == pin(day_job / "SAME_INODE_RELEASE.json")
                 and gate.same_released_inode(exact(day["same_inode_release"]), stage_lock),
                 "WAVE30_LATER_DAILY_MONTHLY_FORMAL_CHAIN_WRONG_SCOPE")
            historical = True
    try:
        upstream = gate.fiscal(refs, progress, event_bytes, events, stage_lock, historical)
    except gate.Pending as waiting:
        return {"status": str(waiting), "observed": prior, "recorded_predecessor_inode": stage_lock,
                "historical_pair_append_checked": historical}, 75
    return {"status": "EXACT_WAVE29_NATIVE_AND_FORMAL134_READBACK", "actual": upstream, "observed": prior,
            "recorded_predecessor_inode": stage_lock, "historical_pair_append_checked": historical}, 0


def cross_axis():
    cross = pin(CROSS / "MANAGED_RELEASE.json", CROSS_RELEASE_SHA)
    later = pin(CROSS_NEXT / "RELEASE.json", CROSS_NEXT_RELEASE_SHA)
    pair = pin(PAIR / "NATIVE_WIRING_RELEASE.json", PAIR_RELEASE_SHA)
    need(exact(cross)["segment"] == "048_056" and exact(later)["segment"] == "064_072"
         and exact(pair)["job"] == "day04-month43-after-cross048-056", "WAVE30_ADJACENT_CANDIDATE_SCOPE_DRIFT")
    return {"proved_candidate_edges": [[PRIOR, "cross26.00.2017.segment.048_056"],
                ["cross26.00.2017.segment.048_056", "day04-month43-after-cross048-056"],
                ["cross26.00.2017.segment.048_056", "cross26.00.2017.segment.064_072"]],
            "sealed_candidate_sources": {"cross048": cross, "cross064_static_only": later, "day04_month43_native": pair,
                                         "day04_month43_formal": possible(PAIR / "adoption_candidate/RELEASE.json")},
            "exact_control_evidence_at_observation": {
                "cross048_slot": possible(CROSS / "SLOT-attempt-001.json"),
                "cross048_launch": possible(CROSS / "attempt-001/LAUNCH.json"),
                "cross048_release": possible(CROSS / "attempt-001/SAME_INODE_RELEASE.json"),
                "day04_month43_start": possible(PAIR / "controller_after_cross_run_001/START.json"),
                "day04_month43_native": possible(PAIR / "controller_after_cross_run_001/RESULT.json"),
                "day04_month43_formal": possible(PAIR / "adoption_candidate/FINAL_READBACK.json")},
            "original_D111_edge_to_cross_or_daily_monthly_found": False,
            "ready_only_means_fiscal_predecessor_verified_without_live_reservation_check": True}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "WAVE30_ISOLATED_READ_ONLY_REQUIRED")
    draft_ref = pin(W29 / "ACTUAL_PREFLIGHT.json", W29_METADATA_SHA)
    draft = exact(draft_ref)
    frozen = set(Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"])
    metadata_guard(frozen)
    original_next = pin(REPAIR / "NEXT_202103.202104.json", ORIGINAL_NEXT_SHA)
    original = exact(original_next)
    checker, checker_ref = load(REPAIR / "check_next_fiscal_metadata.py", CHECKER_SHA, "_wave30_original_D111_successor")
    checker.check_bookmarks = bookmark
    W = checker.W
    if (W.JOURNAL / "active.json").exists():
        return {"status": "WAIT_SHARED_FORMAL_JOURNAL_TO_CLOSE", "scope": SCOPE}, 75
    checked = checker.record(SCOPE)
    for field in ("queue_ordinal", "native", "scheduler", "same_prepared_members", "fixed_samples"):
        need(checked[field] == original[field], "WAVE30_ORIGINAL_SUCCESSOR_RECEIPT_DRIFT:" + field)
    refs = checked["formal_books_unchanged"]
    progress = exact(refs[W.BOOKS[0]])
    index = exact(refs[W.BOOKS[2]])
    event_bytes = Path(refs[W.BOOKS[1]]["path"]).read_bytes()
    need(sha256(event_bytes).hexdigest() == refs[W.BOOKS[1]]["sha256"], "WAVE30_LIVE_EVENT_LOG_MOVED")
    events = [json.loads(line) for line in event_bytes.splitlines()]
    accepted, counts = bookmark(progress)
    relevant = [row for row in events if row.get("task_id") in {PRIOR, SCOPE} and row.get("event") == FISCAL_EVENT]
    need(SCOPE not in index["pairs"] and (PRIOR in index["pairs"]) == (counts == UPSTREAM)
         and [row["task_id"] for row in relevant] == ([PRIOR] if counts == UPSTREAM else []),
         "WAVE30_OFFICIAL_EVENT_OR_INDEX_PRESENCE_DIFFERS")
    task, queue = frozen_queue(draft, accepted)
    native = native_months(checker, draft, checked, task)
    adjacent = cross_axis()
    wiring = exact(adjacent["sealed_candidate_sources"]["day04_month43_native"])
    gate_ref = wiring["members"]["fiscal_gate.py"]
    need(gate_ref["path"] == str(PAIR / "fiscal_gate.py"), "WAVE30_DONOR_GATE_WRONG_LOCATION")
    sys.path.insert(0, str(PAIR))
    gate, used_gate = load(PAIR / "fiscal_gate.py", gate_ref["sha256"], "_wave30_exact_Wave29_receipt_verifier")
    predecessor, rc = fences(gate, refs, progress, event_bytes, events)
    need(not (W.JOURNAL / "active.json").exists() and
         all(pin(Path(ref["path"])) == ref for ref in refs.values()), "WAVE30_FORMAL_BOOK_SNAPSHOT_MOVED")
    return {"status": ("FISCAL_PREDECESSOR_VERIFIED_READ_ONLY" if rc == 0 else predecessor["status"]),
            "observed_at": datetime.now(timezone.utc).isoformat(), "scope": SCOPE, "current_formal": list(counts),
            "required_prior_formal": list(UPSTREAM), "if_this_pair_later_formal": list(PROJECTED),
            "original_frozen_successor": original_next, "original_Wave29_metadata": draft_ref,
            "original_checker": checker_ref, "native_metadata": native | {"original_preflight_exit": 0,
             "scheduler_row": checked["scheduler"], "original_output_absent": checked["original_output_absent"],
             "original_attempt_absent": checked["original_attempt_absent"]},
            "D111_queue": queue, "fiscal_predecessor": predecessor, "reused_fiscal_receipt_code": used_gate,
            "cross_axis_observation": adjacent, "formal_books_read_only": refs, "formal_written": False,
            "production_started": False, "production_lock_opened": False, "issued": False}, rc


if __name__ == "__main__":
    try:
        result, code = main()
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        result, code = {"status": "READ_ONLY_REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
