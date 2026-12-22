"""Read only the original 080_088 queue member and its exact native predecessors."""
import argparse
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
W21 = CROSS / "wave21_2017_00_064_072_readonly_candidate"
F31 = CROSS.parent / "fiscal/wave31_next_frozen_readonly_candidate"
F31_HOME = F31 / "managed_candidate/attempt-001"
F31_BOARD = F31_HOME / "controller_launch"
F31_ADOPT = F31 / "adoption_candidate"
F31_FINAL = F31_ADOPT / "FINAL_READBACK.json"
F31_SCOPE = "fiscal162.202105.202106"
F31_PERIODS = ["202105", "202106"]
F31_COUNTS = (138, 53_643_870)
F31_KEYS, F31_SAMPLES = 951264, 5832
PREVIOUS, SEGMENT, SCOPE = "064_072", "080_088", "cross26.00.2017"
PLAN_SHA = "9533bd25db41f4871df2bd32267f56c40ab727d3c64291d7330250e9b1c5f3b5"
CROSS_V2_SHA = "cdcd6c007b7971188c1eb5efaceb51ce2409d0d56d0c1faff72f36509202f5d8"
CROSS_V2_SOURCE_SHA = "6ab309d860c440d1ffdc830f8d3cb3457227abe3d41c82b27485d1e9c55aab81"
DAY_MONTH_SHA = "6c751ef9e7ba6ede31b5e84c29e292cdbc2ab59b6e70fd1e8e0dad1c33cec561"
PENDING = "WAIT_ACTUAL_WAVE31_FISCAL138_AND_SAME_INODE_RELEASE"


def load(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_READONLY_SOURCE_CHANGED:" + str(path))
    module = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


R = load(W21 / "preflight.py", "80f0837490c4b271ca5c130a0f02888ead9a57bb232b077b19bd0d08be0c7b42",
         "_original_cross064_readonly")
C = load(F31 / "managed_candidate/chain.py", "9dc306caabd5f03b6e9ef672c5fdebb5c40689f820be981f7a9311e0764adba3",
         "_actual_fiscal31_prior_pair_chain")
O = R.O
need, pin, exact, at_path, zero = O.need, O.pin, O.exact, O.at_path, O.zero


def fence(event, args):
    need(event != "subprocess.Popen", "WAVE22_NO_PROCESS_START_IN_READONLY_PREVIEW")
    O.audit(event, args)


def sealed(path, digest):
    ref = pin(path)
    need(ref["sha256"] == digest, "EXACT_RETAINED_SOURCE_HASH_REQUIRED:" + path.name)
    return ref


def original_manifest():
    queue, queue_ref, release_ref, plans, grid, authority, receipts, caps = R.R.frozen()
    members = [row["id"] for row in grid]
    index = members.index(PREVIOUS) + 1
    prefix, row, selected, frozen = grid[:index], queue["jobs"][index], grid[index], plans[index]
    need(members[:index + 1] == ["000_008", "016_024", "032_040", "048_056", PREVIOUS, SEGMENT]
         and "072_080" not in members and queue["scope"] == SCOPE and queue["formal_credit"] == 0
         and row["plan"]["sha256"] == PLAN_SHA and row["offsets"] == selected["offsets"] == [80, 88]
         and (row["expected_keys"], row["sample_count"], selected["keys"], selected["fixed_HELD_samples"])
         == (15652, 21, 15652, 21),
         "ORIGINAL_FROZEN_NEXT_ROW_CHANGED")
    dates = frozen["selected_endpoint_dates"]
    samples = [tuple(item) for item in frozen["prespecified_sample_keys"]]
    prior_dates = {day for plan in plans[:index] for day in plan["selected_endpoint_dates"]}
    prior_samples = {tuple(item) for plan in plans[:index] for item in plan["prespecified_sample_keys"]}
    need(len(dates) == 16 and dates[0] == "2017-04-28" and dates[-1] == "2017-05-19"
         and not prior_dates.intersection(dates) and not prior_samples.intersection(samples) and len(set(samples)) == 21,
         "EXACT_080_FROZEN_SAMPLE_OR_ENDPOINT_DOMAIN_CHANGED")
    request, gold, carrier = (exact(ref) for ref in (queue["request"], queue["gold"], frozen["shared_manifest"]))
    witnesses = {tuple(entry["key"]): entry for entry in gold["values"] if tuple(entry["key"]) in samples}
    need(len(witnesses) == len(samples)
         and all(entry["state"] == "HELD" and entry["raw"] is entry["exact"] is None for entry in witnesses.values())
         and authority["raw_price_body_opens"] == authority["prepared_carrier_body_opens"] == 0,
         "ONLY_ORIGINAL_FIXED_HELD_AND_INPUT_METADATA_ALLOWED")
    plan_path = Path(row["directory"]) / "PLAN_REF.json"
    plan_ref = pin(plan_path)
    need(exact(plan_ref) == row["plan"] and frozen["execution_invocation"]["plan_ref_file"] == str(plan_path),
         "ORIGINAL_080_PLAN_REF_MISMATCH")
    future_owner = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=SEGMENT)
    rebinder = FunctionType(O.native_template.__code__, O.native_template.__globals__ | {"FUTURE_OWNER": future_owner})
    route = rebinder(receipts, queue | {"jobs": [row]}, frozen)
    return {"scope": SCOPE, "segment": SEGMENT, "original_queue": queue_ref, "original_release": release_ref,
            "ordinal_in_original_queue": index + 1, "previous": PREVIOUS, "following": members[index + 1],
            "original_plan": row["plan"], "original_plan_ref": plan_ref,
            "selected": selected | {"exact_dates": dates, "date_blocks": {"80": dates[:8], "88": dates[8:]}},
            "window": R.capsule_window(request, carrier, dates), "original_caps": caps,
            "fixed_original_samples": [witnesses[key] for key in samples], "prior_frozen_windows": prefix,
            "prior_keys": sum(part["keys"] for part in prefix), "prior_HELD": sum(part["fixed_HELD_samples"] for part in prefix),
            "source_control_count": len(frozen["source_pins"]), "frozen_input_authority": authority,
            "old_native_A_B_route_reference_only": route, "raw_price_or_prepared_body_opens": 0,
            "new_empty_owner_for_future_controller": str(future_owner), "formal_credit": 0,
            "finite_arithmetic_samples": 0, "strict_historical_PIT": False}


def actual_cross(fiscal_ref, fiscal, cross_ref, report, released, inode):
    reader = sealed(W21 / "managed_candidate/terminal_readback_v2.py", CROSS_V2_SOURCE_SHA)
    need(cross_ref["sha256"] == CROSS_V2_SHA and report["wave30_fiscal_formal"] == fiscal_ref,
         "ORIGINAL_064_V2_OR_FORMAL_ANCESTRY_CHANGED")
    board = W21 / "managed_candidate/attempt-001"
    native = at_path(report["terminal"], board / "NATIVE_TERMINAL_READBACK.json")
    parent = at_path(native["native_wait"], board / "WAIT.json")
    launch = at_path(parent["launch"], board / "LAUNCH.json")
    slot = at_path(launch["slot"], board.parent / "SLOT-attempt-001.json")
    claimed = at_path(exact(native["result"])["acquisition"], board / "LOCK_ACQUIRED.json")
    result = at_path(native["result"], board / "RESULT.json")
    need(native["status"] == "ACTUAL_CROSS26_2017_00_064_072_PARENT_AND_AB_SAME_INODE_CLOSED"
         and all(item["scope"] == SCOPE and item["segment"] == PREVIOUS for item in (native, parent, launch, released, result))
         and (native["keys"], native["fixed_HELD_samples"], native["full_bucket_year"], native["formal_credit"])
         == (15808, 15, False, 0)
         and native["same_inode_release"] == report["same_inode_release"]
         and native["native_phases"] == report["actual_original_AB"] == result["native_phases"]
         and native["completion"] == released["completion"] == result["completion"]
         and released["result"] == native["result"] and released["parent_wait"] == native["native_wait"]
         and slot["predecessors"]["refs"]["fiscal136"]["formal_at"] == fiscal["at"]
         and slot["predecessors"]["refs"]["fiscal136"]["formal"] == fiscal_ref
         and claimed["latest_real_predecessor_release"] == fiscal["same_inode_release"]
         and parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"])
         and parent["pid"] == launch["pid"] == claimed["pid"] == launch["identity"][0]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and O.closure(released, inode)
         and result["descriptor_closed"] is True,
         "ORIGINAL_064_NATIVE_SLOT_COMMIT_AND_SAME_INODE_CUSTODY_DRIFT")
    O.parent(parent)
    owner = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=PREVIOUS)
    completion = at_path(native["completion"], owner / "COMPLETED.json")
    partial_ref = native["native_phases"]["original_partial_check"]
    partial = at_path(partial_ref, owner / "validation_output/PARTIAL_CHECK.json")
    need(completion["validated_group"]["proof"]["path"].startswith(str(owner) + "/")
         and partial["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
         and (partial["complete"], partial["full_keys"], partial["independent_samples"], partial["differences"], partial["states"])
         == (False, 15808, 15, 0, {"HELD": 15808}), "ORIGINAL_064_PARTIAL_B_CHANGED")
    for role in ("compute", "check"):
        phase = board / "native" / f"{SCOPE}.segment.{PREVIOUS}"
        started = at_path(native["native_phases"][role + "_launch"], phase / f"{role}.launch.json")
        ended = at_path(native["native_phases"][role + "_exit"], phase / f"{role}.exit.json")
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and zero(ended["native_exit"])
             and ended["pid"] == started["pid"] and ended["identity"] == started["identity"],
             "ORIGINAL_064_A_B_EXIT_OR_IDENTITY_CHANGED:" + role)
    need(result == exact(parent["stdout"]), "ORIGINAL_064_PROCESS_STDOUT_CHANGED")
    O.timestamps(fiscal["at"], launch["at"], claimed["at"], result["at"], parent["at"],
                 released["acquired_at"], released["closed_at"])
    return {"independent_terminal": cross_ref, "reader": reader, "native_terminal": report["terminal"],
            "actual_parent": native["native_wait"], "actual_AB": report["actual_original_AB"],
            "same_inode_release": report["same_inode_release"], "completion": native["completion"],
            "partial_B": partial_ref, "closed_at": released["closed_at"], "keys": 15808, "fixed_HELD": 15}


def current_pair_and_books(fiscal_ref, fiscal, report, cross_release, inode, *, after_fiscal=False):
    pair_ref, pair, pair_release = C.native_pair(inode, cross_release)
    if not after_fiscal:
        checked = C.joint_formal(fiscal_ref, fiscal, report, pair_ref, pair, pair_release)
        need(checked is not None and checked["formal"]["sha256"] == DAY_MONTH_SHA,
             "ACTUAL_908_666_JOINT_FORMAL_REQUIRED")
        return checked
    # The already checked formal event is now a historical prefix. The Wave31 guard
    # verifies the single actual suffix, live books and matching append below.
    path = C.JOINT / "FINAL_READBACK.json"
    ref = sealed(path, DAY_MONTH_SHA)
    final = at_path(ref, path)
    post = at_path(final["post_wait"], Path(final["post_wait"]["path"]))
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["counts"] == C.AFTER
         and final["native_readback"] == pair_ref and final["same_inode_release"] == pair["same_inode_release"]
         and final["fiscal_final"] == fiscal_ref and final["cross_predecessor"]["terminal"] == report["terminal"]
         and post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["native_exit"]) and post["at"] == final["at"],
         "EXACT_HISTORICAL_DAY_MONTH_PAIR_CUSTODY_CHANGED")
    O.timestamps(pair_release["closed_at"], final["at"])
    return {"formal": ref, "formal_books": final["formal_books"], "post_wait": final["post_wait"],
            "earliest_start": final["at"], "known_official_appends": [C.MONTH, C.DAY]}


def fiscal31_pending():
    paths = {"native_parent": F31_BOARD / "WAIT.json", "native_terminal": F31_BOARD / "NATIVE_TERMINAL_READBACK.json",
             "same_inode_release": F31_BOARD / "SAME_INODE_RELEASE.json", "formal_final": F31_FINAL}
    if paths["native_parent"].is_file():
        wait_ref = pin(paths["native_parent"])
        wait = at_path(wait_ref, paths["native_parent"])
        launch = at_path(wait["launch"], F31_BOARD / "LAUNCH.json")
        need(wait["scope"] == launch["scope"] == F31_SCOPE and wait["source"] == "ACTUAL_PARENT_WAIT"
             and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
             and type(wait["native_exit"]) is int, "WAVE31_WRONG_ORIGINAL_PARENT_PRESERVE")
        if not zero(wait["native_exit"]):
            stderr_path = F31_BOARD / "native.stderr"
            need(wait["stderr"] == pin(stderr_path), "WAVE31_ACTUAL_FAILURE_LOG_DRIFT")
            O.timestamps(launch["at"], wait["at"])
            return {"status": "HOLD_WAVE31_ACTUAL_PARENT_NONZERO_PRESERVE",
                    "expected_next": F31_SCOPE, "native_parent": wait_ref, "native_exit": wait["native_exit"],
                    "pid": wait["pid"], "launch": wait["launch"], "stderr": wait["stderr"],
                    "last_error": stderr_path.read_text().splitlines()[-1],
                    "missing_actual_receipts": {name: str(p) for name, p in paths.items() if not p.is_file()}}, 2
    missing = {name: str(path) for name, path in paths.items() if not path.is_file()}
    if missing:
        launched = F31_BOARD / "LAUNCH.json"
        observed = pin(launched) if launched.is_file() else None
        if observed:
            receipt = at_path(observed, launched)
            need(receipt["scope"] == F31_SCOPE and receipt["source"] == "ACTUAL_CHILD_LAUNCH",
                 "WAVE31_WRONG_ORIGINAL_LAUNCH_PRESERVE")
        return {"status": PENDING, "missing_actual_receipts": missing, "expected_next": F31_SCOPE,
                "observed_fiscal_launch": observed}, 75
    return None


def fiscal31_actual(inode, day_month, cross):
    final_ref = pin(F31_FINAL)
    final = at_path(final_ref, F31_FINAL)
    need(final["status"] == "WAVE31_FISCAL138_READBACK" and final["scope"] == F31_SCOPE,
         "EXACT_ORIGINAL_WAVE31_FORMAL_SCOPE_REQUIRED")
    terminal = at_path(final["native_readback"], F31_BOARD / "NATIVE_TERMINAL_READBACK.json")
    parent = at_path(final["native_wait"], F31_BOARD / "WAIT.json")
    launch = at_path(parent["launch"], F31_BOARD / "LAUNCH.json")
    released = at_path(final["same_inode_release"], F31_BOARD / "SAME_INODE_RELEASE.json")
    stage = at_path(terminal["staging"], F31_HOME / "STAGING.json")
    order = at_path(terminal["order"], F31_HOME / "CONTROLLER_ORDER.json")
    proof = at_path(terminal["production_verification"], F31_HOME / "VERIFICATION.json")
    previous = stage["predecessors"]
    need(terminal["scope"] == parent["scope"] == launch["scope"] == order["scope"] == stage["scope"] == F31_SCOPE
         and terminal["formal_posted"] is False and zero(terminal["parent_exit_code"])
         and (terminal["keys"], terminal["fixed_samples"]) == (F31_KEYS, F31_SAMPLES)
         and (proof["keys"], proof["prespecified_samples"], proof["prespecified_differences"]) == (F31_KEYS, F31_SAMPLES, 0)
         and previous["day05_month29_formal"] == day_month["formal"]
         and previous["cross064"]["terminal"] == cross["native_terminal"]
         and previous["cross064"]["release"] == cross["same_inode_release"]
         and previous["current_bookkeeping"]["books"] == day_month["formal_books"]
         and previous["queue"]["ordinal"] == 52 and stage["periods"] == F31_PERIODS
         and stage["shared_lock"] == inode == terminal["published_under_same_inode"]
         and launch["staged"] == order["staging"] == terminal["staging"] and launch["order"] == terminal["order"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == parent["pid"] == launch["identity"][0]
         and final["native_wait"] == terminal["parent_actual_wait"] == released["native_parent_wait"]
         and final["same_inode_release"] == terminal["release"] and released["production_verification"] == terminal["production_verification"]
         and O.closure(released, inode), "WAVE31_ACTUAL_NATIVE_STAGE_PAIR_SOURCE_OR_SAME_INODE_CHANGED")
    O.parent(parent)
    clocks = [day_month["earliest_start"], launch["at"]]
    for role in ("compute", "check"):
        phase = terminal["native"][role]
        started = at_path(phase["launch"], F31_HOME / f"run-001/{role}.launch.json")
        ended = at_path(phase["wait"], F31_HOME / f"run-001/{role}.exit.json")
        identity = at_path(phase["identity"], F31_HOME / f"run-001/{role}.identity.json")
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and zero(ended["exit_code"]) and zero(phase["exit_code"])
             and ended["launched"] == phase["launch"] and (started["pid"], ended["pid"], identity["pid"]) == (phase["pid"],) * 3
             and identity["ppid"] == phase["ppid"] == parent["pid"]
             and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (inode["device"], inode["inode"])
             and (started["at"], ended["at"]) == (phase["started"], phase["exited"]),
             "WAVE31_ACTUAL_A_B_UNSUCCESSFUL_OR_PARENT_MISMATCH:" + role)
        clocks.extend([started["at"], identity["at"], ended["at"]])
    formal = at_path(final["formal_receipt"], F31_ADOPT / "FORMAL_ACCEPTANCE.json")
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent.parent == F31_ADOPT and post_path.parent.name in {"post-001", "post-002"},
         "WAVE31_WRONG_FORMAL_POST_OWNER")
    post = at_path(final["post_wait"], post_path)
    post_launch = at_path(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    post_intent = at_path(post["intent"], post_path.with_name("POST_INTENT.json"))
    need(post["stdout"] == pin(post_path.with_name("post.stdout"))
         and post["stderr"] == pin(post_path.with_name("post.stderr")),
         "WAVE31_FORMAL_PROCESS_LOG_DRIFT")
    returned = json.loads(post_path.with_name("post.stdout").read_bytes().strip().splitlines()[-1])
    event = final["formal_event"]
    need(formal["status"] == "PASS_FISCAL_202105_202106_OFFICIAL"
         and formal["scope"] == formal["task"] == event["task_id"] == F31_SCOPE and formal["added"] == [F31_SCOPE]
         and zero(formal["repeat_added"]) and (formal["official_months"], formal["official_keys"]) == F31_COUNTS
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (F31_KEYS, F31_SAMPLES)
         and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["periods"] == F31_PERIODS
         and (event["added_keys"], event["prespecified_numeric_cases"]) == (F31_KEYS, F31_SAMPLES)
         and post["source"] == "ACTUAL_PARENT_WAIT" and post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and post["scope"] == post_launch["scope"] == F31_SCOPE and post["role"] == post_launch["role"] == "FORMAL_FISCAL_POST"
         and post["pid"] == post_launch["pid"] == post_launch["identity"][0] and zero(post["exit"])
         and post["intent"] == post_launch["intent"] and post_launch["argv"] == post_intent["argv"]
         and post_intent["review"] == final["independent_review"]
         and post_intent["binding"] == final["adoption_binding"]
         and post_intent["native_readback"] == final["native_readback"]
         and (returned == final["formal_receipt"] or returned.get("receipt") == final["formal_receipt"])
         and post["at"] == final["at"],
         "EXACT_WAVE31_FORMAL_PARENT_RECEIPT_OR_SINGLE_EVENT_REQUIRED")
    O.timestamps(*clocks, parent["at"], released["acquired_at"], released["closed_at"],
                 post_launch["at"], event["at"], formal["at"], final["at"])
    live = {name: pin(C.CONTROL / name) for name in C.BOOK_NAMES}
    raw = (C.CONTROL / C.EVENTS).read_bytes()
    before = day_month["formal_books"][C.EVENTS]
    prefix, tail = raw[:before["bytes"]], raw[before["bytes"]:]
    progress, index = exact(live[C.PROGRESS]), exact(live[C.INDEX])
    metrics = progress[C.AXIS]
    need(live == final["formal_books"] and formal["formal_index"] == live[C.INDEX]
         and (len(metrics["accepted_periods"]), metrics["accepted_keys"]) == F31_COUNTS
         and all((progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]) == tuple(count)
                 for axis, count in C.AFTER.items())
         and len(prefix) == before["bytes"] and sha256(prefix).hexdigest() == before["sha256"]
         and [json.loads(line) for line in tail.splitlines()] == [event]
         and event["standalone_recovery"] == index["pairs"][F31_SCOPE]["recovery"]
         and pin(F31_FINAL) == final_ref and live == {name: pin(C.CONTROL / name) for name in C.BOOK_NAMES},
         "LIVE_WAVE31_THREE_BOOKS_MUST_BE_EXACT_SINGLE_APPEND")
    return {"status": "ACTUAL_WAVE31_FISCAL138_SAME_INODE_AND_THREE_BOOKS_VERIFIED",
            "formal": final_ref, "formal_at": final["at"], "native_terminal": final["native_readback"],
            "actual_parent": final["native_wait"], "actual_AB": terminal["native"], "formal_wait": final["post_wait"],
            "same_inode_release": final["same_inode_release"], "released_at": released["closed_at"], "books": live}, 0


def assessment():
    frozen = original_manifest()
    fiscal_ref, fiscal, cross_ref, cross, cross_release, inode = C.upstream()
    prior = actual_cross(fiscal_ref, fiscal, cross_ref, cross, cross_release, inode)
    waiting = fiscal31_pending()
    day_month = current_pair_and_books(fiscal_ref, fiscal, cross, cross_release, inode, after_fiscal=waiting is None)
    if waiting:
        upstream, code = waiting
    else:
        upstream, code = fiscal31_actual(inode, day_month, prior)
    preview = F31 / "managed_candidate/ACTUAL_MANAGED_PREVIEW_V2.json"
    managed = exact(pin(preview))
    need(managed["scope"] == F31_SCOPE and managed["status"] == "WAVE31_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED"
         and (managed["scope_keys"], managed["fixed_samples"]) == (F31_KEYS, F31_SAMPLES)
         and managed["predecessors"]["day05_month29_formal"] == day_month["formal"]
         and managed["predecessors"]["cross064"]["terminal"] == prior["native_terminal"],
         "ORIGINAL_WAVE31_SELECTED_CHAIN_DRIFT")
    return {"status": upstream["status"], "frozen": frozen, "actual_cross064": prior, "day_month_formal": day_month,
            "wave31": upstream | {"prepared_only_receipt": pin(preview), "keys": F31_KEYS, "samples": F31_SAMPLES},
            "inode_metadata_only": inode, "formal_credit": 0, "production_lock_opened": False,
            "production_started": False, "signed": False, "formal_written": False}, code


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_READ_ONLY_REQUIRED")
    sys.addaudithook(fence)
    try:
        result, code = (original_manifest(), 0) if args.manifest else assessment()
    except (AssertionError, OSError, ValueError, KeyError, TypeError, IndexError) as issue:
        result, code = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
