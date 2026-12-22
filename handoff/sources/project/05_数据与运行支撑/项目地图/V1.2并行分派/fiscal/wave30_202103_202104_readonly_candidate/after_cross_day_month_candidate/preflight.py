"""Read Wave30's selected predecessor chain and replay the exact joint journal in memory."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LANES = ROOT.parents[1]
PROJECT = LANES.parents[2]
W29 = LANES / "fiscal/wave29_next_frozen_candidate"
HOME = W29 / "managed_candidate/attempt-001"
CROSS = LANES / "cross26/wave20_2017_00_048_056_readonly_candidate/attempt-001"
PAIR_HOME = LANES / "monthly/after_day906_month664_original_queue_candidate/managed_wiring"
ADOPT = PAIR_HOME / "adoption_candidate"
PAIR_FINAL = ADOPT / "FINAL_READBACK.json"
JOB = "day04-month43-after-cross048-056"
DAY_BOARD = PAIR_HOME / "controller_runs" / JOB
OUTER = PAIR_HOME / "controller_after_cross_run_001/RESULT.json"
CONTROL = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
INDEX, EVENTS, PROGRESS = "自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json"
NAMES = (INDEX, EVENTS, PROGRESS)
FISCAL = "FISCAL162_formal_axis_current"
DAY, MONTH = "other39-daily6.04.2024", "month61.43.2018"
PAIR_AXES = {"OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"}
PAIR = [DAY, MONTH]
ORDER = [MONTH, DAY]
SCOPES = ["fiscal162.202101.202102", "cross26.00.2017.segment.048_056", JOB, "fiscal162.202103.202104"]
BASELINE = (134, 51_782_490)
BASE_SHA = "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1"
BASE_RELEASE_SHA = "2e28ef867bf454b50d7c343316a85d3769637e01c2f47b1471f9455525261fe9"
ADOPT_SHA = "4651e30790c7876bce5a6130de839663a41015885dd3ff94ef6d0436bf423cc7"
ISSUER = "REF_REDACTED"


def need(condition, message):
    if not condition:
        raise ValueError(message)


def signature(path, raw):
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def pin(path, digest=None):
    need(path.resolve() == path and path.is_file(), "WAVE30_CHAIN_EXPECTED_CONTROL_FILE:" + path.name)
    ref = signature(path, path.read_bytes())
    need(digest is None or ref["sha256"] == digest, "WAVE30_CHAIN_SOURCE_PIN_DRIFT:" + path.name)
    return ref


def exact(ref, path=None, *, as_bytes=False):
    at = Path(ref["path"])
    need((path is None or at == path) and at.resolve() == at and at.is_file(), "WAVE30_CHAIN_WRONG_RECEIPT_OWNER:" + str(at))
    raw = at.read_bytes()
    need(signature(at, raw) == ref, "WAVE30_CHAIN_RECEIPT_PIN_DRIFT:" + at.name)
    return raw if as_bytes else json.loads(raw)


def load(path, digest, name):
    ref = pin(path, digest)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module, ref


def times(*raw):
    sequence = [datetime.fromisoformat(value) for value in raw]
    need(all(item.utcoffset() is not None for item in sequence) and sequence == sorted(sequence),
         "WAVE30_SELECTED_CHAIN_TIME_ORDER_DRIFT")


def zero(value):
    return type(value) is int and value == 0


def original_joint():
    release_ref = pin(ADOPT / "RELEASE.json", ADOPT_SHA)
    manifest = exact(release_ref)
    need(manifest["status"] == "DAY04_MONTH43_FORMAL_ADOPTION_WIRING_ONLY" and manifest["scope"] == PAIR,
         "WAVE30_DAY_MONTH_ADOPTION_SCOPE_DRIFT")
    for name, ref in manifest["members"].items():
        need(pin(ADOPT / name) == ref, "WAVE30_DAY_MONTH_ADOPTION_MEMBER_DRIFT:" + name)
    sys.path[:0] = [str(ADOPT), str(PAIR_HOME)]
    transaction, _ = load(ADOPT / "transaction.py", manifest["members"]["transaction.py"]["sha256"], "_wave30_original_joint")
    pair = transaction.journal_module()
    month, day = pair.writers()
    need(transaction.ORDER == ORDER and (month.L.INDEX, month.L.EVENTS, month.L.PROGRESS) == NAMES,
         "WAVE30_ORIGINAL_PAIR_TRANSACTION_INTERFACE_CHANGED")
    return transaction, pair, month, day, release_ref


def require_fiscal(progress):
    axis = progress[FISCAL]
    accepted = set(axis["accepted_periods"])
    need((len(axis["accepted_periods"]), axis["accepted_keys"]) == BASELINE and len(accepted) == BASELINE[0]
         and {"202101", "202102"} <= accepted
         and accepted.isdisjoint({"202103", "202104"}), "WAVE30_CHAIN_FISCAL_134_SCOPE_REQUIRED")


def journal_ancestry(live, old_axes, wave29_books, paired_final, monthly_record, daily_ref, runtime, control):
    """Prove exact ancestry, then reproduce the real monthly/day reducer bytes without commit."""
    txn, pair, month, daily = runtime[:4]
    hashes = lambda raw: {name: signature(control / name, blob) for name, blob in raw.items()}
    no_pair = lambda progress: {name: line for name, line in progress.items() if name not in txn.BEFORE}
    need(set(live) == set(wave29_books) == set(NAMES) and hashes(live) == paired_final["formal_books"],
         "WAVE30_CHAIN_CURRENT_THREE_BOOKS_DO_NOT_MATCH_PAIR_READBACK")
    before_events = live[EVENTS][:wave29_books[EVENTS]["bytes"]]
    need(signature(control / EVENTS, before_events) == wave29_books[EVENTS],
         "WAVE30_CHAIN_WAVE29_EVENT_PREFIX_REWRITTEN")
    need(signature(control / INDEX, live[INDEX]) == wave29_books[INDEX],
         "WAVE30_CHAIN_FISCAL_INDEX_REWRITTEN")
    actual_after = json.loads(live[PROGRESS])
    require_fiscal(actual_after)
    reconstructed = actual_after | {name: old_axes[name] for name in txn.BEFORE}
    before = {INDEX: live[INDEX], EVENTS: before_events, PROGRESS: month.L.wire(reconstructed)}
    need(hashes(before) == wave29_books, "WAVE30_CHAIN_ANCESTOR_PROGRESS_OR_UNRELATED_AXIS_REWRITTEN")
    need(no_pair(reconstructed) == no_pair(actual_after), "WAVE30_CHAIN_UNRELATED_AXIS_MUTATED")
    need({k: [reconstructed[k]["accepted_bucket_years"], reconstructed[k]["accepted_keys"]] for k in txn.BEFORE} == txn.BEFORE
         and {k: [actual_after[k]["accepted_bucket_years"], actual_after[k]["accepted_keys"]] for k in txn.AFTER} == txn.AFTER,
         "WAVE30_CHAIN_EXACT_PAIR_COUNTERS_CHANGED")
    raw_suffix = live[EVENTS][len(before_events):]
    entries = [json.loads(line) for line in raw_suffix.splitlines()]
    expected_suffix = b"".join((json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n").encode()
                               for row in paired_final["formal_events"])
    need(len(entries) == 2 and entries == paired_final["formal_events"] and raw_suffix == expected_suffix,
         "WAVE30_CHAIN_NOT_EXACT_TWO_APPENDED_EVENT_BYTES")
    ledger_entries, exact_pair = txn.scope_events(live, month.L)
    need(ledger_entries[-2:] == exact_pair == entries, "WAVE30_CHAIN_PAIR_EVENT_DUPLICATED_OR_NOT_CONTIGUOUS")
    daily_record = exact(daily_ref)
    txn.validate_records(monthly_record, daily_record)
    txn.validate_events(entries, [monthly_record, daily_ref])
    # The original pair transaction wraps the pure changes function in commit.
    # Use that exact function only, with the event times already observed.
    changes = pair.transaction(month, daily, daily_ref).__globals__["changes"]
    clock = iter(row["at"] for row in entries)
    prior_clock = month.L.now
    try:
        month.L.now = lambda: next(clock)
        order, rebuilt = changes(control, {"raw": before}, [monthly_record, daily_ref])
    finally:
        month.L.now = prior_clock
    need(order == ORDER and rebuilt == live, "WAVE30_CHAIN_ORIGINAL_JOURNAL_REPLAY_BYTES_DIFFER")
    return {"ancestor_books": wave29_books, "current_books": hashes(live),
            "ordered_events": [{"event": row["event"], "slots": row["slots"], "at": row["at"]} for row in entries],
            "fiscal_months": BASELINE[0], "fiscal_keys": BASELINE[1],
            "fiscal_index_byte_identical": True, "progress_and_events_original_reducer_byte_identical": True,
            "unrelated_progress_unchanged": True, "lifecycle_effects": False}


def released(ref, where, inode):
    item = exact(ref, where)
    need({key: item[key] for key in inode} == inode and item["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and item["acquired"] is item["closed"] is True, "WAVE30_CHAIN_EXACT_RECORDED_SAME_INODE_REQUIRED")
    return item


def cross_proof(upstream, inode):
    terminal_path = CROSS / "NATIVE_TERMINAL_READBACK.json"
    if not terminal_path.is_file():
        wait = CROSS / "WAIT.json"
        if wait.is_file():
            parent = exact(pin(wait))
            need(parent["scope"] == "cross26.00.2017" and parent["segment"] == "048_056"
                 and parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"]),
                 "WAVE30_CHAIN_KEEP_FAILED_CROSS048_ATTEMPT")
        return None
    ref = pin(terminal_path)
    done = exact(ref)
    release = released(done["same_inode_release"], CROSS / "SAME_INODE_RELEASE.json", inode)
    parent = exact(done["native_wait"], CROSS / "WAIT.json")
    start = exact(parent["launch"], CROSS / "LAUNCH.json")
    result = exact(done["result"], CROSS / "RESULT.json")
    got = exact(result["acquisition"], CROSS / "LOCK_ACQUIRED.json")
    need(all(item["scope"] == "cross26.00.2017" and item["segment"] == "048_056"
             for item in (done, release, parent, start, result))
         and done["status"] == "ACTUAL_CROSS26_2017_00_048_056_PARENT_AND_AB_SAME_INODE_CLOSED"
         and (done["keys"], done["fixed_HELD_samples"], done["full_bucket_year"], done["formal_credit"]) == (16224, 15, False, 0)
         and got["latest_real_predecessor_release"] == upstream["release"]
         and parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"])
         and start["source"] == "ACTUAL_CHILD_LAUNCH" and parent["pid"] == start["pid"] == got["pid"]
         and release["parent_wait"] == done["native_wait"] and release["result"] == done["result"]
         and release["completion"] == done["completion"] == result["completion"]
         and result["descriptor_closed"] is True, "WAVE30_CROSS048_OR_WAVE29_HANDOFF_DRIFT")
    for role in ("compute", "check"):
        run = CROSS / "native/cross26.00.2017.segment.048_056"
        launch = exact(done["native_phases"][role + "_launch"], run / (role + ".launch.json"))
        wait = exact(done["native_phases"][role + "_exit"], run / (role + ".exit.json"))
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and zero(wait["native_exit"])
             and launch["pid"] == wait["pid"] and launch["identity"] == wait["identity"],
             "WAVE30_CROSS048_REAL_A_B_REQUIRED:" + role)
    times(upstream["formal_at"], start["at"], parent["at"], release["acquired_at"], release["closed_at"])
    return {"terminal": ref, "parent": done["native_wait"], "release": done["same_inode_release"],
            "AB": done["native_phases"], "closed_at": release["closed_at"]}


def native_day(final, wave29, cross, inode):
    actual = exact(final["native_readback"], DAY_BOARD / "NATIVE_TERMINAL_READBACK.json")
    outer = exact(pin(OUTER))
    result = exact(final["native_result"], DAY_BOARD / "RESULT.json")
    wait = exact(final["native_wait"], DAY_BOARD / "WAIT.json")
    launch = exact(wait["launch"], DAY_BOARD / "LAUNCH.json")
    lease = released(final["same_inode_release"], DAY_BOARD / "SAME_INODE_RELEASE.json", inode)
    need(actual["status"] == "ACTUAL_PAIR_DAY04_MONTH43_RELEASED" and actual["pair"] == PAIR
         and outer["status"] == "DAY04_MONTH43_NATIVE_A_B_AND_SAME_INODE_READ_BACK" and outer["job"] == JOB
         and outer["native"] == final["native_readback"] and outer["release"] == final["same_inode_release"]
         and actual["original_result"] == final["native_result"] == lease["pair_result"]
         and actual["same_inode_release"] == final["same_inode_release"]
         and actual["actual_parent_wait"] == final["native_wait"] == lease["parent_actual_wait"]
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and final["fiscal_final"] == wave29["final"] and outer["cross_terminal"] == cross["terminal"]
         and all(final["cross_predecessor"][key] == cross[key] for key in ("terminal", "parent", "release", "closed_at")),
         "WAVE30_CHAIN_EXACT_DAY04_MONTH43_NATIVE_ANCESTOR_REQUIRED")
    need(set(actual["original_A_B_phases"]) == {"daily", "month"}, "WAVE30_CHAIN_BOTH_DAY_MONTH_NATIVE_ROLES_REQUIRED")
    for lane, scope in (("daily", DAY), ("month", MONTH)):
        phase = actual["original_A_B_phases"][lane]
        business = result["business"][lane]
        need(set(phase["exits"]) == {"compute", "check"} and phase["receipt"] == business["receipt"] and
             [phase["exits"][name] for name in ("compute", "check")] == business["exits"],
             "WAVE30_CHAIN_ORIGINAL_DAILY_MONTHLY_PHASE_BINDINGS_DRIFT")
        for role, ref in phase["exits"].items():
            owner = Path(ref["path"])
            ended = exact(ref)
            need(owner.name == "exit.json" and owner.parent.parent.name == scope and owner.parent.name.startswith(role + "-")
                 and ended["phase"] == role and zero(ended["native_exit"]) and zero(ended["supervisor_exit"]),
                 "WAVE30_CHAIN_DAY04_MONTH43_ACTUAL_PHASE_NOT_PASSED")
    times(cross["closed_at"], launch["at"], wait["at"], lease["acquired_at"], lease["closed_at"], outer["at"])
    return lease["closed_at"]


def paired_post(final, old, wave29, cross, inode):
    need(final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["scope"] == PAIR
         and (final["key_total_this_pair"], final["sample_total_this_pair"], final["repeat_added"]) == (86828, 1536, 0),
         "WAVE30_CHAIN_WRONG_DAILY04_MONTH43_FINAL_POST")
    native_closed = native_day(final, wave29, cross, inode)
    formal = exact(final["formal_post"], ADOPT / "FORMAL_POST.json")
    wait_path = Path(final["post_wait"]["path"])
    need(wait_path.name == "POST_WAIT.json" and wait_path.parent.parent == ADOPT
         and wait_path.parent.name in {"post-001", "post-002"}, "WAVE30_CHAIN_FOREIGN_DAY_MONTH_POST_WAIT")
    wait = exact(final["post_wait"], wait_path)
    launch = exact(wait["launch"], wait_path.with_name("POST_LAUNCH.json"))
    intent = exact(launch["intent"], wait_path.with_name("POST_INTENT.json"))
    grant_path = Path(final["formal_grant"]["path"])
    need(grant_path.parent == ADOPT and grant_path.suffix == ".json", "WAVE30_CHAIN_FOREIGN_DAY_MONTH_GRANT")
    grant = exact(final["formal_grant"])
    args = [str(ADOPT / "adopt.py"), "post-for-coordinator", "--job", JOB, "--grant", str(grant_path),
            "--grant-sha256", final["formal_grant"]["sha256"], "--attempt", str(int(wait_path.parent.name[-3:]))]
    reply_body = exact(wait["stdout"], wait_path.with_name("post.stdout"), as_bytes=True)
    exact(wait["stderr"], wait_path.with_name("post.stderr"), as_bytes=True)
    reply = json.loads(reply_body.strip().splitlines()[-1])
    evidence = grant["evidence"]
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]) and wait["pid"] == launch["pid"]
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and intent["argv"][-len(args):] == args
         and intent["grant"] == final["formal_grant"] and intent["job"] == JOB
         and grant["issuer_chat"] == ISSUER and grant["pair"] == PAIR
         and grant["decision"] == "POST_REAL_DAILY04_2024_MONTH43_2018_AFTER_FISCAL134_AND_CROSS048_056"
         and grant["books"] == evidence["formal_three_books_before"] == old["formal_books"]
         and grant["formal_output"] == final["formal_post"]["path"]
         and formal["status"] == reply["status"] == final["status"] and reply["formal_post"] == final["formal_post"]
         and zero(formal["repeat_added"]) and zero(reply["repeat_added"]) and formal["formal_write"] is True
         and formal["scope"] == PAIR and formal["counts"] == final["counts"] and formal["events"] == final["formal_events"]
         and formal["pair"] == evidence["pair"] == final["native_result"]
         and formal["parent_actual_wait"] == evidence["parent_wait"] == final["native_wait"]
         and formal["same_inode_release"] == evidence["same_inode_release"] == final["same_inode_release"]
         and formal["wave29_formal134"] == evidence["fiscal134"]
         and evidence["fiscal134"]["final"] == wave29["final"]
         and evidence["fiscal134"]["cross_if_preceded"]["terminal"] == cross["terminal"]
         and formal["month_candidate"] == evidence["month"] and formal["daily_candidate"] == evidence["daily"],
         "WAVE30_CHAIN_ORIGINAL_DAY_MONTH_FORMAL_TRANSACTION_DRIFT")
    times(native_closed, intent["at"], launch["at"], *[row["at"] for row in final["formal_events"]], wait["at"], final["at"])
    return exact(evidence["month"]), evidence["daily"]


def admitted_ancestor(wave29, old):
    terminal = exact(old["native_readback"], HOME / "controller_launch/NATIVE_TERMINAL_READBACK.json")
    stage = exact(terminal["staging"], HOME / "STAGING.json")
    body = exact(old["formal_receipt"], W29 / "adoption_candidate/FORMAL_ACCEPTANCE.json")
    admission = exact(pin(HOME / "run-001/admission.json"))
    copied = admission["progress_raw"]
    before = stage["baseline"]["fiscal_transaction_files"][PROGRESS]
    need(terminal["staging"] == admission["staged"] and terminal["release"] == wave29["release"]
         and isinstance(body["other_axes_preserved"], list) and PAIR_AXES <= set(body["other_axes_preserved"]) and
         {key: copied[key] for key in ("bytes", "sha256")} == {key: before[key] for key in ("bytes", "sha256")},
         "WAVE30_CHAIN_BEFORE_WAVE29_PROGRESS_COPY_NOT_BOUND")
    return exact(copied, HOME / "run-001/admitted_progress.json"), copied


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "WAVE30_CHAIN_ISOLATED_READ_ONLY_REQUIRED")
    static_release = pin(ROOT / "RELEASE.json", BASE_RELEASE_SHA)
    pinned_inputs = exact(static_release)["files"]
    pinned_report = exact(pinned_inputs["ACTUAL_PREFLIGHT.json"], ROOT / "ACTUAL_PREFLIGHT.json")
    original, source = load(ROOT / "preflight.py", BASE_SHA, "_wave30_frozen_readonly")
    report, rc = original.main()
    answer = {"status": report["status"], "at": datetime.now(timezone.utc).isoformat(),
              "scope": SCOPES[-1], "controller_selected_order": SCOPES, "original_D111_scheduler_dependencies": [],
              "original_frozen_readonly_entry": source, "current_fiscal": report.get("current_formal"),
              "fiscal_predecessor": report.get("fiscal_predecessor"), "issued": False, "production_started": False,
              "production_lock_opened": False, "formal_written": False, "frozen_unsigned_input_inventory": {
                  "source_release": static_release, "native_input_detail": pinned_inputs["ACTUAL_PREFLIGHT.json"],
                  "original_D111_queue": pinned_report["D111_queue"], "fresh_owner_verified_at_original_observation": True,
                  "A_scope": pinned_report["native_metadata"]["A_scope"],
                  "B_annual_2021": pinned_report["native_metadata"]["B_annual_2021"],
                  "prepared_member_count": 709, "expected_keys": 910116, "expected_samples": 5832,
                  "needs_live_predecessor_and_three_book_proofs_before_any_issuance": True}}
    if rc:
        return answer, rc
    upstream = report["fiscal_predecessor"]["actual"]
    inode = report["fiscal_predecessor"]["recorded_predecessor_inode"]
    cross = cross_proof(upstream, inode)
    if cross is None:
        return answer | {"status": "WAIT_SELECTED_ACTUAL_CROSS048_PARENT_A_B_AND_RELEASE"}, 75
    if not PAIR_FINAL.is_file() or not OUTER.is_file():
        wait = DAY_BOARD / "WAIT.json"
        if wait.is_file():
            parent = exact(pin(wait))
            need(parent["source"] == "ACTUAL_PARENT_WAIT" and zero(parent["native_exit"]),
                 "WAVE30_CHAIN_KEEP_FAILED_DAY04_MONTH43_ATTEMPT")
        return answer | {"status": "WAIT_SELECTED_ACTUAL_DAY04_MONTH43_NATIVE_AND_FORMAL_PAIR", "cross": cross}, 75
    final_ref = pin(PAIR_FINAL)
    final = exact(final_ref)
    old = exact(upstream["final"], W29 / "adoption_candidate/FINAL_READBACK.json")
    month_record, day_ref = paired_post(final, old, upstream, cross, inode)
    copy_axes, admission = admitted_ancestor(upstream, old)
    joint = original_joint()
    refs = report["formal_books_read_only"]
    live = {name: exact(refs[name], CONTROL / name, as_bytes=True) for name in NAMES}
    ancestry = journal_ancestry(live, copy_axes, old["formal_books"], final, month_record, day_ref, joint, CONTROL)
    need(all(pin(CONTROL / name) == refs[name] for name in NAMES)
         and not (joint[2].shared.WORK / "active.json").exists(), "WAVE30_CHAIN_CURRENT_THREE_BOOKS_MOVED")
    return answer | {"status": "SELECTED_ACTUAL_CHAIN_VERIFIED_UNSIGNED_INPUTS_ONLY", "unsigned_inputs": {
        "scope": SCOPES[-1], "D111_queue": report["D111_queue"], "native_metadata": report["native_metadata"],
        "frozen_preflight_source": source, "selected_chain_source": pin(HERE / "preflight.py"),
        "formal_books": refs, "wave29": upstream, "cross048": cross,
        "day04_month43_formal": final_ref, "joint_adoption_source": joint[4], "admitted_prior_progress_copy": admission,
        "same_inode_predecessor_release": final["same_inode_release"], "recorded_previous_inode": inode,
        "earliest_by_predecessor": final["at"], "original_joint_journal_ancestry": ancestry}}, 0


if __name__ == "__main__":
    try:
        result, code = main()
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        result, code = {"status": "READ_ONLY_REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
