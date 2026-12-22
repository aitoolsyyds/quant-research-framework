"""Read-only original D111 Wave26 scope, past artifacts and actual predecessor."""
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import hashlib
import inspect
import json
import os
from pathlib import Path
import sys
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W25 = HERE.with_name("wave25_next_frozen_candidate")
OLD_CODE = W25 / "preflight.py"
OLD_SHA = "3b6294bd0d662b14ec82db5d92ea06b07def7e4bb35dde2ae1e0b5cd59d65a3f"
OLD_RESULT_SHA = "9500390c841de9b759ea2f9e37236ee4d85b700b50cab58b18a71ac599930155"
assert hashlib.sha256(OLD_CODE.read_bytes()).hexdigest() == OLD_SHA, "WAVE25_READONLY_SOURCE_DRIFT"
spec = spec_from_file_location("_pinned_wave25_preflight", OLD_CODE)
older = module_from_spec(spec)
spec.loader.exec_module(older)
P, require, bound = older.P, older.require, older.bound
BOOKS, CONTROL, JOURNAL = older.older.BOOKS, older.CONTROL, older.older.JOURNAL
SCOPE, PRIOR, NEXT = "fiscal162.202006.202007", older.SCOPE, "fiscal162.202008.202009"
PERIODS = ["202006", "202007"]
ID = "89879427a4c8749fb395d428fd6e4ce1546020f0c84b3bfcb508f882ef55ce87"
OLD_ID = "505ab1817c3fae27bc1a305a08e2bf6a7e7970408b305991d6bbd56e759a103d"
MONTH = {"202006": (390906, "2020-06-30", "2020-07-01T20:00:01+00:00"),
         "202007": (393174, "2020-07-31", "2020-08-03T20:00:01+00:00")}
KEYS, SAMPLES = 784080, 5832
BASE, EXPECTED_BASE = (124, 47742696), (126, 48521592)
AFTER = (128, EXPECTED_BASE[1] + KEYS)
BASE_HOME = W25 / "attempt-001"
W25_BOARD = BASE_HOME / "controller_launch"
W25_ADOPT = W25 / "adoption_candidate"
PRICE77 = P.LANES / "technical/recursive77_remaining_nine_candidate"


def guard(event, args):
    P.guard(event, args)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        require(path.suffix not in {".parquet", ".gz", ".npy", ".zip", ".csv", ".feather"} or
                path.name == "qualification_axis.parquet" or "public_metadata_checkpoint" in path.parts,
                "UNAUTHORIZED_NUMERIC_DATA_BODY:" + str(path))
    if event == "subprocess.Popen":
        require(args[1] in (["lsof", "-nP", "-Fp", str(P.LOCK)], ["/usr/sbin/sysctl", "-n", "hw.memsize"],
                            ["/usr/bin/memory_pressure", "-Q"]), "WAVE26_READONLY_STATUS_SUBPROCESS_ONLY")


def queue(accepted):
    # Advance only this local set for the successor lookup; preserve the observed official months separately.
    params = {name: globals()[name] for name in ("SCOPE", "PRIOR", "NEXT", "ID", "OLD_ID", "PERIODS", "KEYS")}
    # The frozen previous helper pins its ordinal at 46. Keep it unmodified and use its source as a verifier.
    text = inspect.getsource(older.original_queue)
    for before, after in (("order[44:47]", "order[45:48]"), ("order[:45]", "order[:46]"),
                          ('"zero_based_index": 45', '"zero_based_index": 46'), ('"queue_ordinal": 46', '"queue_ordinal": 47')):
        require(text.count(before) == 1, "WAVE25_ORIGINAL_QUEUE_PROOF_CHANGED:" + before)
        text = text.replace(before, after)
    scope = vars(older) | params
    exec(compile(text, str(OLD_CODE), "exec"), scope)
    hypothetical = accepted | set(older.PERIODS)
    result = scope["original_queue"](hypothetical)
    require(result.pop("first_not_formally_accepted") == SCOPE, "WAVE26_NOT_EXACT_NEXT_AFTER_WAVE25")
    result["first_after_actual_wave25_prerequisite"] = SCOPE
    result["observed_current_first_unaccepted"] = SCOPE if hypothetical == accepted else PRIOR
    result["queue_classified_using_unmodified_authoritative_snapshot"] = True
    return result


def snapshot():
    require(not (JOURNAL / "active.json").exists(), "WAIT_FORMAL_JOURNAL_ACTIVE_READ_LATER")
    refs = {name: P.pin(CONTROL / name) for name in BOOKS}
    fiscal = bound(refs[BOOKS[0]])["FISCAL162_formal_axis_current"]
    accepted = set(fiscal["accepted_periods"])
    totals = (len(accepted), fiscal["accepted_keys"])
    index = bound(refs[BOOKS[2]])
    events = [row for line in (CONTROL / BOOKS[1]).read_bytes().splitlines()
              if (row := json.loads(line)).get("task_id") in {PRIOR, SCOPE}
              and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    require(totals in (BASE, EXPECTED_BASE) and len(accepted) == len(fiscal["accepted_periods"])
            and set(PERIODS).isdisjoint(accepted) and SCOPE not in index["pairs"]
            and not any(row["task_id"] == SCOPE for row in events)
            and ((PRIOR in index["pairs"]) == (totals == EXPECTED_BASE))
            and (set(older.PERIODS) & accepted) == (set(older.PERIODS) if totals == EXPECTED_BASE else set()),
            "FORMAL_FISCAL_AXIS_NO_LONGER_EXACT_WAVE26_PREDECESSOR_OR_ALREADY_ADOPTED")
    return refs, accepted, totals, events


def prior_proof(totals, events, source):
    final_path = W25_ADOPT / "FINAL_READBACK.json"
    wait_path = W25_BOARD / "WAIT.json"
    wait_ref = P.pin(wait_path) if wait_path.is_file() else None
    wait = bound(wait_ref) if wait_ref else None
    if wait is not None:
        require(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == PRIOR and type(wait["native_exit"]) is int,
                "WRONG_NATIVE_WAVE25_WAIT")
        if wait["native_exit"] != 0:
            return {"status": "PRESERVE_WAVE25_NATIVE_FAILURE", "actual_wait": wait_ref, "exit": wait["native_exit"]}
    if not final_path.is_file() or totals != EXPECTED_BASE:
        return {"status": "WAIT_WAVE25_FORMAL126_NATIVE_AB_AND_SAME_INODE", "required_formal": str(final_path),
                "actual_parent_wait": wait_ref, "attempt_exists": BASE_HOME.is_dir()}
    final_ref = P.pin(final_path)
    final = bound(final_ref)
    acceptance = P.exact(W25_ADOPT / "FORMAL_ACCEPTANCE.json", final["formal_receipt"])
    released = P.exact(W25_BOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    native = P.exact(W25_BOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    adopt_native = P.exact(W25_ADOPT / "NATIVE_TERMINAL_READBACK.json", acceptance["actual_native_terminal"])
    review = P.exact(W25_ADOPT / "INDEPENDENT_REVIEW.json", final["independent_review"])
    post_ref = final["post_wait"]
    post_path = Path(post_ref["path"])
    require(post_path.parent.parent == W25_ADOPT and post_path.name == "POST_WAIT.json", "WAVE25_WRONG_POST_OWNER")
    post = bound(post_ref)
    verification = P.exact(BASE_HOME / "VERIFICATION.json", native["production_verification"])
    lock = {key: released[key] for key in ("path", "device", "inode")}
    require(wait is not None and final["status"] == "WAVE25_FISCAL126_READBACK"
            and acceptance["status"] == "PASS_FISCAL_202004_202005_OFFICIAL"
            and all(item["scope"] == PRIOR for item in (final, acceptance, native, review, verification))
            and (acceptance["official_months"], acceptance["official_keys"]) == EXPECTED_BASE
            and acceptance["added"] == [PRIOR] and acceptance["repeat_added"] == 0
            and acceptance["original_journal_review"] == final["independent_review"]
            and final["native_wait"] == released["native_parent_wait"] == native["parent_actual_wait"] == wait_ref
            and native["release"] == final["same_inode_release"]
            and all(native[k] == adopt_native[k] for k in ("native", "release", "production_verification", "parent_actual_wait"))
            and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and released["acquired"] is released["closed"] is True
            and post["source"] == "ACTUAL_PARENT_WAIT" and post["role"] == "FORMAL_FISCAL_POST"
            and type(post["exit"]) is int and post["exit"] == 0
            and verification["keys"] == older.KEYS and verification["prespecified_samples"] == SAMPLES
            and verification["prespecified_differences"] == 0 and verification["strict_publication_PIT_verified"] is False
            and events == [final["formal_event"]], "WAVE25_REAL_FORMAL126_CHAIN_DRIFT")
    phases = {}
    for role in ("compute", "check"):
        info = native["native"][role]
        actual = P.exact(BASE_HOME / "run-001" / (role + ".exit.json"), info["wait"])
        require(actual["source"] == "OWN_SUBPROCESS_WAIT" and type(actual["exit_code"]) is int
                and actual["exit_code"] == info["exit_code"] == 0
                and actual["pid"] == info["pid"] and info["ppid"] == wait["pid"], "WAVE25_ACTUAL_AB_DRIFT:" + role)
        phases[role] = info["wait"]
    chronology = (native["native"]["compute"]["exited"], native["native"]["check"]["exited"],
                  wait["at"], released["acquired_at"], released["closed_at"], post["at"], final["at"])
    moments = list(map(datetime.fromisoformat, chronology))
    require(all(t.utcoffset() is not None for t in moments) and sorted(moments) == moments, "WAVE25_TERMINAL_CLOCK_DRIFT")
    ledger = verification["observed_approved_io"]["compute_ledger"]
    readback = [row for line in Path(ledger["path"]).read_bytes().splitlines()
                if (row := json.loads(line))["event"] == "PREPARED_RETURNED"]
    actual = {row["path"]: {key: row[key] for key in ("path", "bytes", "sha256")} for row in readback}
    require(P.pin(Path(ledger["path"])) == ledger and len(readback) == len(actual) == 709
            and actual == {row["path"]: row for row in source["A_metadata"]["frozen_members"]},
            "ACTUAL_WAVE25_LICENSED_INPUT_READ_LEDGER_DRIFT")
    return {"status": "WAVE25_REAL_FORMAL126_AB_AND_SAME_INODE_OBSERVED", "final": final_ref,
            "formal_event": final["formal_event"], "actual_parent_wait": wait_ref, "actual_AB": phases,
            "post_wait": post_ref, "same_inode_release": final["same_inode_release"],
            "same_inode": lock, "actual_709_prepared_reads": ledger}


def history(source):
    records = {}
    dated = {"202006": ("202004_202006", "202003_202006", 4826),
             "202007": ("202007_202009", "202007_202010", 4854)}
    annual_root = older.OLD_ORACLE
    for period, (slice_id, sample_id, old_keys) in dated.items():
        annual = annual_root / ("slice_" + slice_id) / "expected_candidate/READY.json"
        actual_exit = P.pin(annual_root / (slice_id + ".native.json"))
        annual_ref = P.pin(annual)
        old, closed = bound(annual_ref), bound(actual_exit)
        contract = source["per_month"][period]["independent"]
        row = old["monthly_rows"][period]
        old_rows = Path(row["expected_rows"]["path"])
        require(closed["exit"] == 0 and old["pid"] == closed["pid"] and period in old["physical_scope"]
                and old["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE"
                and old["original_table_opens"] == old["producer_result_opens"] == old["prepared_709_opens"] == 0
                and row["keys"] == contract["keys"] == 2916 and row["states"] == contract["states"]
                and row["expected_key_sha256"] == contract["expected_key_sha256"]
                and old_rows.parent == annual.parent and old_rows.stat().st_size == row["expected_rows"]["bytes"],
                "HISTORICAL_ANNUAL_EXPECTATION_METADATA_CHANGED:" + period)
        small = older.GOAL / "history2_remaining_201907_202512/runs" / sample_id / "calculation"
        compare_ref = P.pin(small / "COMPARISON_READY.json")
        old_a_ref = P.pin(small / "COMPUTE_COMMIT.json")
        old_b_ref = P.pin(small / "EXPECTED_READY.json")
        compare, old_a, old_b = map(bound, (compare_ref, old_a_ref, old_b_ref))
        view = compare["report"][period]
        require(compare["status"] == "CHECKED" and compare["effects"] is False
                and not compare["differences"] and view["rows"] == old_keys and view["samples"] == 48
                and len({row["source"] for row in view["states"]}) == 2
                and period in old_a["members"] and period in old_b["members"], "HISTORY2_SCOPE_METADATA_CHANGED:" + period)
        records[period] = {"annual_historical_original_exit": actual_exit, "annual_historical_candidate": annual_ref,
            "annual_historical_sample_rows": row["expected_rows"],
            "matches_adopted_sample_key_and_states": True,
            "canonical_annual_adopted_input": contract["ready"], "history2_A": old_a_ref,
            "history2_expected": old_b_ref, "history2_comparison": compare_ref,
            "history2_comparison_keys": old_keys, "history2_source_count": 2,
            "history2_samples": 48, "full_D111_can_reuse_history2": False}
    roots = (P.ADAPTER / "runs", P.LIVE / "attempts", P.FACTOR / "V1.2全量验收", HERE.parent, older.GOAL)
    owners = sorted({str(path) for root in roots for path in root.glob("*202006*202007*") if path.is_dir()})
    require(not owners, "REVIEW_FOUND_HISTORICAL_D111_OWNER:" + repr(owners))
    return {"per_month": records, "searched_direct_roots": list(map(str, roots)),
            "full_D111_existing_owners": owners, "historical_body_opens": 0}


def main():
    sys.addaudithook(guard)
    refs, accepted, totals, events = snapshot()
    task = queue(accepted)
    older_ref = P.pin(W25 / "FROZEN_PREFLIGHT.json")
    require(older_ref["sha256"] == OLD_RESULT_SHA, "W25_APPROVED_HANDOFF_METADATA_CHANGED")
    prior = bound(older_ref)
    anchor = bound(bound(prior["wave24_frozen_readback"])["frozen_anchor"])
    fn = older.native
    handoff, license_refs, frozen = FunctionType(fn.__code__, fn.__globals__ | {
        "SCOPE": SCOPE, "PERIODS": PERIODS, "KEYS": KEYS, "MONTH": MONTH})()
    native_args = frozen["native_preflight"]["argv"]
    native_task = task["native_task"]
    runner_prefix = [native_args[0], "-B", "-u", native_args[2]]
    command_tail = [SCOPE, *native_args[5:]]
    require(native_task["command"] == runner_prefix + ["compute", *command_tail, task["original_output"]]
            and native_task["check_command"] == runner_prefix + ["check", *command_tail]
            and native_task["timeout_seconds"] == 7200
            and frozen["A_metadata"]["monthly_cutoff_limit"] == MONTH[PERIODS[-1]][2],
            "D111_EXACT_ORIGINAL_COMPUTE_OR_CHECK_COMMAND_CHANGED")
    require(frozen["A_metadata"]["frozen_members"] == prior["A_metadata"]["frozen_members"]
            and len(frozen["A_metadata"]["frozen_members"]) == prior["w24_same_709_original_prepared_members"] == 709
            and all(len(row["keys_by_bucket"]) == 64 and sum(row["keys_by_bucket"].values()) == row["keys"]
                    for row in frozen["per_month"].values()), "D111_EXACT_MONTH_BUCKET_OR_SHARED_APPROVED_MEMBER_DRIFT")
    p = prior_proof(totals, events, frozen)
    old = history(frozen)
    cap = older.older.capacity(anchor["caps"])
    lock = older.older.check_inode(p.get("same_inode", anchor["shared_lock"]))
    require(refs == {name: P.pin(CONTROL / name) for name in BOOKS}
            and not (JOURNAL / "active.json").exists(), "SHARED_FORMAL_BOOKS_CHANGED_DURING_READ_RETRY")
    price77_follower = PRICE77 / "moderator_follow_batches"
    payload = {"status": "WAVE26_READ_ONLY_FROZEN_SCOPE_VERIFIED", "at": datetime.now(timezone.utc).isoformat(),
        "scope": SCOPE, "periods": PERIODS, "scope_keys": KEYS, "fixed_samples": SAMPLES,
        "observed_official": dict(zip(("months", "keys"), totals)),
        "after_future_exact_formal_acceptance": dict(zip(("months", "keys"), AFTER)),
        "formal_books": refs, "queue": task, "prior_actual": p, "history": old,
        "active_production_openers": lock, "capacity_at_preview": cap, "original_caps": anchor["caps"],
        "slot": {"status": "READ_ONLY_CANDIDATE_NO_SLOT_ISSUANCE", "prior_formal_and_native_custody_ready":
                 p["status"] == "WAVE25_REAL_FORMAL126_AB_AND_SAME_INODE_OBSERVED",
                 "needs_coordinator_current_queue_readback": True,
                 "known_price77_follower_watch_exists": (price77_follower / "watch.lock").is_file()},
        "original_2020_license": license_refs, "approved_shadow_compare": handoff, "wave25_frozen_metadata": older_ref,
        "strict_first_publication_or_project_receipt_verified": False, "current_vendor_subscription_verified": False,
        "issued": False, "production_started": False, "production_lock_opened": False, "formal_written": False,
        **frozen}
    print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    require(__debug__ and len(sys.argv) == 1, "READ_ONLY_NO_ARGUMENTS")
    main()
