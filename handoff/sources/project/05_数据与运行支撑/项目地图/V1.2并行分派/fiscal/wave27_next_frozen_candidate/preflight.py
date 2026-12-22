"""Only read the frozen D111 202008/09 scopes and actual completed predecessors."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
from pathlib import Path
import sys
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W26 = HERE.with_name("wave26_next_frozen_candidate")
SOURCE = W26 / "preflight.py"
SOURCE_SHA = "b6b553786917dcd080fdd99533372dc5c94be84e9bd651798676b069d7c19718"

assert sha256(SOURCE.read_bytes()).hexdigest() == SOURCE_SHA
spec = spec_from_file_location("_original_fiscal_wave26_read_only_contract", SOURCE)
W = module_from_spec(spec)
spec.loader.exec_module(W)
P, require, bound = W.P, W.require, W.bound

SCOPE, PREREQUISITE, AFTER = "fiscal162.202008.202009", W.SCOPE, "fiscal162.202010.202011"
PERIODS = ["202008", "202009"]
MONTH = {"202008": (395928, "2020-08-31", "2020-09-01T20:00:01+00:00"),
         "202009": (401112, "2020-09-30", "2020-10-01T20:00:01+00:00")}
KEYS, SAMPLES = 797040, 5832
BASE = (128, 49305672)
OWNER = "f70c9c0b1640603a6e3e994a12a2f6470e2ffc24e75cfa04e9cc42318f785b5e"
OLD_OWNER = "a4f364a5eb1b811c1f7cd97e3296f5be1e102a664ef2b066ad42d76b4bec945a"
W26_FROZEN_SHA = "71a9ef6e5d31282872c8dc331d1440125f1f1eea22bdab34d389863957186ba4"
MONTHLY = P.LANES / "monthly/daily_month_next_after_wave26_board_recovery"
CROSS = P.LANES / "cross26/wave17_2017_00_after_daily_month_candidate/managed_first_segment_candidate"
TECH = P.LANES / "technical/paired_2010_188808_2011_198252_candidate"


def exact_queue(accepted):
    source = inspect.getsource(W.older.original_queue)
    for before, after in (("order[44:47]", "order[46:49]"), ("order[:45]", "order[:47]"),
                          ('"zero_based_index": 45', '"zero_based_index": 47'), ('"queue_ordinal": 46', '"queue_ordinal": 48')):
        require(source.count(before) == 1, "ORIGINAL_D111_QUEUE_CONTRACT_DRIFT")
        source = source.replace(before, after)
    ns = vars(W.older) | {"SCOPE": SCOPE, "PRIOR": PREREQUISITE, "NEXT": AFTER, "ID": OWNER, "OLD_ID": OLD_OWNER,
                         "PERIODS": PERIODS, "KEYS": KEYS}
    exec(compile(source, str(W.OLD_CODE), "exec"), ns)
    return ns["original_queue"](accepted)


def snapshot():
    require(not (W.JOURNAL / "active.json").exists(), "SHARED_FORMAL_JOURNAL_BUSY_METADATA_ONLY")
    books = {n: P.pin(W.CONTROL / n) for n in W.BOOKS}
    axis = bound(books[W.BOOKS[0]])["FISCAL162_formal_axis_current"]
    accepted = set(axis["accepted_periods"])
    index = bound(books[W.BOOKS[2]])
    events = [r for line in (W.CONTROL / W.BOOKS[1]).read_bytes().splitlines()
              if (r := json.loads(line)).get("task_id") in (PREREQUISITE, SCOPE)]
    require((len(accepted), axis["accepted_keys"]) == BASE and len(axis["accepted_periods"]) == len(accepted)
            and set(W.PERIODS) <= accepted and not set(PERIODS) & accepted
            and PREREQUISITE in index["pairs"] and SCOPE not in index["pairs"], "ACTUAL_128_OR_NEXT_FROZEN_PAIR_DRIFT")
    return books, accepted, events


def fiscal128(events):
    board = W26 / "attempt-001/controller_launch"
    adopt = W26 / "adoption_candidate"
    final = P.pin(adopt / "FINAL_READBACK.json")
    latest = bound(final)
    formal = P.exact(adopt / "FORMAL_ACCEPTANCE.json", latest["formal_receipt"])
    parent = P.exact(board / "WAIT.json", latest["native_wait"])
    native = P.exact(board / "NATIVE_TERMINAL_READBACK.json", latest["native_readback"])
    release = P.exact(board / "SAME_INODE_RELEASE.json", latest["same_inode_release"])
    independent = P.exact(adopt / "INDEPENDENT_REVIEW.json", latest["independent_review"])
    post = bound(latest["post_wait"])
    lock = {k: release[k] for k in ("path", "device", "inode")}
    require(latest["status"] == "WAVE26_FISCAL128_READBACK"
            and formal["status"] == "PASS_FISCAL_202006_202007_OFFICIAL"
            and all(d["scope"] == PREREQUISITE for d in (latest, formal, native, parent, post, independent))
            and (formal["official_months"], formal["official_keys"]) == BASE and formal["repeat_added"] == 0
            and (formal["keys_this_pair"], formal["samples_this_pair"]) == (W.KEYS, W.SAMPLES)
            and parent["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
            and type(parent["native_exit"]) is type(post["exit"]) is int
            and parent["native_exit"] == post["exit"] == native["parent_exit_code"] == 0
            and native["published_under_same_inode"] == lock and native["release"] == latest["same_inode_release"]
            and release["native_parent_wait"] == native["parent_actual_wait"] == latest["native_wait"]
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and release["acquired"] is release["closed"] is True
            and formal["strict_publication_pit_verified"] is False
            and events == [latest["formal_event"]], "EXACT_REAL_WAVE26_FORMAL128_AND_NATIVE_CUSTODY")
    native_waits = {}
    for role, phase in native["native"].items():
        actual = P.exact(W26 / "attempt-001/run-001" / (role + ".exit.json"), phase["wait"])
        require(actual["source"] == "OWN_SUBPROCESS_WAIT" and actual["pid"] == phase["pid"]
                and type(actual["exit_code"]) is int and actual["exit_code"] == phase["exit_code"] == 0
                and phase["ppid"] == parent["pid"], "EXACT_WAVE26_A_B_WORKER")
        native_waits[role] = phase["wait"]
    require(set(native_waits) == {"compute", "check"}, "ACTUAL_WAVE26_ORIGINAL_A_AND_B_REQUIRED")
    return {"final": final, "official": latest["formal_receipt"], "independent_review": latest["independent_review"],
            "parent": latest["native_wait"], "a_b": native_waits, "formal_parent": latest["post_wait"],
            "release": latest["same_inode_release"], "lock": lock}


def priorities(fiscal):
    follower = P.pin(MONTHLY / "follow_candidate/moderator_follow/FINAL_READBACK.json")
    pair = bound(follower)
    final = P.exact(MONTHLY / "adoption_candidate/FINAL_READBACK.json", pair["original_formal"])
    parent = bound(pair["original_native_wait"])
    rel = bound(pair["same_inode_release"])
    require(pair["status"] == "PASSED_ORIGINAL_DAY01_MONTH31_NATIVE_AND_JOINT_FORMAL"
            and pair["scope"] == final["scope"] == ["other39-daily6.01.2024", "month61.31.2018"]
            and final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["repeat_added"] == 0
            and pair["original_native_wait"] == final["native_wait"] == rel["parent_actual_wait"]
            and pair["original_result"] == final["native_result"] == rel["pair_result"]
            and pair["same_inode_release"] == final["same_inode_release"] and final["fiscal_final"] == fiscal["final"]
            and (pair["key_total"], pair["fixed_samples"]) == (96573, 1536)
            and parent["source"] == "ACTUAL_PARENT_WAIT" and type(parent["native_exit"]) is int and parent["native_exit"] == 0
            and rel["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and rel["acquired"] is rel["closed"] is True
            and {k: rel[k] for k in ("path", "device", "inode")} == fiscal["lock"],
            "EXACT_RECOVERED_ORIGINAL_DAY01_MONTH31_FORMAL_AND_INODE")
    cross_terminal = CROSS / "attempt-001/NATIVE_TERMINAL_READBACK.json"
    cross_release = CROSS / "attempt-001/SAME_INODE_RELEASE.json"
    tech_owner = TECH / "attempt-001/RUN"
    def existing(path):
        return P.pin(path) if path.is_file() else None
    return {"adopted_daily_monthly": follower, "daily_monthly_release": pair["same_inode_release"],
            "current_priority": ["cross26.00.2017.segment.000_008", "tech265.8.2010.188808 + tech265.44.2011.198252", SCOPE],
            "cross26": {"required_actual_native_terminal": str(cross_terminal), "observed_native_terminal": existing(cross_terminal),
                        "required_same_inode_release": str(cross_release), "observed_release": existing(cross_release)},
            "tech265": {"required_actual_pair": str(tech_owner / "PAIR_RESULT.json"), "observed_pair": existing(tech_owner / "PAIR_RESULT.json"),
                        "required_same_inode_release": str(tech_owner / "SAME_INODE_RELEASE.json"),
                        "observed_release": existing(tech_owner / "SAME_INODE_RELEASE.json")},
            "dispatch_condition": "Waiting for coordinator review of the exact Cross26 parent/A/B and paired Tech265 real terminals and closed inode."}


def original_native(queue):
    evidence = P.pin(W26 / "FROZEN_PREFLIGHT.json")
    require(evidence["sha256"] == W26_FROZEN_SHA, "CURRENT_FROZEN_709_BASELINE_SEAL")
    frozen = bound(evidence)
    fn = W.older.native
    ref, license_, raw = FunctionType(fn.__code__, fn.__globals__ | {"SCOPE": SCOPE, "PERIODS": PERIODS,
                                                   "KEYS": KEYS, "MONTH": MONTH})()
    require(raw["A_metadata"]["frozen_members"] == frozen["A_metadata"]["frozen_members"]
            and raw["B_metadata"] == frozen["B_metadata"] and raw["A_metadata"]["source_body_reads"] == 0
            and raw["B_metadata"]["oracle_body_reads"] == 0 and raw["A_metadata"]["monthly_cutoff_limit"] == MONTH[PERIODS[-1]][2],
            "EXACT_709_LOCAL_LICENSE_AND_2020_ANNUAL_SAMPLE_BINDING")
    argv = raw["native_preflight"]["argv"]
    cmd_prefix, tail = [argv[0], "-B", "-u", argv[2]], [SCOPE, *argv[5:]]
    require(queue["native_task"]["command"] == cmd_prefix + ["compute", *tail, queue["original_output"]]
            and queue["native_task"]["check_command"] == cmd_prefix + ["check", *tail]
            and queue["native_task"]["timeout_seconds"] == 7200, "ORIGINAL_LIVE_A_AND_B_ENTRY_ARGS")
    return {"wave26_frozen_baseline": evidence, "older_licensed_anchor": ref, "license_receipts": license_, **raw}


def prior_history(frozen):
    goal = W.older.GOAL
    oracle_root = W.older.OLD_ORACLE
    physical = oracle_root / "slice_202007_202009/expected_candidate/READY.json"
    terminal, ref = P.pin(oracle_root / "202007_202009.native.json"), P.pin(physical)
    old, wait = bound(ref), bound(terminal)
    other = goal / "history2_remaining_201907_202512/runs/202007_202010/calculation"
    a, b, compare = ["COMPUTE_COMMIT.json", "EXPECTED_READY.json", "COMPARISON_READY.json"]
    chain = {k: P.pin(other / k) for k in (a, b, compare)}
    checked = bound(chain[compare])
    require(wait["exit"] == 0 and old["pid"] == wait["pid"]
            and old["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE"
            and old["original_table_opens"] == old["producer_result_opens"] == old["prepared_709_opens"] == 0
            and checked["status"] == "CHECKED" and not checked["differences"] and checked["effects"] is False,
            "EXACT_OLDER_ORACLE_AND_HISTORY2_METADATA")
    months = {}
    for month, historical_size in (("202008", 4888), ("202009", 4952)):
        existing = old["monthly_rows"][month]
        sample = frozen["per_month"][month]["independent"]
        history = checked["report"][month]
        old_body = Path(existing["expected_rows"]["path"])
        require(month in old["physical_scope"] and existing["expected_key_sha256"] == sample["expected_key_sha256"]
                and existing["keys"] == sample["keys"] == 2916 and existing["states"] == sample["states"]
                and old_body.parent == physical.parent and old_body.stat().st_size == existing["expected_rows"]["bytes"]
                and month in bound(chain[a])["members"] and month in bound(chain[b])["members"]
                and (history["rows"], history["samples"], len({r["source"] for r in history["states"]})) == (historical_size, 48, 2),
                "OLDER_REFERENCE_OR_SCOPE_NOT_SAME:" + month)
        months[month] = {"older_annual_expected_rows_pin_stat_only": existing["expected_rows"], "same_annual_key_and_states": True,
                         "history2_two_source_keys": historical_size, "history2_prespecified_cases": 48}
    roots = [P.ADAPTER / "runs", P.LIVE / "attempts", P.FACTOR / "V1.2全量验收", HERE.parent, goal]
    found = sorted({str(item) for root in roots for item in root.glob("*202008*202009*") if item.is_dir()})
    require(not found, "UNEXPECTED_OR_ALREADY_EXISTING_D111_PAIR_OWNER:" + repr(found))
    return {"old_annual_B": ref, "old_annual_B_wait": terminal, "history2_compare": chain, "months": months,
            "D111_search_roots": [str(x) for x in roots], "found_same_scope_owners": found,
            "safe_resumable_D111_checkpoint_found": False}


def main():
    sys.addaudithook(W.guard)
    refs, accepted, events = snapshot()
    queue = exact_queue(accepted)
    fiscal = fiscal128(events)
    chain = priorities(fiscal)
    native = original_native(queue)
    history = prior_history(native)
    require(all(P.pin(W.CONTROL / name) == ref for name, ref in refs.items())
            and not (W.JOURNAL / "active.json").exists(), "FORMAL_SNAPSHOT_MOVED_RETRY")
    print(json.dumps({"status": "FROZEN_SCOPE_METADATA_VERIFIED_WAIT_UNTIL_ORIGINAL_PRIORITY_RELEASES",
        "scope": SCOPE, "periods": PERIODS, "keys": KEYS, "fixed_samples": SAMPLES,
        "observed_official": BASE, "projected_after_formal": [130, BASE[1] + KEYS],
        "formal_books": refs, "queue": queue, "actual_fiscal128": fiscal, "priority": chain, "history": history,
        **native, "strict_publication_or_project_receipt_verified": False, "current_vendor_subscription_verified": False,
        "production_started": False, "production_lock_opened": False, "formal_written": False}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
