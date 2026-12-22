"""Reopen the exact D111 successor and 2021 metadata, with the fiscal 132 gate still pending."""
from collections import Counter
from contextlib import closing, redirect_stdout
from datetime import datetime, time, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
import sys
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W28 = HERE.with_name("wave28_next_frozen_candidate")
PRECHECK, PRIOR_PIN = W28 / "preflight.py", W28 / "ACTUAL_PREFLIGHT.json"
PRECHECK_SHA = "a71b156546fa44312952a1f2859d6bcc50cc0fc2f1187a2cdc0356c39c724211"
PRIOR_SHA = "e96f5f746d93a7fd4df0e8c4bab0c177cadb82ef0d1b817ca34391d067625306"
CURRENT = (130, 50_102_712)
PREREQUISITE = (132, 50_920_974)
AFTER = (134, 51_782_490)
SCOPE = "fiscal162.202101.202102"
WRONG = "fiscal162.202012.202101"
PREVIOUS = "fiscal162.202010.202011"
FOLLOWING = "fiscal162.202103.202104"
MONTH = {
    "202101": (426060, "2021-01-29", "2021-02-01T21:00:01+00:00"),
    "202102": (435456, "2021-02-26", "2021-03-01T21:00:01+00:00"),
}
PERIODS, KEYS, SAMPLES = list(MONTH), sum(v[0] for v in MONTH.values()), 5832
ANNUAL_SHA = "9380b6a5dcac2a71594cb8f8522bf38ea7a6744d3657a5f337cf2bbcc5e9cd54"
ORIGINAL_YEAR_SHA = "53b0f16a9899da345072f6cd2b98fa1cd6d27861fd8c7790e7d1a66b3e7e1bdc"
OLD_YEAR_SHA = "db79b66aa0e377a59e5568a3010cadd46a2a6e174cd62f2545d96f14a81d34b3"
OWNER = "ef15112e0caeea2d957785bb8ccb360812dd4a0bdc6278a3a8776a03199fa918"
OLD_OWNER = "714bf4aced5a5c4dc1109605b6c7d004a24d82e7d99e8f4ff945d7460494783d"
FORMAL_2021_SHA = "3f95deb627a8eae434595a8079d6f7ce3bb07d8d88105de7b9b49271f57e47a5"


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def checked_import(path, digest):
    check(path.resolve() == path and sha256(path.read_bytes()).hexdigest() == digest, "WAVE28_ORIGINAL_SOURCE_DRIFT")
    spec = spec_from_file_location("_wave28_original_preflight_readonly", path)
    target = module_from_spec(spec)
    sys.modules[spec.name] = target
    spec.loader.exec_module(target)
    return target


F = checked_import(PRECHECK, PRECHECK_SHA)
P, W, bound = F.P, F.W, F.bound


def official():
    check(not (W.JOURNAL / "active.json").exists(), "FORMAL_WRITER_ACTIVE_READ_AGAIN")
    books = {name: P.pin(W.CONTROL / name) for name in W.BOOKS}
    progress, raw_index = (bound(books[W.BOOKS[i]]) for i in (0, 2))
    axis = progress["FISCAL162_formal_axis_current"]
    accepted = axis["accepted_periods"]
    formal_path = W28 / "adoption_candidate/FINAL_READBACK.json"
    board = W28 / "managed_candidate/attempt-001/controller_launch"
    by_name = {label: P.pin(path) if path.is_file() else {"path": str(path), "present": False} for label, path in {
        "stage": board.parent / "STAGING.json", "native_parent_launch": board / "LAUNCH.json",
        "native_parent_wait": board / "WAIT.json", "native_final_readback": board / "NATIVE_TERMINAL_READBACK.json",
        "same_inode_release": board / "SAME_INODE_RELEASE.json", "formal_final": formal_path}.items()}
    history = (W.CONTROL / W.BOOKS[1]).read_bytes().splitlines()
    matched = [row for line in history if (row := json.loads(line)).get("task_id") in {PREVIOUS, SCOPE, WRONG}]
    check((len(accepted), axis["accepted_keys"]) == CURRENT and (axis["planned_periods"], axis["planned_keys"]) == (192, 79_327_674)
          and "202012" in accepted and set(PERIODS + F.PERIODS).isdisjoint(accepted)
          and not formal_path.exists() and SCOPE not in raw_index["pairs"] and PREVIOUS not in raw_index["pairs"]
          and matched == [], "FORMAL_AXES_OR_WAVE28_PARENT_CHANGED_REFRESH_ACTUAL_GATE")
    check(books == {name: P.pin(W.CONTROL / name) for name in books}, "FORMAL_SNAPSHOT_CONCURRENT_CHANGE")
    return {"actual": CURRENT, "original_denominator": (192, 79_327_674), "requires_actual": PREREQUISITE,
            "if_subsequently_accepted": AFTER, "state": "WAIT_WAVE28_ACTUAL_NATIVE_RELEASE_AND_FORMAL132",
            "proofs": by_name, "books": books, "already_accepted_month_in_rejected_pair": "202012"}


def queue(previous):
    last = previous["queue"]
    change = bound(last["revision"])
    revision, original = (bound(change[k]) for k in ("config", "original_config"))
    changed = change["changed79"]
    modern = [x["id"] for x in revision["tasks"] if x["id"] in changed]
    older = [x["id"] for x in original["tasks"] if x["id"] in changed]
    all_ids = {x["id"] for x in revision["tasks"]} | {x["id"] for x in original["tasks"]}
    check(modern == older and len(set(modern)) == 79 and modern[48:51] == [PREVIOUS, SCOPE, FOLLOWING]
          and last["following"] == SCOPE and WRONG not in all_ids
          and changed[SCOPE] == {"old": OLD_OWNER, "new": OWNER}, "WRONG_CROSS_YEAR_QUEUE_OR_D111_OWNER")
    current, = [x for x in revision["tasks"] if x["id"] == SCOPE]
    dbpath = P.LIVE / "pipeline.sqlite3"
    with closing(sqlite3.connect(dbpath.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        rows = [dict(item) for item in db.execute("SELECT * FROM tasks WHERE id IN (?, ?, ?)", (SCOPE, PREVIOUS, WRONG))]
    by_id = {item["id"]: item for item in rows}
    row = by_id[SCOPE]
    check(set(by_id) == {SCOPE, PREVIOUS} and (row["identity"], row["state"], row["phase"]) == (OWNER, "pending", "compute")
          and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
          and all(row[k] is None for k in ("pid", "claim_token", "receipt", "result_identity")), "D111_PENDING_OWNER_CHANGED")
    output, = map(Path, current["outputs"])
    attempt = P.LIVE / "attempts" / SCOPE
    check(output == P.ADAPTER / "runs" / SCOPE and output.resolve() == output and not output.exists()
          and attempt.resolve() == attempt and not attempt.exists() and current["dependencies"] == []
          and (current["resume_policy"], current["max_attempts"], current["timeout_seconds"]) == ("fresh_only", 1, 7200),
          "D111_ORIGINAL_FRESH_OWNER_OUTPUT_OR_POLICY_CHANGED")
    refs = [P.pin(Path(x["path"])) for x in current["inputs"]]
    check(all(template.items() <= ref.items() for template, ref in zip(current["inputs"], refs, strict=True)),
          "D111_EXACT_QUEUE_METADATA_REFERENCE_DRIFT")
    prior = bound(previous["previous_frozen_baseline"])
    exact_all79 = prior["queue"]["prior_all79_metadata"]
    prior_exact, = [item for item in bound(exact_all79)["results"] if item["scope"] == SCOPE]
    check(prior_exact["keys"] == KEYS and prior_exact["ready"] == dict.fromkeys(PERIODS, refs[-1]),
          "PREVIOUS_EXACT_ALL79_METADATA_NOT_ALIGNED")
    return {"scope": SCOPE, "previous": PREVIOUS, "next": FOLLOWING, "ordinal": 50,
            "rejected_scope": WRONG, "rejected_scope_in_scheduler": False, "rejected_scope_in_either_queue": False,
            "old_and_revised_order_equal": True, "queue_revision": last["revision"], "current_config": change["config"],
            "original_config": change["original_config"], "scheduler_row": row, "native_task": current,
            "original_output": str(output), "original_attempt": str(attempt),
            "metadata_pins": refs, "prior_ALL79_exact_metadata": exact_all79}


def licenses(previous):
    refs = {key: value for key, value in previous["license_receipts"].items() if key != "original_2020_reference_acceptance"}
    check(all(P.pin(Path(value["path"])) == value for value in refs.values()), "ORIGINAL_LOCAL_LICENSE_CHANGED")
    local = Path(refs["local_vendor_purchase_handoff"]["path"]).read_text()
    d91 = bound(refs["D91_prepared_shape_receipt"])
    c119 = previous["B_metadata"]["approved_c119"]
    summary = bound(c119)
    current = P.pin(W.CONTROL / "C119财报独立预期2021年度中控限定验收_v1.json")
    actual = P.pin(W.CONTROL / "C119财报独立预期2021年固定月份实际计算放行_v1.json")
    accepted, issued = bound(current), bound(actual)
    check("已购买 Full History Bundle" in local and "停订后 30 日内" in local
          and d91["combined_parts"] == 177 and d91["combined_retained_rows"] == 874071
          and current["sha256"] == FORMAL_2021_SHA and current in summary["year_receipts"]
          and summary["old_202012_requires_C106_overlay"] is True and "202012" in summary["old_reserved_months"]
          and accepted["year"] == "2021"
          and issued["status"] == "ROOT_RELEASED_C118_EXPLICIT_YEAR_SLICE" and issued["effects"] is False
          and set(PERIODS) <= set(issued["periods"]) and issued["keys"] == 34_992
          and accepted["status"] == "ACCEPTED_YEAR_PRESPECIFIED_REAL_INDEPENDENT_EXPECTATIONS_ONLY"
          and all(accepted["months"][month]["keys"] == 2916 for month in PERIODS), "EXACT_2021_C119_OR_LOCAL_LICENSE_DRIFT")
    return refs | {"approved_c119_all_years": c119, "approved_c119_2021": current, "original_C119_2021_release": actual}


def actual_metadata(previous, found, licence):
    anchor = bound(bound(previous["approved_source_anchor"])["frozen_anchor"])
    original_inputs = previous["A_metadata"]["frozen_members"]
    # The previous approved annual metadata is read solely for the negative
    # probe, outside and before the independently tracked original 2021 replay.
    stale_ref = previous["B_metadata"]["annual_2020"]
    stale_content = bound(stale_ref)
    check(stale_ref["sha256"] == OLD_YEAR_SHA and "202011" in stale_content["months"] and "202012" not in stale_content["months"]
          and set(stale_content["months"]).isdisjoint(PERIODS), "UNEXPECTED_ANNUAL2020_NEGATIVE_FIXTURE")
    restricted = {Path(item["path"]) for item in original_inputs}
    audit, opened = P.input_guard(anchor, Path(anchor["prior_same_readset_trace"]["path"]))
    seen_annual = Counter()
    active = True

    def bounded_opens(event, args):
        if not active:
            return
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            check(path not in restricted and not path.name.endswith((".ndjson.gz", ".parquet")),
                  "NO_PREPARED_OR_NUMERIC_EXPECTATION_BODY:" + str(path))
            if path.parent == P.WRAPPER.parent and path.name.startswith("expected_"):
                seen_annual[path.name] += 1
        audit(event, args)

    sys.addaudithook(bounded_opens)
    sys.path.insert(0, str(P.WRAPPER.parent))
    import versioned

    context = versioned.install()
    ref, policy = versioned.original.config(P.POLICY, anchor["policy"]["sha256"], execution=True)
    shim, _, runtime, plans, _, handle = context(policy, PERIODS, execution=True)
    calculation = handle["calculation_plan"]
    ready = handle["independent_ready"]
    oracle_ref = found["metadata_pins"][-1]
    oracle = bound(oracle_ref)
    prior_ref = oracle["original_ready"]
    prior = bound(prior_ref)
    releases = bound(licence["approved_c119_2021"])["months"]
    check(oracle_ref["sha256"] == ANNUAL_SHA and Path(oracle_ref["path"]).name == "expected_2021.json"
          and oracle["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and oracle["effects"] is False
          and prior_ref["sha256"] == ORIGINAL_YEAR_SHA and ready == dict.fromkeys(PERIODS, oracle_ref),
          "ORIGINAL_2021_ONLY_NO_STALE_ANNUAL2020_ALLOWED")
    check(calculation["prepared"] == original_inputs and len(restricted) == 709
          and sum(row["bytes"] for row in original_inputs) == calculation["read_once_prepared_bytes"] == 350760923
          and calculation["inputs"] == anchor["metadata_inputs"] and calculation["month_keys"] == KEYS
          and calculation["independent_answer_body_reads"] == 0 and handle["effects"] is False,
          "D111_2021_RANGE_DRIFT_OR_NONZERO_BODY_READ")
    for item in original_inputs:
        path = Path(item["path"])
        check(path.resolve() == path and path.is_relative_to(P.ROOT) and path.stat().st_size == item["bytes"],
              "APPROVED_PREPARED_FRAME_METADATA_DRIFT:" + path.name)
    source_ref = runtime.provider.pins["D89_sources"]
    cards = bound(source_ref)["all_162_individual_rows"]
    sample_axis = bound(calculation["inputs"]["sample_schedule"])
    grid = bound(runtime.plan["qualification_grid"])
    source_ids = {row["source_id"] for row in cards}
    check(len(source_ids) == len(cards) == len(sample_axis["source_ids"]) == 162
          and source_ids == set(sample_axis["source_ids"]) and cards == runtime.plan["operator_cards"]
          and all(runtime.stack.d51.base.UNITS[key]["components"] == ["raw_exact"] for key in source_ids)
          and grid["strict_PIT"] is False and grid["actual_source_publication"] is None,
          "D89_RAW_ONLY_OR_REAL_PUBLICATION_BOUNDARY_DRIFT")
    results = {}
    for period, (keys, source_day, cutoff) in MONTH.items():
        member, sample, earlier = calculation["months"][period], oracle["months"][period], prior["months"][period]
        date_local = datetime.fromisoformat(cutoff).astimezone(ZoneInfo("America/New_York"))
        roster = member["targets"]
        bucket = Counter(int(security.split(":")[1]) % 64 for security in roster)
        body = sample["expected_rows"]
        path = Path(body["path"])
        check(member["total_keys"] == keys == len(roster) * 162
              and len(set(roster)) == len(roster) == member["eligible_natives"] and len(bucket) == 64
              and len(set(member["sample_natives"])) == 18 and set(plans[period]["sources"]) == source_ids
              and date_local.time() == time(16, 0, 1) and member["source_observation_day"] == source_day
              and member["next_session_date"] == date_local.date().isoformat()
              and member["decision_at"] == sample["decision_at"] == earlier["decision_at"] == cutoff
              and sample["expected_key_sha256"] == earlier["expected_key_sha256"] == member["sample_key_sha256"]
              == shim.sample_digest(runtime, plans[period])
              and (sample["keys"], sample["source_count"], sample["native_count"]) == (2916, 162, 18)
              and sum(sample["states"].values()) == releases[period]["keys"] == 2916
              and path.name == period + ".ndjson.gz" and path.resolve() == path
              and path.is_relative_to(P.ROOT) and path.stat().st_size == body["bytes"],
              "D111_C119_FROZEN_MONTH_KEY_CLOCK_OR_PERMANENT_ID_DRIFT:" + period)
        results[period] = dict(keys=keys, permanent_securities=len(roster), modeled_cutoff=cutoff, source_observation_day=source_day,
            keys_by_bucket={f"{i:02}": count * 162 for i, count in sorted(bucket.items())}, full_key_sha256=member["key_sha256"],
            original_2021_ready=prior_ref, exact_versioned_2021_ready=oracle_ref, expected_rows_source_pin=body,
            expected_fixed_key_sha256=sample["expected_key_sha256"], sample_axes=[18, 162], states=sample["states"],
            unknown_outside_axis=member["unknown_outside_required_axis"],
            included_transition_uncertain=member["included_transition_uncertain"])
    stale = {"status": "VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2", "effects": False, "months": {
        month: {"original_ready": prior_ref, "ready": stale_ref} for month in PERIODS}}

    def read_or_2020_reject(item):
        if item == prior_ref:
            return prior
        check(item == stale_ref, "UNEXPECTED_STALE_NEGATIVE_INPUT")
        return stale_content

    try:
        versioned.replace_ready(stale, PERIODS, {"independent_ready": dict.fromkeys(PERIODS, prior_ref)}, read_or_2020_reject)
    except KeyError as issue:
        check(issue.args == ("202101",), "STALE_YEAR_REJECTED_FOR_WRONG_MONTH")
    else:
        raise ValueError("STALE_2020_MAPPED_TO_2021")
    command = [str(P.WRAPPER), "preflight", SCOPE, str(P.POLICY), ref["sha256"]]
    buffer = StringIO()
    original_args = sys.argv[:]
    try:
        sys.argv = command
        with redirect_stdout(buffer):
            versioned.original.main()
    finally:
        sys.argv = original_args
        active = False
    result = json.loads(buffer.getvalue())
    prefix, args = [sys.executable, "-B", "-u", str(P.WRAPPER)], command[2:]
    task = found["native_task"]
    check(task["command"] == prefix + ["compute", *args, found["original_output"]]
          and task["check_command"] == prefix + ["check", *args]
          and result == {"scope": SCOPE, "periods": PERIODS, "keys": KEYS, "ready": ready,
                         "prepared_bytes": 350760923, "numeric_body_opens": 0, "effects": False}
          and not seen_annual["expected_2020.json"] and seen_annual["expected_2021.json"] > 0,
          "ORIGINAL_D111_CLI_PREPARED_READ_OR_ANNUAL_ORACLE_DRIFT")
    return dict(A_metadata={"D111_code": handle["factory_d111_code"], "D111_entry": handle["frozen_d111_entry"],
        "D89_card_register": source_ref, "frozen_members": original_inputs, "frozen_member_count": len(restricted),
        "bytes": 350760923, "source_body_reads": 0, "original_manifest": calculation["inputs"],
        "max_pruning_cutoff": calculation["max_pruning_cutoff"], "same_original_manifest_as_wave28": True},
        B_metadata={"annual_2021": oracle_ref, "original_ready_2021": prior_ref, "approved_c119": licence["approved_c119_2021"],
          "seen_versioned_annual_by_name": dict(seen_annual), "stale_year_negative": {"original_mapper_refused": "202101", "used_actual_old_2020_metadata_as_negative_only": stale_ref},
          "answer_body_opens": 0, "full_key_independent_arithmetic": False},
        per_month=results, native_preflight={"argv": [sys.executable, "-B", *command], "exit": 0,
                                               "stdout": result, "audited_open_counts": dict(opened)})


def main():
    sys.addaudithook(P.guard)
    previous = bound({"path": str(PRIOR_PIN), "bytes": PRIOR_PIN.stat().st_size, "sha256": PRIOR_SHA})
    found = queue(previous)
    start = official()
    licence = licenses(previous)
    metadata = actual_metadata(previous, found, licence)
    end = official()
    check(end["books"] == start["books"], "PRODUCTION_BASELINE_CHANGED_DURING_NATIVE_READ")
    print(json.dumps({"status": "WAVE29_NATIVE_METADATA_PREFLIGHT_PASSED_OFFICIAL132_STILL_PENDING",
        "observed_at": datetime.now(timezone.utc).isoformat(), "scope": SCOPE, "keys": KEYS,
        "fixed_samples": SAMPLES, "official": end, "queue": found, "license_receipts": licence,
        "production_started": False, "production_lock_opened": False, "authority_issued": False, "formal_written": False,
        "network_attempted": False, **metadata}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
