"""Original fiscal collector adapter for the two adopted evidence formats."""
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path

import fiscal201708_mixed as august

APR = "fiscal162.201704.201705"
AUG = august.TASK
APR_MONTHS = ("201704", "201705")
APR_KEYS = 754596
APR_ROUTE = "ORIGINAL_NATIVE_COMPUTE_PLUS_ISOLATED_NATIVE_CHECK"
APR_CANDIDATE_SHA = "2864afbc89f822a385333c729bcfc33f9ccc944e292b95ad5b1741c0bd33c6c3"
APR_RUN = ("05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/wave6")
need = august.need


def path_of(target, ref):
    p = Path(ref["path"])
    need(p.is_absolute() and p.resolve() == p and target.pin(p) == ref, "RECOVERY_SOURCE_PIN_DRIFT")
    return p


def read_ref(target, ref):
    return json.loads(path_of(target, ref).read_bytes())


def time_of(record):
    return datetime.fromisoformat(record["at"])


def fiscal_scope(record, task, periods, keys, base):
    need(record["task_id"] == task and record["identity"] == base["nodes"][task]["identity"]
         and record["result_origin"] == "STANDALONE_MIXED_RECOVERY" and record["sqlite_result_identity"] is None
         and tuple(record["months"]) == periods and record["structure_keys"] == keys
         and record["prespecified_numeric_cases"] == len(periods) * 2916
         and record["all_keys_independent_arithmetic"] is record["effects"] is False,
         "STANDALONE_RECORD_SCOPE_OR_IDENTITY")
    need(sum(m["keys"] for m in record["months"].values()) == keys, "STANDALONE_MONTH_KEY_TOTAL")
    for p, m in record["months"].items():
        calendar = base["months"][p]
        need(m["keys"] == calendar["total_keys"] and m["decision_at"] == calendar["decision_at"]
             and m["prespecified_numeric_cases"] == 2916
             and sum(m["state_counts"].values()) == m["keys"], "STANDALONE_FROZEN_MONTH_CENSUS")


def recovery_digest(target, base, proof):
    body = {k: v for k, v in proof.items() if k != "independent_recovery_identity"}
    need(target.L.sha(base["core"].encoded(body)) == proof["independent_recovery_identity"],
         "STANDALONE_RECOVERY_IDENTITY_DRIFT")


def independent_months(actual, expected):
    need(tuple(actual) == tuple(expected), "STANDALONE_INDEPENDENT_MONTHS")
    for p, report in actual.items():
        want = expected[p]
        need(report["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES"
             and report["period"] == p and report["keys"] == want["keys"]
             and report["sources"] == 162 and report["keys"] == 162 * report["natives"]
             and report["states"] == want["state_counts"]
             and report["independent_cases"] == want["prespecified_numeric_cases"] == 2916
             and report["difference_count"] == 0
             and report["strictPIT"] is report["all_keys_independent_arithmetic"] is report["effects"] is False,
             "STANDALONE_INDEPENDENT_ARITHMETIC_OR_STRUCTURE")


def expected_control(target, policy_ref, proof_expected, periods, body_name, calendar):
    policy = read_ref(target, policy_ref)
    mapping = read_ref(target, policy["adapter_controls"]["author_rule_v2_expectations"])
    need(mapping["status"] == "VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2" and mapping["effects"] is False,
         "STANDALONE_EXPECTATION_MAP")
    need(tuple(proof_expected) == periods, "STANDALONE_EXPECTED_PERIOD_SCOPE")
    for p, spec in proof_expected.items():
        need(mapping["months"][p]["ready"] == spec["ready"], "STANDALONE_V2_EXPECTATION_IDENTITY")
        binding = read_ref(target, spec["ready"])
        want = binding["months"][p]
        need(binding["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and binding["effects"] is False
             and want["expected_rows"] == spec[body_name]
             and want["decision_at"] == calendar[p]["decision_at"]
             and (want["keys"], want["source_count"], want["native_count"]) == (2916, 162, 18),
             "STANDALONE_EXPECTATION_SCOPE")
    return policy


def verify_apr_native_check(target, base, recovery, binding, report, home):
    native = recovery["native_check"]
    need(Path(native["launch"]["path"]) == home / "CHECK_LAUNCH.json"
         and Path(native["exit"]["path"]) == home / "CHECK_EXIT.json", "APR_CHECK_PATHS")
    launch = read_ref(target, native["launch"])
    terminal = read_ref(target, native["exit"])
    launch_code = path_of(target, binding["launcher_code"])
    need(launch_code == home / "recheck.py", "APR_APPROVED_COMPARISON_PROGRAM")
    expected_argv = [base["nodes"][APR]["task"]["command"][0], "-B", "-u",
                     str(launch_code), "adapter", recovery["input_binding"]["sha256"]]
    argv_hash = base["core"].digest(expected_argv)
    need(launch["task_id"] == APR and launch["argv"] == expected_argv
         and argv_hash == launch["argv_sha256"] == terminal["argv_sha256"]
         and launch["task_identity"] == base["core"].digest({
             "isolated_comparison_binding": recovery["input_binding"], "original": base["nodes"][APR]["identity"]
         }), "APR_CHECK_BOUND_COMMAND")
    need(terminal["schema_version"] == 2 and terminal["phase"] == "check"
         and terminal["mode"] == "isolated_read_only" and terminal["reason"] is None
         and terminal["source"] == "OWN_SUBPROCESS_WAIT_AND_PINNED_ADAPTER_COMPLETION"
         and type(terminal["native_exit"]) is type(terminal["supervisor_exit"]) is int
         and terminal["native_exit"] == terminal["supervisor_exit"] == 0
         and terminal["sqlite_written"] is False
         and time_of(launch) <= time_of(report) <= time_of(terminal),
         "APR_CHECK_ACTUAL_WAIT_AND_REPORT_ORDER")
    refs = terminal["proofs"]
    names = ("worker_launched", "adapter_launched", "worker_completed")
    directory = home / "comparison_state/attempts" / APR / "check-001"
    need(refs == native["proofs"] and set(refs) == set(names), "APR_CHECK_NATIVE_MARKER_SET")
    for n in names:
        need(Path(refs[n]["path"]) == directory / f"{n}.json", "APR_CHECK_NATIVE_MARKER_PATH")
    worker, adapter, completed = (read_ref(target, refs[n]) for n in names)
    need(all(worker[k] == adapter[k] == completed[k] for k in
             ("claim_token", "pid", "pgid", "start_identity", "argv_sha256")),
         "APR_NATIVE_WORKER_CHAIN")
    need(worker["claim_token"] == launch["claim_token"] == terminal["claim_token"]
         and worker["argv_sha256"] == argv_hash
         and worker["pid"] == worker["pgid"] == launch["worker_pid"] == terminal["supervisor_pid"]
         and terminal["supervisor_pid"] == terminal["supervisor_pgid"]
         and launch["worker_start_identity"] == [worker["pgid"], worker["start_identity"]]
         and worker["start_identity"] == terminal["supervisor_start_identity"]
         and completed["native_exit"] == 0
         and adapter["adapter_pid"] == completed["adapter_pid"] == report["pid"] == native["adapter_pid"]
         and terminal["pid"] == terminal["adapter_pid"] == native["adapter_pid"]
         and adapter["adapter_start_identity"] == terminal["adapter_start_identity"],
         "APR_NATIVE_CHECK_PROCESS_IDENTITY")


def april_candidate(target, base):
    home = target.v1.evidence.CTL.parents[2] / APR_RUN
    candidate = home / "CANDIDATE_RECORD.json"
    need(target.pin(candidate)["sha256"] == APR_CANDIDATE_SHA, "APR_CANDIDATE_SHA_DRIFT")
    record = json.loads(candidate.read_bytes())
    fiscal_scope(record, APR, APR_MONTHS, APR_KEYS, base)
    r = record["recovery"]
    recovery_digest(target, base, r)
    need(r["kind"] == "standalone_original_native_compute_with_isolated_native_check"
         and r["source_task_state_at_readback"] == "checking" and r["original_sqlite_result_identity"] is None
         and r["old_original_check_exit"] is None and r["old_original_check_exit_observed"] is False,
         "APR_HISTORICAL_UNKNOWN_CHECK_PRESERVED")
    node = base["nodes"][APR]
    original = node["task"]["command"]
    body = read_ref(target, r["producer_result"])
    ready = read_ref(target, r["producer_ready"])
    attempt = read_ref(target, r["producer_attempt"])
    out = Path(node["task"]["outputs"][0])
    need(Path(r["producer_result"]["path"]) == out / "result.json"
         and Path(r["producer_ready"]["path"]) == out / "RESULT_READY.json"
         and Path(r["producer_attempt"]["path"]) == out / "attempt.json",
         "APR_ORIGINAL_CANONICAL_OUTPUT")
    terminal, native = target.v1.evidence.native(base["root"], APR, {"compute_attempts": 1}, "compute",
                                                  original, base["core"])
    need(native == r["original_calculation"] and attempt["pid"] == terminal["pid"] and attempt["origin"] == "REAL"
         and attempt["plan"] == attempt["release"] == ready["policy"]
         and (ready["policy"]["path"], ready["policy"]["sha256"]) == tuple(original[6:8])
         and ready["native_scope"] == APR and ready["result"] == r["producer_result"]
         and ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK"
         and ready["effects"] is body["effects"] is False
         and (body["keys"], body["prepared_objects"], body["prepared_bytes"]) == (APR_KEYS, 709, 350760923),
         "APR_ORIGINAL_NATIVE_COMPUTE_AND_PRODUCT")
    payloads, months = target.v1.evidence.verify_outputs(out, ready, body, APR_MONTHS, base["months"])
    need(months == record["months"] and len(payloads) == 896
         and list(payloads.values()) == r["payload_pins"], "APR_ORIGINAL_PRODUCTION_PAYLOAD_CLOSURE")
    commits = [ref for m in ready["commits"].values() for ref in m["commits"].values()]
    need(commits == r["commit_pins"] and len(commits) == 128, "APR_ORIGINAL_COMMIT_CLOSURE")
    policy = expected_control(target, ready["policy"], r["expected"], APR_MONTHS, "expected_rows", base["months"])
    need(policy["adapter_controls"]["fiscal_comparator"] == r["comparator"], "APR_FROZEN_COMPARATOR")
    binding = read_ref(target, r["input_binding"])
    report = read_ref(target, r["independent_check"])
    need(Path(r["input_binding"]["path"]) == home / "BINDING.json"
         and Path(r["independent_check"]["path"]) == home / "independent_comparison.json"
         and report["status"] == "PASS_ISOLATED_READONLY_D115_RECHECK"
         and report["task_id"] == binding["scope"] == APR and report["binding"] == r["input_binding"]
         and binding["original_scope_identity"] == record["identity"]
         and binding["old_ready"] == report["producer_ready"] == r["producer_ready"]
         and binding["old_result"] == report["producer_result"] == r["producer_result"]
         and binding["old_compute"] == native and report["original_stored_compute_exit"] == native["exit"]
         and binding["expected"] == r["expected"]
         and report["comparator"] == r["comparator"]
         and report["checked_unique_parquet"] == 896 and report["checked_unique_oracle_payloads"] == 2
         and report["prepared_objects_read"] == report["production_calculations"] == 0
         and report["prior_check_exit"] is None and report["formal_posted"] is False,
         "APR_INDEPENDENT_REPORT_BINDS_ORIGINAL_PRODUCTION")
    verify_apr_native_check(target, base, r, binding, report, home)
    independent_months(report["months"], record["months"])
    return record


def verify_august(target, base, record):
    periods = ("201708", "201709")
    fiscal_scope(record, AUG, periods, 755892, base)
    r = record["recovery"]
    recovery_digest(target, base, r)
    need(r["kind"] == "standalone_mixed_same_task_resume_wait_receipts"
         and r["initial_compute"]["native_exit"] is None and not r["initial_compute"]["exit_observed"],
         "AUG_INITIAL_EXIT_UNKNOWN")
    initial_launch = read_ref(target, r["initial_compute"]["launch"])
    initial_attempt = read_ref(target, r["initial_compute"]["attempt"])
    need(initial_launch["pid"] == initial_attempt["pid"] and initial_attempt["plan"] == r["policy"],
         "AUG_INITIAL_ATTEMPT_IDENTITY")
    script = path_of(target, r["script_at_review"])
    first, second = [], []
    for phase in ("compute", "check"):
        ref = r["native"][phase]
        launch, terminal = read_ref(target, ref["launch"]), read_ref(target, ref["exit"])
        argv = launch["argv"]
        need(argv[:5] == [base["nodes"][AUG]["task"]["command"][0], "-B", "-u", str(script), phase]
             and len(argv) == 6 and argv[-1].isdigit() and argv == ref["argv"]
             and launch["pid"] == terminal["pid"] == ref["pid"] and type(terminal["exit_code"]) is int
             and terminal["exit_code"] == ref["native_exit"] == 0 and time_of(launch) < time_of(terminal),
             "AUG_SEPARATE_NATIVE_WAIT_PROOF")
        first.append(time_of(launch))
        second.append(time_of(terminal))
    report = read_ref(target, r["independent_check"])
    attempt = read_ref(target, r["attempt"])
    result = read_ref(target, r["result"])
    controller = read_ref(target, r["controller_readback"])
    need(attempt["pid"] == r["native"]["compute"]["pid"] and attempt["release"] == attempt["plan"] == r["policy"]
         and second[0] <= first[1] <= time_of(report) <= second[1] <= time_of(controller)
         and report["compute_exit"] == r["native"]["compute"]["exit"]
         and report["producer_result"] == r["result"] and report["comparator"] == r["comparator"]
         and report["status"] == "independent_check_passed" and report["original_compute_exit_known"] is False
         and report["formal_promotion"] is False and result["keys"] == 755892
         and report["retained_buckets"] == r["retained_buckets"] == 45
         and report["new_buckets"] == r["new_buckets"] == 83,
         "AUG_MIXED_PRODUCER_AND_INDEPENDENT_BINDING")
    independent_months(report["months"], record["months"])
    policy = expected_control(target, r["policy"], r["expectations"], periods, "prespecified_body", base["months"])
    need(policy["adapter_controls"]["fiscal_comparator"] == r["comparator"], "AUG_FROZEN_COMPARATOR")
    need(len(r["payload_pins"]) == 896 and sum(map(len, r["bucket_commits"].values())) == 128,
         "AUG_MIXED_PRODUCTION_PAYLOAD_BOUND")
    return record


def accepted_records(target, base, official):
    result = {}
    aug = august.accepted_record(target, base, official)
    if aug is not None:
        result[AUG] = verify_august(target, base, aug)
    owned = official["index"]["pairs"].get(APR)
    if owned is not None:
        verified = april_candidate(target, base)
        need(owned == verified, "APR_INDEX_RECORD_CONFLICT")
        events = (json.loads(line) for line in official["raw"][target.L.EVENTS].splitlines())
        matching = [row for row in events if row.get("event") == target.L.EVENT and row.get("task_id") == APR]
        need(len(matching) == 1 and matching[0].get("standalone_recovery") == owned["recovery"]
             and matching[0]["result_identity"] is None, "APR_SHARED_EVENT_PROOF_DRIFT")
        result[APR] = verified
    return result


def read_ledger(target, ctl, base):
    official = target.N["read_ledger"](ctl, base)
    accepted_records(target, base, official)
    return official


def verify_prior(target, context, official, orphan):
    special = accepted_records(target, context["base"], official)
    if not special:
        return target.verify_prior(context, official, orphan)
    view = official | {"index": official["index"] | {
        "pairs": {k: v for k, v in official["index"]["pairs"].items() if k not in special}
    }}
    prior, stats, routes = target.verify_prior(context, view, orphan)
    names = {APR: APR_ROUTE, AUG: august.ROUTE}
    for k, record in special.items():
        target.closure(record, stats)
        prior[k] = record
        routes[k] = names[k]
    need(prior == official["index"]["pairs"], "STANDALONE_PRIOR_INDEX_INCOMPLETE")
    return prior, stats, routes


def april_changes(target, base, verified):
    # Never allow a naked candidate document into the original shared transaction.
    need(verified == april_candidate(target, base), "APR_PUBLISH_REQUIRES_NATIVE_EVIDENCE")
    # Establish physical closure before any journal is created.
    target.closure(verified, {})

    def changes(ctl, state, records):
        need(records == [verified], "APR_PUBLISH_REQUIRES_EXACT_VERIFIED_RECORD")
        saved = state["index"]["pairs"].get(APR)
        need(saved is None or saved == verified, "APR_EXISTING_EVIDENCE_CONFLICT")
        added, after = target.v1.changes(ctl, deepcopy(state), records)
        if not added:
            return added, after
        L = target.L
        prefix, delimiter, tail = after[L.EVENTS].rstrip(b"\n").rpartition(b"\n")
        event = json.loads(tail)
        need(added == [APR] and delimiter and event["task_id"] == APR and event["result_identity"] is None,
             "APR_TRANSACTION_TASK_OR_IDENTITY")
        event["standalone_recovery"] = verified["recovery"]
        after[L.EVENTS] = prefix + delimiter + json.dumps(event, ensure_ascii=False, sort_keys=True).encode() + b"\n"
        need(len(after[L.EVENTS]) <= 16 << 20, "APR_OFFICIAL_EVENT_CAP")
        return added, after
    return changes
