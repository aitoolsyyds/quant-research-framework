"""Admit the exact October–November 2017 isolated recovery with the original fiscal collector."""
from copy import deepcopy
from functools import cache
import json
from pathlib import Path

import fiscal_recovery_201706 as previous

common = previous.previous
need = common.need
TASK = "fiscal162.201710.201711"
PERIODS = ("201710", "201711")
KEYS = 755082
ROUTE = "ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201710_201711"
PROOF_SHA = "6f2a591e30a095014ec0b7af3e79b82ce51d54405e1ee3bf4130eb59072c99f7"
PRIOR = {"fiscal162.201704.201705": "formal_201704_201705_acceptance.json",
         "fiscal162.201706.201707": "formal_201706_201707_acceptance.json",
         "fiscal162.201708.201709": "formal_201708_201709_acceptance.json"}


def home(target):
    return (target.v1.evidence.CTL.parents[2]
            / "05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/wave10")


def pinned_read(target, ref, expected_path):
    need(Path(ref["path"]) == expected_path, "OCT_CANONICAL_EVIDENCE_PATH")
    return common.read_ref(target, ref)


def native_phase(target, base, binding, phase, row, proof):
    run = home(target) / "run-001"
    launch, identity, wait = [pinned_read(target, row[key], run / f"{phase}.{name}.json")
                             for key, name in [("launch", "launch"), ("identity", "identity"), ("wait", "exit")]]
    argv = launch["argv"]
    need(len(argv) == 8 and argv[:6] == [base["nodes"][TASK]["task"]["command"][0], "-B", "-u",
         str(home(target) / "run_pair.py"), "child", phase] and argv[6].isdigit()
         and argv[7] == proof["staged"]["sha256"], "OCT_NATIVE_COMMAND")
    need(base["core"].digest(argv) == launch["argv_sha256"] == wait["argv_sha256"]
         and wait["argv"] == argv and wait["launched"] == row["launch"]
         and wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["sqlite_written"] is False
         and type(wait["exit_code"]) is int and wait["exit_code"] == row["exit_code"] == 0
         and identity["pid"] == identity["pgid"] == launch["pid"] == wait["pid"] == row["pid"]
         and launch["observed_process_identity"] == [row["pgid"], row["start_identity"]]
         and identity["ppid"] == row["ppid"] and identity["staged_sha256"] == argv[7]
         and identity["start_identity"] == row["start_identity"]
         and identity["inherited_lock_inode"] == launch["heavy_lock_inode"] == binding["lock_inode"]
         and identity["inherited_lock_device"] == launch["heavy_lock_device"] == binding["lock_device"]
         and common.time_of(launch) <= common.time_of(identity) <= common.time_of(wait),
         "OCT_NATIVE_WAIT_AND_IDENTITY")
    return launch, wait


@cache
def verified_body(target, core_key, binding_wire):
    del core_key
    binding_ref = json.loads(binding_wire)
    root = home(target)
    binding = pinned_read(target, binding_ref, root / "ADOPTION_BINDING.json")
    need(binding["task_id"] == TASK and binding["verification"]["sha256"] == PROOF_SHA
         and binding["scope"] == list(PERIODS) and binding["frozen_keys"] == KEYS
         and set(binding["prior_formal_receipts"]) == set(PRIOR), "OCT_BINDING_SCOPE")
    for k, receipt in binding["prior_formal_receipts"].items():
        document = pinned_read(target, receipt, root.parent / PRIOR[k])
        need(k in document["added"], "OCT_PRIOR_FORMAL_SCOPE")
    proof = pinned_read(target, binding["verification"], root / "VERIFICATION.json")
    stage = pinned_read(target, proof["staged"], root / "STAGING.json")
    out = root / "run-001/output"
    ready = pinned_read(target, proof["producer_ready"], out / "RESULT_READY.json")
    result = pinned_read(target, proof["producer_result"], out / "result.json")
    attempt = pinned_read(target, proof["producer_attempt"], out / "attempt.json")
    check = pinned_read(target, proof["check_report"], root / "run-001/independent_comparison.json")
    return binding_ref, binding, proof, stage, out, ready, result, attempt, check


def candidate(target, base, binding_ref):
    binding_ref, binding, proof, stage, out, ready, result, attempt, check = verified_body(
        target, base["nodes"][TASK]["identity"], json.dumps(binding_ref, sort_keys=True))
    need(proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
         and proof["task_id"] == stage["scope"] == ready["native_scope"] == check["scope"] == TASK
         and proof["task_identity"] == binding["task_identity"] == base["nodes"][TASK]["identity"]
         == stage["baseline"]["task_identity"]
         and proof["keys"] == stage["expected_keys"] == result["keys"] == KEYS and tuple(stage["periods"]) == PERIODS
         and proof["prespecified_samples"] == 5832 and proof["prespecified_differences"] == 0
         and proof["original_scheduler_result_identity"] is None and proof["original_scheduler_attempts"] == 0
         and proof["all_keys_independent_arithmetic"] is proof["strict_publication_PIT_verified"]
         is proof["formal_posted"] is check["official_posted"] is False, "OCT_VERIFICATION_SCOPE")
    need(attempt["origin"] == "REAL" and attempt["plan"] == attempt["release"] == stage["policy"]
         == ready["policy"] == check["policy"] and binding["policy"] == stage["policy"]
         and ready["result"] == check["result"] == proof["producer_result"]
         and check["ready"] == proof["producer_ready"] and check["code"] == stage["comparator"]
         and check["results"] == proof["independent_month_reports"]
         and ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK"
         and (result["prepared_objects"], result["prepared_bytes"], result["original_inputs"],
              result["independent_answer_reads"]) == (709, 350760923, 0, 0), "OCT_FROZEN_PRODUCER_CHECK_CHAIN")
    native = proof["native"]
    need(set(native) == {"compute", "check"} and native["compute"]["pid"] != native["check"]["pid"]
         and native["compute"]["ppid"] == native["check"]["ppid"]
         and attempt["pid"] == native["compute"]["pid"] and check["pid"] == native["check"]["pid"],
         "OCT_REAL_DISTINCT_PROCESSES")
    started_compute, waited_compute = native_phase(target, base, binding, "compute", native["compute"], proof)
    started_check, waited_check = native_phase(target, base, binding, "check", native["check"], proof)
    need(common.time_of(started_compute) < common.time_of(waited_compute) <= common.time_of(started_check)
         <= common.time_of(check) <= common.time_of(waited_check) <= common.time_of(proof),
         "OCT_CAUSAL_NATIVE_TIMELINE")
    expected = proof["expected"]
    policy = common.expected_control(target, stage["policy"], expected, PERIODS, "expected_rows", base["months"])
    need(policy["adapter_controls"]["fiscal_comparator"] == check["code"]
         and expected == check["expected"] == stage["expected"], "OCT_FROZEN_V2_CHECKER")
    common.independent_months(proof["independent_month_reports"], proof["structure"])
    payloads, months = target.v1.evidence.verify_outputs(out, ready, result, PERIODS, base["months"])
    need(months == proof["structure"] and len(payloads) == 896
         and [payloads[k] for k in sorted(payloads)] == proof["payload_pins"]
         and all([ready["commits"][p]["commits"][str(i)] for i in range(64)] == proof["commit_pins"][p]
                 for p in PERIODS), "OCT_ACTUAL_128_COMMIT_896_PAYLOAD_CLOSURE")
    recovery = {"kind": ROUTE, "original_sqlite_result_identity": None, "original_scheduler_attempts": 0,
                "verification": binding["verification"], "adoption_binding": binding_ref, "staging": proof["staged"],
                "native": native, "producer": {k: proof[k] for k in ("producer_attempt", "producer_ready", "producer_result")},
                "independent_check": proof["check_report"], "io": proof["observed_approved_io"],
                "expected": expected, "commit_pins": proof["commit_pins"], "payload_pins": proof["payload_pins"],
                "all_keys_independent_arithmetic": False, "strict_publication_pit_verified": False, "effects": False}
    recovery["independent_recovery_identity"] = target.L.sha(base["core"].encoded(recovery))
    full = {"task_id": TASK, "identity": proof["task_identity"], "sqlite_result_identity": None,
            "result_origin": "STANDALONE_MIXED_RECOVERY", "months": months, "structure_keys": KEYS,
            "prespecified_numeric_cases": 5832, "all_keys_independent_arithmetic": False,
            "effects": False, "recovery": recovery}
    common.fiscal_scope(full, TASK, PERIODS, KEYS, base)
    common.recovery_digest(target, base, recovery)
    return full


def accepted_records(target, base, official):
    prior = previous.accepted_records(target, base, official)
    indexed = official["index"]["pairs"].get(TASK)
    if indexed is None:
        return prior
    verified = candidate(target, base, indexed["recovery"]["adoption_binding"])
    events = [e for line in official["raw"][target.L.EVENTS].splitlines() if
              (e := json.loads(line)).get("task_id") == TASK and e.get("event") == target.L.EVENT]
    need(indexed == verified and len(events) == 1 and events[0]["result_identity"] is None
         and events[0]["standalone_recovery"] == verified["recovery"], "OCT_INDEX_AND_EVENT_PROOF")
    return prior | {TASK: verified}


def read_ledger(target, ctl, base):
    official = target.N["read_ledger"](ctl, base)
    accepted_records(target, base, official)
    return official


def verify_prior(target, context, official, orphan):
    if TASK not in official["index"]["pairs"]:
        return previous.verify_prior(target, context, official, orphan)
    verified = accepted_records(target, context["base"], official)[TASK]
    view = official | {"index": official["index"] | {
        "pairs": {k: v for k, v in official["index"]["pairs"].items() if k != TASK}}}
    prior, stats, routes = previous.verify_prior(target, context, view, orphan)
    target.closure(verified, stats)
    need(prior | {TASK: verified} == official["index"]["pairs"], "OCT_PRIOR_SCOPE")
    return prior | {TASK: verified}, stats, routes | {TASK: ROUTE}


def changes_for(target, base, verified):
    binding_ref = verified["recovery"]["adoption_binding"]
    need(verified == candidate(target, base, binding_ref), "OCT_EXACT_NATIVE_CANDIDATE")
    target.closure(verified, {})
    binding = common.read_ref(target, binding_ref)
    ledger = target.L

    def changes(ctl, state, records):
        need(records == [verified], "OCT_EXACT_PAIR_ONLY")
        existing = state["index"]["pairs"].get(TASK)
        need(existing is None or existing == verified, "OCT_EXISTING_EVIDENCE_CONFLICT")
        if existing is None:
            need(ledger.sha(state["raw"][ledger.INDEX]) == binding["current_fiscal_index"]["sha256"],
                 "OCT_FISCAL_INDEX_BASELINE_MOVED")
            sources = previous.accepted_records(target, base, state)
            need({k: v["recovery"]["independent_recovery_identity"] for k, v in sources.items()}
                 == binding["prior_recovery_identities"], "OCT_REQUIRED_PRIOR_IDENTITIES")
        added, after = target.v1.changes(ctl, deepcopy(state), records)
        if not added:
            return added, after
        earlier = state["raw"][ledger.EVENTS]
        need(added == [TASK] and after[ledger.EVENTS].startswith(earlier), "OCT_APPEND_ONLY")
        row, = after[ledger.EVENTS][len(earlier):].splitlines()
        event = json.loads(row)
        need(event["task_id"] == TASK and event["result_identity"] is None, "OCT_NATIVE_SQLITE_IDENTITY")
        after[ledger.EVENTS] = earlier + json.dumps(event | {"standalone_recovery": verified["recovery"]},
                                                   ensure_ascii=False, sort_keys=True).encode() + b"\n"
        need(len(after[ledger.EVENTS]) <= 16 << 20, "OCT_EVENT_CAP")
        return added, after
    return changes
