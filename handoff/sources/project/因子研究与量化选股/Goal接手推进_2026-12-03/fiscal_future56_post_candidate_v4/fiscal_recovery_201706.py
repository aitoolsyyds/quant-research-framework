"""Bind the isolated Fiscal162 June–July 2017 evidence to the original ledger."""
from copy import deepcopy
from functools import cache
from hashlib import sha256
from pathlib import Path
import json

import fiscal_standalone as previous

TASK = "fiscal162.201706.201707"
PERIODS = ("201706", "201707")
KEYS = 755892
ROUTE = "ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK"
need = previous.need


@cache
def proof_record(target, proof_ref_json):
    ref = json.loads(proof_ref_json)
    proof = previous.read_ref(target, ref)
    home = target.v1.evidence.CTL.parents[2] / "05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/wave8"
    need(Path(ref["path"]) == home / "VERIFICATION.json", "JUNE_REQUIRED_NATIVE_PROOF_PATH")
    need(proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
         and proof["task_id"] == TASK and proof["keys"] == KEYS
         and proof["prespecified_samples"] == 5832 and proof["prespecified_differences"] == 0
         and proof["all_keys_independent_arithmetic"] is proof["strict_publication_PIT_verified"] is False
         and proof["original_calculation_unknown"] is True
         and proof["original_scheduler_result_identity"] is None and proof["formal_posted"] is False,
         "JUNE_NATIVE_VERIFICATION_SCOPE")
    stage = previous.read_ref(target, proof["staged"])
    ready = previous.read_ref(target, proof["producer_ready"])
    body = previous.read_ref(target, proof["producer_result"])
    witness = previous.read_ref(target, proof["check_report"])
    attempt = previous.read_ref(target, proof["producer_attempt"])
    need(stage["scope"] == ready["native_scope"] == witness["scope"] == TASK
         and tuple(stage["periods"]) == PERIODS and stage["expected_keys"] == KEYS
         and ready["result"] == witness["result"] == proof["producer_result"]
         and witness["ready"] == proof["producer_ready"]
         and witness["results"] == proof["independent_month_reports"]
         and witness["original_old_phase"] == {"native_exit": None, "exit_observed": False}
         and stage["comparator"] == witness["code"] and stage["frozen_policy"] == ready["policy"] == witness["policy"]
         and (body["prepared_objects"], body["prepared_bytes"], body["original_inputs"], body["independent_answer_reads"])
         == (709, 350760923, 0, 0), "JUNE_PRODUCER_AND_COMPARATOR_BINDING")
    phases = proof["native"]
    for phase, row in phases.items():
        launch, identity, wait = (previous.read_ref(target, row[field]) for field in ("launch", "identity", "wait"))
        command = launch["argv"]
        need(phase in ("compute", "check") and len(command) == 8 and command[4:6] == ["child", phase]
             and Path(command[3]) == home / "run_pair.py" and command[-1] == proof["staged"]["sha256"]
             and wait["argv"] == command and wait["launched"] == row["launch"]
             and wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["sqlite_written"] is False
             and wait["exit_code"] == row["exit_code"] == 0
             and identity["pid"] == identity["pgid"] == launch["pid"] == wait["pid"] == row["pid"],
             "JUNE_BOTH_NATIVE_WAIT_RECEIPTS")
    need(set(phases) == {"compute", "check"} and phases["compute"]["pid"] != phases["check"]["pid"]
         and attempt["pid"] == phases["compute"]["pid"] and witness["pid"] == phases["check"]["pid"],
         "JUNE_COMPUTE_AND_CHECK_DISTINCT")
    need(len(proof["payload_pins"]) == 896 and len({p["path"] for p in proof["payload_pins"]}) == 896
         and all(len(proof["commit_pins"][period]) == 64 for period in PERIODS), "JUNE_OUTPUT_CLOSURE")
    previous.independent_months(proof["independent_month_reports"], proof["structure"])
    return ref, proof, stage


def candidate(target, base, ref):
    proof_ref, proof, stage = proof_record(target, json.dumps(ref, sort_keys=True))
    need(proof["task_identity"] == base["nodes"][TASK]["identity"] == stage["live"]["task_identity"],
         "JUNE_FROZEN_TASK_IDENTITY")
    expected = proof["expected"]
    previous.expected_control(target, stage["frozen_policy"], expected, PERIODS, "expected_rows", base["months"])
    recovery = {"schema_version": 1, "kind": ROUTE, "original_sqlite_result_identity": None,
                "original_native_exit_observed": False, "original_native_exit": None,
                "verification": proof_ref, "staging": proof["staged"], "native": proof["native"],
                "producer": {key: proof[key] for key in ("producer_attempt", "producer_ready", "producer_result")},
                "independent_check": proof["check_report"], "io": proof["observed_approved_io"],
                "expected": expected, "commit_pins": proof["commit_pins"], "payload_pins": proof["payload_pins"],
                "all_keys_independent_arithmetic": False, "strict_publication_pit_verified": False, "effects": False}
    recovery["independent_recovery_identity"] = sha256(base["core"].encoded(recovery)).hexdigest()
    full = {"task_id": TASK, "identity": proof["task_identity"], "sqlite_result_identity": None,
            "result_origin": "STANDALONE_MIXED_RECOVERY", "months": proof["structure"], "structure_keys": KEYS,
            "prespecified_numeric_cases": 5832, "all_keys_independent_arithmetic": False,
            "effects": False, "recovery": recovery}
    previous.fiscal_scope(full, TASK, PERIODS, KEYS, base)
    previous.recovery_digest(target, base, recovery)
    return full


def accepted_records(target, base, official):
    found = previous.accepted_records(target, base, official)
    existing = official["index"]["pairs"].get(TASK)
    if existing is None:
        return found
    saved = candidate(target, base, existing["recovery"]["verification"])
    rows = [value for line in official["raw"][target.L.EVENTS].splitlines()
            if (value := json.loads(line)).get("task_id") == TASK and value.get("event") == target.L.EVENT]
    need(saved == existing and len(rows) == 1 and rows[0]["result_identity"] is None
         and rows[0]["standalone_recovery"] == saved["recovery"], "JUNE_ORIGINAL_INDEX_AND_EVENTS_AGREE")
    return found | {TASK: saved}


def read_ledger(target, ctl, base):
    official = target.N["read_ledger"](ctl, base)
    accepted_records(target, base, official)
    return official


def verify_prior(target, context, official, orphan):
    if (entry := official["index"]["pairs"].get(TASK)) is None:
        return previous.verify_prior(target, context, official, orphan)
    latest = accepted_records(target, context["base"], official)[TASK]
    view = official | {"index": official["index"] | {
        "pairs": {key: value for key, value in official["index"]["pairs"].items() if key != TASK}}}
    records, stats, routes = previous.verify_prior(target, context, view, orphan)
    target.closure(latest, stats)
    need(latest == entry and records | {TASK: latest} == official["index"]["pairs"], "JUNE_OFFICIAL_SCOPE")
    return records | {TASK: latest}, stats, routes | {TASK: ROUTE}


def changes_for(target, base, verified):
    need(verified == candidate(target, base, verified["recovery"]["verification"]), "JUNE_EXACT_VERIFIED_RECORD")
    ledger = target.L

    def changes(ctl, state, records):
        need(records == [verified], "JUNE_EXACT_PAIR_ONLY")
        existing = state["index"]["pairs"].get(TASK)
        need(existing is None or existing == verified, "JUNE_EXISTING_EVIDENCE_CONFLICT")
        added, after = target.v1.changes(ctl, deepcopy(state), records)
        if not added:
            return added, after
        earlier = state["raw"][ledger.EVENTS]
        need(added == [TASK] and after[ledger.EVENTS].startswith(earlier), "JUNE_APPEND_ONLY")
        event, = after[ledger.EVENTS][len(earlier):].splitlines()
        entry = json.loads(event)
        need(entry["task_id"] == TASK and entry["result_identity"] is None, "JUNE_EVENT_IDENTITY")
        after[ledger.EVENTS] = earlier + json.dumps(entry | {"standalone_recovery": verified["recovery"]},
                                                   ensure_ascii=False, sort_keys=True).encode() + b"\n"
        need(len(after[ledger.EVENTS]) <= 16 << 20, "JUNE_ORIGINAL_EVENTS_CAP")
        return added, after
    return changes
