"""Verify exactly the adopted August/September 2017 mixed recovery."""
from copy import deepcopy
import json
from pathlib import Path

TASK = "fiscal162.201708.201709"
PERIODS = ("201708", "201709")
CANDIDATE = ("05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/"
             "wave2/proof_final/candidate_record.json")
CANDIDATE_SHA = "a5d5a4f9ef2d2a831cefb9bc643e765c8d13b71b0a286202e5922e4ae5f79679"
ROUTE = "STANDALONE_MIXED_WAIT_RECEIPTS"
REASON = "FORMALLY_ACCEPTED_STANDALONE_MIXED_RECOVERY"


def need(condition, message):
    if not condition:
        raise ValueError(message)


def accepted_record(target, base, official):
    """Bind the live formal slot to the independently reviewed record and event."""
    record = official["index"]["pairs"].get(TASK)
    if record is None:
        return None
    root = target.v1.evidence.CTL.parents[2]
    path = root / CANDIDATE
    need(target.pin(path)["sha256"] == CANDIDATE_SHA, "MIXED_CANDIDATE_SHA_DRIFT")
    candidate = json.loads(path.read_bytes())
    need(candidate == record, "MIXED_OFFICIAL_RECORD_DRIFT")
    need(
        record["identity"] == base["nodes"][TASK]["identity"]
        and record["result_origin"] == "STANDALONE_MIXED_RECOVERY"
        and record["sqlite_result_identity"] is None
        and tuple(record["months"]) == PERIODS
        and record["structure_keys"] == 755892
        and record["prespecified_numeric_cases"] == 5832,
        "MIXED_FORMAL_SLOT_OR_TASK_IDENTITY",
    )
    proof = record["recovery"]
    body = {k: v for k, v in proof.items() if k != "independent_recovery_identity"}
    need(
        target.L.sha(base["core"].encoded(body)) == proof["independent_recovery_identity"]
        and proof["initial_compute"]["native_exit"] is None
        and proof["native"]["compute"]["native_exit"] == proof["native"]["check"]["native_exit"] == 0,
        "MIXED_NATIVE_PROOF_OR_RECOVERY_IDENTITY",
    )
    events = (json.loads(line) for line in official["raw"][target.L.EVENTS].splitlines())
    matching = [e for e in events if e.get("event") == target.L.EVENT and e.get("task_id") == TASK]
    need(
        len(matching) == 1
        and matching[0].get("standalone_recovery") == proof
        and matching[0]["result_identity"] is None,
        "MIXED_INDEX_EVENT_PROOF_DRIFT",
    )
    return record


def read_ledger(target, ctl, base):
    official = target.N["read_ledger"](ctl, base)
    accepted_record(target, base, official)
    return official


def verify_prior(target, context, official, orphan):
    candidate = accepted_record(target, context["base"], official)
    if candidate is None:
        return target.verify_prior(context, official, orphan)
    legacy = deepcopy(official)
    del legacy["index"]["pairs"][TASK]
    prior, stats, routes = target.verify_prior(context, legacy, orphan)
    target.closure(candidate, stats)
    prior[TASK] = candidate
    routes[TASK] = ROUTE
    return prior, stats, routes


def exclusion_reason(record):
    identity = record["recovery"]["independent_recovery_identity"]
    return f"{REASON} {identity}"
