"""Advance the frozen 128/136 segment after the original Wave30 handoff."""

import argparse
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import prepare128 as frozen

previous, base, prior = frozen.previous, frozen.base, frozen.prior
adapt, doc, need, pin, publish = previous.adapt, frozen.doc, frozen.need, frozen.pin, previous.publish
HERE, OWNER, NATIVE, PLAN = frozen.HERE, frozen.OWNER, frozen.NATIVE, frozen.PLAN
ENTRY = Path(__file__).resolve()
SCOPE, SEGMENT = frozen.SCOPE, frozen.SEGMENT
TASK = f"{SCOPE}.segment.{SEGMENT}"
OFFSETS, KEYS, SAMPLES = [128, 136], 16380, 16
PREFIX_KEYS, PREFIX_SAMPLES = 128206, 158
CONTRACT, SLOT, RESULT = (HERE / name for name in ("CONTINUATION.json", "COORDINATOR_SLOT.json", "NATIVE_RESULT.json"))
WAVE30 = prior.PARALLEL / "monthly/wave30"
WAVE30_JOB = WAVE30 / "pair_controller_candidate/controller_runs/moderator-after-technical-195267-195523"
ACCEPTED = WAVE30 / "accepted_native_pair"
TECH = prior.PARALLEL / "technical/wave18_next_coverage"
FISCAL = "fiscal162.201904.201905"
TECH_IDS = (195267, 195523)
PAIR = ["other39-daily6.61.2023", "month61.31.2017"]
PAIR_COUNTS = {"daily": (62598, 72), "month": (27267, 1464)}
ORDER = [FISCAL, ["price265_std5_v3_2010_03_" + str(native) for native in TECH_IDS], PAIR]


def native_proofs(job, scopes, counts):
    # The two launchers use unrelated modules named prepare and preflight.
    script = """
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import accept_pair
assert Path(accept_pair.__file__).resolve() == Path(sys.argv[1]) / 'accept_pair.py'
pair, parent, result, lease = accept_pair.native_waits(Path(sys.argv[2]), json.loads(sys.argv[3]))
phases = {role: accept_pair.evidence(pair['business'][role], *count)[2]
          for role, count in json.loads(sys.argv[4]).items()}
print(json.dumps([pair, parent, result, lease, phases]))
"""
    proc = subprocess.run([sys.executable, "-I", "-B", "-c", script, str(WAVE30), str(job),
                           json.dumps(scopes), json.dumps(counts)], capture_output=True, text=True, timeout=30)
    last_error = proc.stderr.strip().splitlines()[-1] if proc.stderr.strip() else str(proc.returncode)
    need(proc.returncode == 0, "ORIGINAL_WAVE30_NATIVE_ACCEPTOR_REJECTED: " + last_error)
    return json.loads(proc.stdout)


def clock(value):
    return datetime.fromisoformat(value)


def exact(ref):
    need(pin(Path(ref["path"])) == ref, "SOURCE_PIN_DRIFT")
    return ref


def prefix():
    rows = previous.prefix()
    result = doc(pin(previous.RESULT))
    job = doc(result["queue"])["jobs"][-1]
    need(job["id"] == "112_120" and result["task"] == previous.TASK, "WRONG_EIGHTH_CROSS_SEGMENT")
    return rows + [(job, result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix(), "EXACT_EIGHT_CROSS_RECEIPTS")
    proofs = previous.validate_prefix(queue, rows[:-1])
    job, completion = rows[-1]
    native_result = doc(pin(previous.RESULT))
    group = doc(completion)["validated_group"]
    proof = base.ORIGINAL.validated_job(queue, job, group)
    report = doc(proof["partial_check"])
    need(proof["pairs"] == native_result["files"] and report["differences"] == 0
         and report["states"] == {"HELD": 16276} and report["independent_samples"] == 20,
         "EIGHTH_CROSS_PRODUCT_DRIFT")
    proofs.append((group, proof))
    need([offset for _, item in proofs for offset in item["offsets"]] == list(range(0, 128, 8))
         and sum(item["keys"] for _, item in proofs) == PREFIX_KEYS
         and sum(job["sample_count"] for job, _ in rows) == PREFIX_SAMPLES, "CROSS_PREFIX_TOTALS_CHANGED")
    return proofs


def technical_evidence(gate, lock):
    journal_ref = pin(TECH / "TRIALS.jsonl")
    journal_bytes = Path(journal_ref["path"]).read_bytes()
    need(sha256(journal_bytes).hexdigest() == journal_ref["sha256"], "TECHNICAL_JOURNAL_CHANGED_DURING_READ")
    journal = [json.loads(line) for line in journal_bytes.splitlines()]
    acquired = next((row for row in reversed(journal) if row["event"] == "LOCK_ACQUIRED"), None)
    need(acquired is not None and [row["event"] for row in journal[-2:]] ==
         ["ALL_NATIVE_READBACKS_CONFIRMED", "LOCK_CLOSING"],
         "TECHNICAL_ACTUAL_COMPLETION_PENDING")
    closing = journal[-1]
    source = acquired["predecessor"]
    need((acquired["device"], acquired["inode"]) == (lock["device"], lock["inode"])
         and source["scope"] == FISCAL and source["release"] == gate["release"]
         and source["original_parent"] == gate["wait"]
         and clock(gate["posted_at"]) <= clock(acquired["at"]) <= clock(closing["at"])
         and acquired["pid"] not in lock["observed_open_pids"], "TECHNICAL_CUSTODY_OR_ORDER")
    readbacks = []
    for native in TECH_IDS:
        owner = TECH / f"2010_03_{native}"
        check_ref = pin(owner / "native" / f"{native}_isolated_check" / "check.exit.json")
        readback_ref = pin(owner / "READBACK.json")
        check, readback = doc(check_ref), doc(readback_ref)
        need(check["native_exit"] == 0 and check["reason"] is None
             and readback["record"]["native"] == native and readback["record"]["keys"] == 79632
             and readback["structure_differences"] == readback["numeric_differences"] == 0,
             "TECHNICAL_NATIVE_READBACK_MISMATCH")
        exact(readback["record"]["ready"])
        exact(readback["source_frame"])
        readbacks.append({"check": check_ref, "readback": readback_ref})
    return {"journal": journal_ref, "closed_at": closing["at"], "readbacks": readbacks}


def native_and_release(job, scopes, counts, release_path, lock):
    pair, parent_ref, pair_ref, lease, phases = native_proofs(job, scopes, counts)
    parent = doc(parent_ref)
    release_ref = pin(release_path)
    release = doc(release_ref)
    pids = {parent["pid"], *(row["pid"] for row in pair["waits"].values())}
    need(release["pair_result"] == pair_ref and release["parent_actual_wait"] == parent_ref
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and {key: release[key] for key in ("path", "device", "inode")} ==
             {key: lock[key] for key in ("path", "device", "inode")}
         and (lease["device"], lease["inode"]) == (lock["device"], lock["inode"])
         and pids.isdisjoint(lock["observed_open_pids"])
         and clock(parent["at"]) <= clock(release["acquired_at"]) <= clock(release["closed_at"]),
         "PAIR_REAL_SAME_INODE_RELEASE_REQUIRED")
    return pair, lease, phases, {"parent_wait": parent_ref, "pair": pair_ref, "release": release_ref}


def posted_events(events, scopes, raw, release):
    want = [[scopes["month"]], [scopes["daily"]]]
    selected = set(scopes.values())
    located = [(index, row) for index, row in enumerate(map(json.loads, raw.splitlines()))
               if selected.intersection(row.get("slots") or ()) or row.get("task_id") in selected]
    need(len(located) == 2 and located[1][0] == located[0][0] + 1
         and [row["slots"] for _, row in located] == want and [row for _, row in located] == events
         and clock(release["closed_at"]) <= clock(events[0]["at"]) <= clock(events[1]["at"]),
         "PAIR_ATOMIC_OFFICIAL_EVENTS_NOT_PROVED")


def official_evidence(pair, phases, refs, gate):
    formal_ref = pin(ACCEPTED / "FORMAL_POST.json")
    formal = doc(formal_ref)
    daily_ref, monthly_ref = (pin(ACCEPTED / f"{role}_CANDIDATE.json") for role in ("DAILY", "MONTH"))
    daily, monthly = doc(daily_ref), doc(monthly_ref)
    events = formal["events"]
    need(formal["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and formal["pair"] == refs["pair"]
         and formal["repeat_added"] == 0 and len(events) == 2
         and [events[0]["evidence"], events[1]["evidence"]] == [monthly, daily_ref]
         and daily["task_id"] == PAIR[0] and monthly["scope"] == PAIR[1]
         and (daily["keys"], daily["samples"]) == PAIR_COUNTS["daily"]
         and (monthly["formal_keys"], monthly["independent_samples"]) == PAIR_COUNTS["month"]
         and daily["pair"] == refs["pair"] and daily["lock_release"] == refs["release"]
         and daily["outer_wait"] == pin(WAVE30_JOB / "daily.exit.json"), "WAVE30_FORMAL_RESULT_BINDING")
    physical = {"daily": doc(daily["product"]), "month": doc(monthly["inventory"])}
    for role, candidate in (("daily", daily), ("month", monthly)):
        business = pair["business"][role]
        need(candidate["native"] == phases[role] and candidate["receipt"] == business["receipt"]
             and physical[role]["native_result"] == business["result"]
             and physical[role]["receipt"] == business["receipt"] and physical[role]["release"] == refs["release"],
             "WAVE30_FORMAL_NATIVE_READBACK_BINDING")
    raw = Path(gate["events"]["path"]).read_bytes()
    need(sha256(raw[:gate["events"]["bytes"]]).hexdigest() == gate["events"]["sha256"],
         "FISCAL114_OFFICIAL_PREFIX_DRIFT")
    posted_events(events, {"daily": PAIR[0], "month": PAIR[1]}, raw, doc(refs["release"]))
    exact(gate["index"])
    progress = json.loads(Path(gate["progress"]["path"]).read_bytes())
    axes = {"OTHER39_daily6_formal_axis_current": 62598, "MONTH61_formal_axis_current": 27267}
    need(set(formal["counts"]) == set(axes), "WAVE30_FORMAL_COVERAGE_AXES")
    for axis, minimum_keys in axes.items():
        buckets, keys = formal["counts"][axis]
        need(buckets > 0 and keys >= minimum_keys and progress[axis]["accepted_bucket_years"] >= buckets
             and progress[axis]["accepted_keys"] >= keys, "WAVE30_FORMAL_ACTUAL_COVERAGE")
    return {"formal": formal_ref, "daily": daily_ref, "month": monthly_ref, "formal_at": events[-1]["at"]}


def prerequisites(lock):
    need((WAVE30_JOB / "WAIT.json").is_file() and (WAVE30_JOB / "RESULT.json").is_file(),
         "WAVE30_NATIVE_PAIR_PENDING")
    need((ACCEPTED / "SAME_INODE_RELEASE.json").is_file(), "WAVE30_SAME_INODE_RELEASE_PENDING")
    need((ACCEPTED / "FORMAL_POST.json").is_file(), "WAVE30_FORMAL_PAIR_PENDING")
    gate_ref = pin(WAVE30 / "MODERATOR_ACTUAL_FISCAL114_GATE.json")
    fiscal = doc(gate_ref)
    gate = fiscal["gate"]
    formal = doc(gate["formal"])
    fiscal_wait, fiscal_release = doc(gate["wait"]), doc(gate["release"])
    need(fiscal["status"] == "ACTUAL_FISCAL114_GATE_ACCEPTED" and formal["task"] == FISCAL
         and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (114, 43845462, 0)
         and fiscal_wait["source"] == "ACTUAL_PARENT_WAIT" and fiscal_wait["native_exit"] == 0
         and fiscal_release["acquired"] is fiscal_release["closed"] is True
         and (fiscal_release["device"], fiscal_release["inode"]) == (lock["device"], lock["inode"])
         and fiscal_release["closed_at"] == gate["closed_at"],
         "FISCAL114_ACTUAL_HANDOFF")
    technical = technical_evidence(gate, lock)
    pair, lease, phases, refs = native_and_release(WAVE30_JOB, {"daily": PAIR[0], "month": PAIR[1]}, PAIR_COUNTS,
                                                   ACCEPTED / "SAME_INODE_RELEASE.json", lock)
    claim_ref = pin(WAVE30_JOB / "JOINT_SLOT.json")
    claim = doc(claim_ref)
    request_ref = pin(WAVE30_JOB / "REQUEST.json")
    request = doc(request_ref)
    need(claim["pair"] == PAIR and claim["fiscal_formal"] == gate["formal"]
         and claim["decision"] == "RUN_DAILY61_2023_AND_MONTH31_2017_AFTER_FISCAL19_AND_TECHNICAL"
         and claim["issuer_chat"] == prior.COORDINATOR and claim["controller_pid"] == lease["pid"]
         and claim["request"] == request_ref and request["pair"] == PAIR
         and request["pid"] == lease["pid"] and request["identity"] == claim["controller_identity"]
         and claim["contract_sha256"] == request["contract_sha256"] == fiscal["argv"][-1]
         and claim["shared_lock"] == {key: lock[key] for key in ("path", "device", "inode")}
         and (WAVE30_JOB / "JOINT_SLOT.sha256").read_text().strip() == claim_ref["sha256"]
         and clock(technical["closed_at"]) <= clock(request["at"]) <= clock(claim["start_at"])
         <= clock(lease["at"]) < clock(claim["end_at"]), "WAVE30_SLOT_OR_TECHNICAL_ORDER")
    return {**refs, **official_evidence(pair, phases, refs, gate), "fiscal_gate": gate_ref,
            "technical": technical, "pair_request": request_ref, "pair_slot": claim_ref}


def prepare(write=False):
    plan, receipt = frozen.prepare()
    need(plan == doc(pin(PLAN)) and receipt | {"staged_plan": pin(PLAN)} == doc(pin(frozen.EVIDENCE)),
         "WAVE13_SEALED_PREPARATION_DRIFT")
    contract = {"launcher": pin(ENTRY), "task": TASK, "owner": str(OWNER), "prepared_plan": pin(PLAN),
                "frozen_preparation": pin(frozen.EVIDENCE), "original_queue": receipt["original_queue"],
                "previous": receipt["previous_closure"], "prefix": [ref for _, ref in prefix()],
                "queue_order": ORDER, "prerequisites": prerequisites(prior.lock_state())}
    if write:
        publish(CONTRACT, contract)
    if CONTRACT.is_file():
        need(doc(pin(CONTRACT)) == contract, "WAVE13_CONTINUATION_CONTRACT_DRIFT")
    return {**contract, "continuation_contract": pin(CONTRACT) if CONTRACT.is_file() else None,
            "slot_present": SLOT.is_file(), "expected_keys": KEYS, "fixed_state_samples": SAMPLES, "formal_credit": 0}


def authorize(expected_sha):
    need(expected_sha and SLOT.is_file() and SLOT.resolve() == SLOT and pin(SLOT)["sha256"] == expected_sha,
         "EXACT_WAVE13_COORDINATOR_SLOT_REQUIRED")
    slot = doc(pin(SLOT))
    start = adapt(base.slot_header, __file__=str(ENTRY), OWNER=OWNER, TASK=TASK, QUEUE_ORDER=ORDER)(
        slot, clock(prior.now()), pin(PLAN))
    need(slot["continuation_contract"] == pin(CONTRACT), "EXACT_WAVE13_CONTINUATION_REQUIRED")
    live = prior.lock_state()
    refs = prerequisites(live)
    need(refs == doc(pin(CONTRACT))["prerequisites"] == slot["prerequisites"]
         and clock(refs["formal_at"]) <= start, "EXACT_WAVE30_PREDECESSOR_REQUIRED")
    return live


def job(plan):
    return dict(id=SEGMENT, directory=str(OWNER), plan=plan, offsets=OFFSETS, expected_keys=KEYS, sample_count=SAMPLES)


def checked_result(queue, rows):
    result = adapt(base.checked_result, OWNER=OWNER, OFFSETS=OFFSETS, KEYS=KEYS, SAMPLES=SAMPLES,
                   validate_prefix=validate_prefix)(queue, rows)
    return result | dict(isolated_combined_keys=PREFIX_KEYS + KEYS, isolated_combined_state_samples=PREFIX_SAMPLES + SAMPLES)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("stage", "preflight", "run", "review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = adapt(base.run, HERE=HERE, OWNER=OWNER, TASK=TASK, NATIVE=NATIVE, PLAN=PLAN, SLOT=SLOT, RESULT=RESULT,
                __file__=str(ENTRY), authorize=authorize, prepare=prepare, prefix=prefix, job=job,
                validate_prefix=validate_prefix, checked_result=checked_result,
                selected_supervisor=adapt(base.selected_supervisor, HERE=HERE, OWNER=OWNER, TASK=TASK))(args.slot_sha256)
        elif args.action == "review":
            result = adapt(base.review, HERE=HERE, OWNER=OWNER, PLAN=PLAN, RESULT=RESULT, prefix=prefix,
                           checked_result=checked_result)()
            result.update(remaining_segments=7, remaining_keys=111254, remaining_state_samples=138)
        else:
            result = prepare(args.action == "stage")
    except (prior.NotReady, AssertionError, OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_OR_FAILED", "reason": str(error)}, ensure_ascii=False))
        return 1 if (HERE / "ATTEMPT_FAILURE.json").is_file() else 75
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
