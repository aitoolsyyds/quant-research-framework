"""Exact Wave16 scope, approved evidence and current producer order for the reused supervisor."""
import os

import preflight as frozen
import predecessors as handoff


HERE, WAVE15 = frozen.HERE, frozen.WAVE15
OLD_GATE = WAVE15 / "gate.py"
frozen.pin(OLD_GATE, digest=frozen.CODE[OLD_GATE])
old = frozen.load(OLD_GATE, "_cross176_original_wave15_gate")
prior, base, previous_close = old.prior, old.base, old.previous_close
need, pin, doc, publish = old.need, old.pin, old.doc, old.publish
exact, clock, adapt, close_proof, present = old.exact, old.clock, old.adapt, old.close_proof, old.present
availability, lock_shape = old.availability, old.lock_shape
SCOPE, SEGMENT, TASK = frozen.SCOPE, frozen.TARGET[0], frozen.TASK
OFFSETS, KEYS, SAMPLES = frozen.TARGET[1:]
PREFIX_KEYS, PREFIX_SAMPLES = 177866, 204
ORDER = [old.TASK, "196483", "196547", handoff.FISCAL_SCOPE, TASK]
READ_ONLY = HERE
RECEIPT = HERE / "FROZEN_PREFLIGHT.json"
FROZEN_RECEIPT_SHA = "cbf17eec3c2742843c5f5c4a9a342609f534663426484d404b89b76350b5844a"


def frozen_receipt():
    ref = frozen.pin(RECEIPT, digest=FROZEN_RECEIPT_SHA)
    result = frozen.doc(ref)
    need(result["task"] == TASK and result["planned_keys"] == KEYS and result["original_state_samples"] == SAMPLES
         and result["retained_prefix"]["segments"] == 11 and result["formal_credit"] == 0
         and result["source_pins_verified"] == 204 and result["original_queue"]["path"] == str(frozen.QUEUE)
         and result["prior_actual_cross"]["attempt"] in {"attempt-001", "attempt-002"},
         "EXACT_CROSS176_FROZEN_RECEIPT_REQUIRED")
    return ref, result


def retained():
    _, result = frozen_receipt()
    crossing = result["prior_actual_cross"]
    scope = WAVE15 / crossing["attempt"]
    identity, wait, wait_ref, output_ref = previous_close.read_success(scope, old.TASK, old.KEYS, old.SAMPLES)
    need((wait_ref, output_ref) == (crossing["wait"], crossing["result"]) and identity == crossing["same_inode"]
         and crossing["release"]["path"] == str(scope / "continuation_wait/SAME_INODE_RELEASE.json"),
         "ACTUAL_CROSS160_PREDECESSOR_CHANGED")
    closed = close_proof(crossing["release"], identity, wait_ref, output_ref, wait["at"])
    need(closed == crossing["latest_at"], "ORIGINAL_CROSS160_RELEASE_DRIFT")
    return crossing


def source_plan_ref(owner):
    prepared, result = frozen_receipt()
    original = frozen.doc(result["original_plan"])
    request, gold, capsule = prior.context(original)
    need(len(original["source_pins"]) == result["source_pins_verified"]
         and original["offsets"] == OFFSETS and original["expected_keys"] == KEYS
         and original["selected_endpoint_dates"] == result["dates"]
         and len(original["prespecified_sample_keys"]) == SAMPLES and
         {tuple(key) for key in original["prespecified_sample_keys"]} == {tuple(key) for key in result["frozen_sample_keys"]}
         and capsule["request"] == original["request"] and request["scope"] == gold["scope"] == original["scope"],
         "EXACT_CROSS176_INPUT_OR_PLAN_DRIFT")
    staged = base.rebind(original, owner)
    return staged, {"original_queue": result["original_queue"], "original_plan": result["original_plan"],
                    "frozen_preflight": prepared}


def preflight(owner):
    planned, refs = source_plan_ref(owner)
    queue = frozen.doc(refs["original_queue"])
    job = queue["jobs"][11]
    frozen.history(old.board.frozen, queue, job, frozen.doc(refs["original_plan"]))
    return planned, refs


def prefix():
    result = frozen.doc(retained()["result"])
    finished = frozen.doc(result["queue"])
    need(len(finished["jobs"]) == 11 and finished["jobs"][-1]["id"] == old.SEGMENT
         and result["isolated_combined_keys"] == PREFIX_KEYS
         and result["isolated_combined_state_samples"] == PREFIX_SAMPLES, "EXACT_11_COMPLETED_CROSS_SEGMENTS")
    return old.prefix() + [(finished["jobs"][-1], result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix() and len(rows) == 11, "EXACT_11_ORIGINAL_CROSS176_PREFIX_ROWS")
    proofs = old.validate_prefix(queue, rows[:-1])
    job, complete = rows[-1]
    group = doc(complete)["validated_group"]
    row = base.ORIGINAL.validated_job(queue, job, group)
    receipt = doc(row["partial_check"])
    last_real = frozen.doc(retained()["result"])
    need(row["pairs"] == last_real["files"] and row["keys"] == 16640
         and receipt["differences"] == 0 and receipt["independent_samples"] == 14
         and receipt["states"] == {"HELD": 16640}, "CROSS160_RETAINED_NATIVE_B_DISAGREES")
    proofs.append((group, row))
    need([offset for _, item in proofs for offset in item["offsets"]] == list(range(0, 176, 8))
         and sum(item["keys"] for _, item in proofs) == PREFIX_KEYS
         and sum(job["sample_count"] for job, _ in rows) == PREFIX_SAMPLES, "CROSS176_EXACT_FROZEN_PREFIX_TOTALS")
    return proofs


def predecessors(allow_self=False):
    try:
        previous = retained()
        chain = handoff.ready(previous, prior.process_identity)
    except handoff.Waiting as error:
        raise prior.NotReady(str(error)) from error
    live = availability(chain["lock"], prior.lock_state(), {os.getpid()} if allow_self else ())
    return {"prior_cross": previous, **chain}, live

