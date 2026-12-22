"""Cross096 continuation for the completed Wave28 pair, using the original launcher."""

from pathlib import Path
from runpy import run_path
import sys

import board096 as legacy
import pair096 as pair
from predecessors064 import pointer

doc, need, pin = legacy.doc, legacy.need, legacy.pin
ENTRY = Path(__file__).resolve()
CONTRACT = legacy.HERE / "CONTINUATION_096_104_V3.json"
SLOT = legacy.HERE / "COORDINATOR_SLOT_V3.json"
HANDOFF_FIELDS = ("queue_order", "pair_disposition", "fiscal_terminal", *pair.FIELDS)


def contract_body(handoff_ref):
    return dict(schema="CROSS096_COMPLETED_PAIR_CONTINUATION_V3", launcher=pin(ENTRY),
                previous_contract=legacy.sealed_contract(), pair_handoff=handoff_ref, slot_path=str(SLOT))


def sealed_contract():
    need(CONTRACT.resolve() == CONTRACT, "CROSS096_V3_CONTRACT_PATH_MISMATCH")
    ref = pin(CONTRACT)
    body = doc(ref)
    need(body == contract_body(body["pair_handoff"]), "CROSS096_V3_CONTRACT_BINDING_DRIFT")
    return ref


def publisher(slot, handoff_ref, fiscal_entry):
    root = pair.MONTH / "controller_runs"
    result_ref, _ = pointer(slot, "pair_result", root, "RESULT.json")
    job = Path(result_ref["path"]).parent
    need(job.parent == root, "PAIR096_RESULT_JOB_REQUIRED")
    slot_ref, order = pointer(slot, "pair_joint_slot", job, "JOINT_SLOT.json")
    wait_ref, wait = pointer(slot, "pair_parent_wait", job, "WAIT.json")
    need(Path(slot_ref["path"]).parent == Path(wait_ref["path"]).parent == job,
         "PAIR096_SLOT_AND_WAIT_WRONG_JOB")
    need((job / "JOINT_SLOT.sha256").read_text().strip() == slot_ref["sha256"],
         "PAIR096_SIGNED_JOINT_SLOT_MISMATCH")

    dispatch = pair.MONTH / "controller_dispatch" / job.name
    release_ref, release = pointer(slot, "pair_same_lock_release", dispatch, "JOINT_SAME_LOCK_RELEASE.json")
    need(Path(release_ref["path"]).parent == dispatch and release["native_parent_wait"] == wait_ref
         and wait["controller_result"] == result_ref and wait["pid"] == order["controller_pid"]
         and wait["stdout"] == pin(dispatch / "joint.stdout") and wait["stderr"] == pin(dispatch / "joint.stderr"),
         "PAIR096_COMPLETION_WRONG_PUBLISHER")

    rows = [(index, row) for index, row in enumerate(order["predecessors"], 1)
            if row["scope"] == legacy.ready.FISCAL_SCOPE]
    need(len(rows) == 1, "PAIR096_EXACTLY_ONE_FISCAL_ROW_REQUIRED")
    index, row = rows[0]
    need({key: row[key] for key in ("scope", "pid", "identity")} == fiscal_entry,
         "PAIR096_FISCAL_ROW_WRONG_PARENT")
    fiscal_ref, _ = pointer(slot, "fiscal_terminal", dispatch, f"PREDECESSOR_{index:02}.json")
    need(Path(fiscal_ref["path"]).parent == dispatch and row["verified_terminal_and_release"] == fiscal_ref,
         "PAIR_MUST_USE_THIS_FISCAL_TERMINAL")
    handoff_path = dispatch / "CROSS096_INPUT.json"
    need(handoff_path.resolve() == handoff_path and handoff_ref == pin(handoff_path)
         and doc(handoff_ref) == {key: slot[key] for key in HANDOFF_FIELDS},
         "PAIR096_EXACT_COMPLETION_HANDOFF_REQUIRED")
    return dispatch, order


def verify_original_pair_queue(order, live):
    release_path = pair.MONTH / "RELEASE.json"
    need(order["release"] == pin(release_path), "PAIR096_EXACT_WAVE28_RELEASE_REQUIRED")
    files = doc(order["release"])["files"]
    for name in ("queue_next.py", "production_binding.py"):
        path = pair.MONTH / name
        need(path.resolve() == path and files[name] == pin(path), "PAIR096_WAVE28_QUEUE_CODE_DRIFT")
    sys.path.insert(0, str(pair.MONTH))
    try:
        validate = run_path(files["queue_next.py"]["path"])["validate"]
    finally:
        sys.path.remove(str(pair.MONTH))
    context = doc(order["contract"])["queue"]
    return validate(order, context, legacy.prior.process_identity, live["observed_open_pids"])


def fiscal_predecessor(slot, contract, live):
    need(slot.get("pair_disposition") == "PAIR_RELEASED_BEFORE_CURRENT_SEGMENT"
         and slot.get("queue_order") == legacy.ORDER + [pair.PAIR], "CROSS096_V3_REQUIRES_COMPLETED_PAIR_FIRST")
    previous = doc(contract["previous_contract"])
    dispatch, order = publisher(slot, contract["pair_handoff"], previous["fiscal_entry"])
    close = legacy.adapt(legacy.fiscal_predecessor, HERE=dispatch)(slot, previous, live)
    verify_original_pair_queue(order, live)
    return close


def prepare(write=False):
    need(not write, "CROSS096_V3_CONTRACT_REQUIRES_CONTROLLER_REVIEW")
    ref = sealed_contract()
    return legacy.prepare() | {"continuation_contract": ref, "slot_present": SLOT.exists()}


authorize = legacy.adapt(legacy.authorize, ENTRY=ENTRY, SLOT=SLOT,
                         sealed_contract=sealed_contract, fiscal_predecessor=fiscal_predecessor)
main = legacy.adapt(legacy.main, ENTRY=ENTRY, SLOT=SLOT, authorize=authorize, prepare=prepare)

if __name__ == "__main__":
    need(ENTRY == legacy.HERE / ENTRY.name, "CROSS096_V3_REQUIRES_REVIEWED_INSTALL")
    raise SystemExit(main())
