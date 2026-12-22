"""Replay real Wave28 evidence without creating slots, touching the lock, or starting production."""

from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import board096_v3 as candidate

b, pair = candidate.legacy, candidate.pair
pin, doc = b.pin, b.doc


def refusal(cases, name, call, expected):
    try:
        call()
    except (ValueError, OSError, b.prior.NotReady) as error:
        assert str(error) == expected, (name, str(error), expected)
        cases[name] = str(error)
    else:
        raise AssertionError(f"{name} unexpectedly passed")


class MemorySlot:
    """Provides path identity to the original authorize function without a filesystem slot."""

    path = candidate.SLOT

    def is_file(self):
        return True

    def resolve(self):
        return self.path

    def __eq__(self, other):
        return self.path == other


def reference(path, body):
    raw = (json.dumps(body, ensure_ascii=False, indent=2) + "\n").encode()
    return {"path": str(path), "sha256": sha256(raw).hexdigest(), "bytes": len(raw)}


def memory_authorizer(contract, slot, moment):
    source = MemorySlot()
    slot_ref = reference(source.path, slot)
    contract_ref = reference(candidate.CONTRACT, contract)

    def memory_pin(path):
        return slot_ref if path is source else contract_ref if path == candidate.CONTRACT else pin(path)

    def memory_doc(ref):
        if ref == slot_ref:
            return slot
        if ref == contract_ref:
            return contract
        return doc(ref)

    seal = b.adapt(candidate.sealed_contract, pin=memory_pin, doc=memory_doc)
    # Only the Cross header clock is simulated. Observed PIDs and inode come from the normal probe.
    class ReplayClock:
        COORDINATOR = b.prior.COORDINATOR
        now = staticmethod(lambda: moment.isoformat())
        lock_state = staticmethod(b.prior.lock_state)

    check = b.adapt(candidate.authorize, SLOT=source, pin=memory_pin, doc=memory_doc, sealed_contract=seal,
                    prior=ReplayClock())
    return check, slot_ref["sha256"]


def main():
    def prevent_effects(event, args):
        if event in {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink", "os.rmdir",
                     "os.chmod", "os.chown", "os.truncate", "os.utime", "os.kill", "os.killpg",
                     "os.system", "os.exec", "os.posix_spawn", "socket.connect"}:
            raise PermissionError(f"READ_ONLY_REPLAY_EXCLUDED_EFFECT: {event}")
        b.ready.metadata.prevent_effects(event, args)

    sys.addaudithook(prevent_effects)
    dispatch = pair.MONTH / "controller_dispatch/moderator_after_fiscal201812_201901"
    handoff = pin(dispatch / "CROSS096_INPUT.json")
    actual = doc(handoff)
    contract = candidate.contract_body(handoff)
    previous = doc(contract["previous_contract"])
    current = b.prior.lock_state()
    initial_slot_paths = {str(path): path.exists() for path in (b.SLOT, candidate.SLOT, candidate.CONTRACT, b.NATIVE)}
    cases = {}
    refusal(cases, "legacy_real_input", lambda: b.fiscal_predecessor(actual, previous, current),
            "FISCAL_RELEASE_OUTSIDE_REGISTERED_AREA")
    if not initial_slot_paths[str(candidate.SLOT)]:
        refusal(cases, "no_production_slot", lambda: candidate.authorize(None), "COORDINATOR_SLOT_MISSING")

    fiscal = candidate.fiscal_predecessor(actual, contract, current)
    pair_close = pair.verify(actual, current, fiscal)
    owner, order = candidate.publisher(actual, handoff, previous["fiscal_entry"])
    assert owner == dispatch
    wave28 = candidate.verify_original_pair_queue(order, current)
    official = doc(wave28["fiscal"]["formal_receipt"])
    assert official["official_months"] == 110 and official["repeat_added"] == 0
    assert fiscal <= pair_close
    result = doc(actual["pair_result"])
    parent = doc(actual["pair_parent_wait"])
    terminals = {role: {"task": order["pair"][index], "actual_exit": result["waits"][role]["native_exit"],
                        "independent_check": result["business"][role]["coverage"]}
                 for index, role in enumerate(("daily", "month"))}

    alt = b.ready.FISCAL / "moderator_native_launch/MODERATOR_SAME_LOCK_RELEASE.json"
    from predecessors064 import pointer
    for label, path in (("fiscal_release", alt), ("fiscal_verification", b.ready.FISCAL / "VERIFICATION.json"),
                        ("another_publisher_row", dispatch / "PREDECESSOR_02.json")):
        changed = actual | {"fiscal_terminal": pin(path)}
        refusal(cases, "legacy_replacement_" + label, lambda: b.fiscal_predecessor(changed, previous, current),
                "FISCAL_ACTUAL_WAIT_WRONG_REGISTERED_OWNER")
        refusal(cases, "pair_replacement_" + label, lambda: pair.verify(changed, current, fiscal),
                "PAIR_MUST_USE_THIS_FISCAL_TERMINAL")

    relocated = actual["fiscal_terminal"] | {"path": str(pair.MONTH / "PREDECESSOR_03.json")}
    refusal(cases, "same_digest_changed_path",
            lambda: candidate.fiscal_predecessor(actual | {"fiscal_terminal": relocated}, contract, current),
            "ACTUAL_PREDECESSOR_PATH_MISMATCH: fiscal_terminal")
    aliased = actual["fiscal_terminal"] | {"path": str(dispatch / ".." / dispatch.name / "PREDECESSOR_03.json")}
    refusal(cases, "noncanonical_fiscal_path",
            lambda: candidate.fiscal_predecessor(actual | {"fiscal_terminal": aliased}, contract, current),
            "ACTUAL_PREDECESSOR_PATH_MISMATCH: fiscal_terminal")
    refusal(cases, "wrong_fiscal_parent",
            lambda: candidate.publisher(actual, handoff, previous["fiscal_entry"] | {"pid": order["controller_pid"]}),
            "PAIR096_FISCAL_ROW_WRONG_PARENT")
    refusal(cases, "different_fiscal_pointer",
            lambda: candidate.fiscal_predecessor(actual | {"fiscal_terminal": pin(dispatch / "PREDECESSOR_02.json")},
                                                 contract, current),
            "ACTUAL_PREDECESSOR_PATH_MISMATCH: fiscal_terminal")
    different_digest = actual["fiscal_terminal"] | {"sha256": "0" * 64}
    try:
        pointer({"fiscal_terminal": different_digest}, "fiscal_terminal", dispatch)
    except (ValueError, OSError, b.prior.NotReady) as error:
        reason = str(error)
    else:
        raise AssertionError("original pointer unexpectedly accepted a different digest")
    refusal(cases, "wrong_fiscal_digest",
            lambda: candidate.fiscal_predecessor(actual | {"fiscal_terminal": different_digest}, contract, current),
            reason)
    prior_job = pair.MONTH.parent / "wave27/controller_runs/moderator_after_fiscal201810_11"
    refusal(cases, "wrong_pair_slot",
            lambda: candidate.fiscal_predecessor(actual | {"pair_joint_slot": pin(prior_job / "JOINT_SLOT.json")},
                                                 contract, current),
            "ACTUAL_PREDECESSOR_PATH_MISMATCH: pair_joint_slot")
    refusal(cases, "wrong_pair_wait_owner",
            lambda: candidate.fiscal_predecessor(actual | {"pair_parent_wait": pin(prior_job / "WAIT.json")},
                                                 contract, current),
            "ACTUAL_PREDECESSOR_PATH_MISMATCH: pair_parent_wait")
    refusal(cases, "wrong_completion_handoff",
            lambda: candidate.fiscal_predecessor(actual, contract | {"pair_handoff": pin(dispatch / "PREDECESSOR_03.json")},
                                                 current),
            "PAIR096_EXACT_COMPLETION_HANDOFF_REQUIRED")
    refusal(cases, "wrong_live_inode",
            lambda: candidate.fiscal_predecessor(actual, contract, current | {"inode": current["inode"] + 1}),
            "FISCAL_TERMINAL_SCOPE_OR_ORDER_MISMATCH")
    refusal(cases, "fiscal_parent_still_holds",
            lambda: candidate.fiscal_predecessor(actual, contract,
                   current | {"observed_open_pids": [previous["fiscal_entry"]["pid"]]}),
            "ORIGINAL_PREDECESSOR_STILL_HOLDS_LEASE " + b.ready.FISCAL_SCOPE)
    refusal(cases, "pair_parent_still_holds",
            lambda: pair.verify(actual, current | {"observed_open_pids": [order["controller_pid"]]}, fiscal),
            "ORIGINAL_PREDECESSOR_STILL_HOLDS_LEASE daily59+month36")
    early_start = datetime.fromisoformat(official["at"]) - timedelta(microseconds=1)
    refusal(cases, "original_queue_formal_cutoff",
            lambda: candidate.verify_original_pair_queue(order | {"start_at": early_start.isoformat()}, current),
            "ACTUAL_PREDECESSOR_TIME_ORDER")

    start = pair_close + timedelta(seconds=1)
    end = start + timedelta(minutes=1)
    check_slot = actual | dict(issuer_chat=b.prior.COORDINATOR, decision="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
                              task=b.TASK, output_owner=str(b.OWNER), launcher=pin(candidate.ENTRY),
                              prepared_plan=pin(b.PLAN), continuation_contract=reference(candidate.CONTRACT, contract),
                              start_at=start.isoformat(), end_at=end.isoformat())
    check, digest = memory_authorizer(contract, check_slot, start)
    authorized = check(digest)
    assert all(authorized[k] == current[k] for k in ("path", "device", "inode"))
    refusal(cases, "wrong_cross_slot_digest", lambda: check("0" * 64), "COORDINATOR_SLOT_HASH_MISMATCH")
    expired, expired_digest = memory_authorizer(contract, check_slot, end)
    refusal(cases, "at_cross_slot_deadline", lambda: expired(expired_digest), "OUTSIDE_EXACT_SLOT")
    v2_slot, v2_digest = memory_authorizer(contract, check_slot | {"launcher": previous["launcher"]}, start)
    refusal(cases, "old_entry_in_v3_slot", lambda: v2_slot(v2_digest), "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE")
    v2_contract, v2_contract_digest = memory_authorizer(
        contract, check_slot | {"continuation_contract": contract["previous_contract"]}, start)
    refusal(cases, "old_contract_in_v3_slot", lambda: v2_contract(v2_contract_digest),
            "EXACT_CURRENT_CONTINUATION_CONTRACT_REQUIRED")
    wrong_queue, wrong_queue_digest = memory_authorizer(contract, check_slot | {"queue_order": b.ORDER}, start)
    refusal(cases, "wrong_cross_queue", lambda: wrong_queue(wrong_queue_digest), "CONTROLLER_MUST_CONFIRM_PAIR_POSITION")
    before_release = pair_close - timedelta(microseconds=1)
    early, early_digest = memory_authorizer(contract, check_slot | {"start_at": before_release.isoformat()}, start)
    refusal(cases, "cross_start_before_pair_release", lambda: early(early_digest), "PRIOR_RELEASE_MUST_PRECEDE_SLOT")

    readiness = b.prepare()
    assert len(readiness["retained"]) == 6 and readiness["retained_keys"] == 95706
    assert initial_slot_paths == {str(path): path.exists()
                                  for path in (b.SLOT, candidate.SLOT, candidate.CONTRACT, b.NATIVE)}
    assert contract["previous_contract"] == b.sealed_contract()
    assert handoff == pin(dispatch / "CROSS096_INPUT.json")
    print(json.dumps(dict(status="PASS_READ_ONLY_CROSS096_HANDOFF_REPLAY", observed_at=b.prior.now(),
                          contract_draft=contract, actual_handoff=actual, physical_lock_observation=current,
                          fiscal_close=fiscal.isoformat(), pair_close=pair_close.isoformat(),
                          original_queue=wave28, formal_months=official["official_months"],
                          formal_keys=official["official_keys"], retained_segments=len(readiness["retained"]),
                          joint_status=result["status"], joint_production=result["production"],
                          joint_parent_actual_exit=parent["native_exit"], joint_branches=terminals,
                          joint_shared_fd_closed=result["shared_fd_closed"], legacy_launcher=pin(b.ENTRY),
                          retained_keys=readiness["retained_keys"], retained_samples=readiness["retained_fixed_states"],
                          v3_authorize_in_memory_header=True, prior_artifact_presence=initial_slot_paths,
                          refusals=cases, audit_blocks_lock_open_flock_file_writes_and_native_processes=True),
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
