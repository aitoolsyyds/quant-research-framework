"""Assemble the controller handoff from actual observer and rehearsal receipts."""
import json
from pathlib import Path
from shlex import join
import sys

import accept_pair as pair


def main():
    A, R = pair.A, pair.R
    stage = A.read(R.STAGING)
    observer = pair.OBS.parent
    final = A.read(pair.OBS)
    watch = A.read(A.checked(final["terminal_observation"]))
    started = A.read(A.checked(watch["start"]))
    cash = A.read(pair.CASH)
    review = A.read(pair.REVIEW)
    tech_path = observer / "TECHNICAL_TRANSACTION_BYTE_REPLAY.json"
    tech = A.read(tech_path)
    assert tech["status"] == "PASS_ORIGINAL_TECHNICAL_PURE_TRANSACTION_EXACT_THREE_FILE_HASH_REPLAY"
    assert tech["actual_parent_publication_failure"] == final["parent_publication_failure"]
    assert tech["scope"] == pair.TASK and tech["simulated_original_changes_replay_added"] == []
    binding_ref = A.pin(pair.BINDING)
    review_ref = A.pin(pair.REVIEW)
    assert review["binding"] == binding_ref and review["scope"] == pair.TASK
    assert review["adoption_code"] == A.pin(pair.HOME / "accept_pair.py")
    assert review["status"] == "PASS_ORIGINAL_JOURNAL_PRIVATE_INTERRUPTION_RECOVERY_AND_REBASE"
    assert pair.native_evidence() == (A.pin(pair.OBS), final["production_verification"], A.pin(pair.CASH))
    python = str(A.PYTHON)
    args = [
        ("observe", observer, "observe_existing.py", "observe.exit", 1, ["--wait", "3600"]),
        ("terminal_recovery", observer, "recover_terminal.py", "recover_terminal.exit", 0, []),
        ("cashflow_and_clocks", observer, "check_cashflow_and_clocks.py", "cashflow_readback.exit", 0, []),
        ("technical_byte_delta", observer, "verify_technical_byte_delta.py", "technical_byte_delta.exit", 0, []),
        ("private_transactions", pair.HOME, "accept_pair.py", "review.exit", 0, ["review"]),
        ("review_readback", pair.HOME, "accept_pair.py", "review_readback.exit", 0, ["review"]),
    ]
    execution = {}
    for label, directory, program, exit_name, rc, tail in args:
        code, result = directory / program, directory / exit_name
        assert int(result.read_text()) == rc
        execution[label] = {
            "argv": [python, "-B", "-u", str(code), *tail],
            "exit_code": rc, "exit_receipt": A.pin(result), "program": A.pin(code),
            "log": A.pin(result.with_suffix(".log")),
        }
    assert json.loads((pair.HOME / "review_readback.log").read_text()) == review_ref
    expected_boundary = (pair.L.EVENTS, pair.L.PROGRESS)
    assert tuple(t["boundary_file"] for t in review["trials"]) == expected_boundary
    rehearsal = []
    for trial in review["trials"]:
        waited = A.read(A.checked(trial["native_exit"]))
        assert waited["returncode"] == 86 and trial["recovered"] == [pair.TASK]
        assert trial["repeat_added"] == 0 and trial["fiscal_total_after"] == list(pair.EXPECTED)
        rehearsal.append(trial | {"observed_child_argv": waited["argv"], "observed_child_exit_code": 86})

    formal_argv = [python, "-B", "-u", str(pair.HOME / "accept_pair.py"),
                   "post", binding_ref["sha256"], review_ref["sha256"]]
    parent_terminal = {}
    for path_str in sys.argv[1:]:
        path = Path(path_str).resolve()
        assert path.parent in {pair.WAVE / "moderator_native_handoff_1557",
                               pair.WAVE / "moderator_fiscal_custody_1606"}
        record = A.read(path)
        parent_terminal[path.name] = A.pin(path)
        assert isinstance(record, dict)
    answer = {
        "status": "ISSUES", "at": A.now(), "scope": pair.TASK, "periods": list(pair.PERIODS),
        "independent_readback_and_original_journal_private_rehearsal": "PASS",
        "issue": "The original parent exited 1 before publishing because an unrelated PRICE265 acceptance appended to the shared ledger. Independently recovered evidence is scoped and stored separately.",
        "clickup_task_keys": ["02:F03-03"], "cwd": str(A.ROOT), "execution": execution,
        "native": final["native"], "actual_parent": final["parent_identity"],
        "actual_parent_native_exit": final["parent_native_exit"],
        "actual_parent_own_wait": final["parent_wait"],
        "original_native_proof_published_under_shared_flock": False,
        "parent_start_sources": [started["controller_native_launch"], started["independent_parent_custody"]],
        "parent_own_and_custody_terminal_receipts": parent_terminal,
        "this_attempt_released_shared_lock": final["this_attempt_released_shared_lock"],
        "lock": final["lock"], "lock_openers_after": final["lock_openers_after_this_attempt"],
        "inputs": {
            "staging": final["frozen_controls"], "policy": stage["policy"], "expected": stage["expected"],
            "actual_admission": final["actual_admission"], "controller_order": final["actual_controller_order"],
            "predecessor_technical_receipts": final["actual_technical_predecessor"],
            "original_comparator": stage["comparator"], "previous_fiscal_receipt": A.read(pair.BINDING)["prior_formal_receipts"],
            "prepared_and_sample_boundary": final["prepared_and_sample_boundary"],
        },
        "deliverables": {
            "recovered_production_verification": final["production_verification"], "observer_final": A.pin(pair.OBS),
            "parent_publication_failure_and_technical_delta": final["parent_publication_failure"],
            "original_technical_transaction_exact_byte_replay": A.pin(tech_path),
            "cashflow_and_clocks": A.pin(pair.CASH), "binding": binding_ref, "private_review": review_ref,
            "adoption_runner": review["adoption_code"], "original_journal": review["original_journal_code"],
        },
        "verification": {
            "keys_total": final["keys"], "committed_buckets": final["committed_buckets"],
            "parquet_files": final["parquet_files"], "samples_by_period": final["fixed_sample_readback"],
            "sample_differences": final["prespecified_differences"],
            "cashflows_by_period": {k: v["cash_flow_cases"] for k, v in cash["months"].items()},
            "modeled_clocks_by_period": {k: v["check_counts"] for k, v in cash["months"].items()},
            "private_journal_trials": rehearsal,
            "private_other_axis_rebase": review["future_other_axis_fixture"],
            "fiscal_only_baseline": {"months": 102, "keys": 39_225_384},
            "expected_after_formal": {"months": 104, "keys": 39_990_834, "planned_months": 192},
        },
        "formal_controller_command": {
            "cwd": str(A.ROOT), "argv": formal_argv, "shell": join(formal_argv),
            "receipt": str(pair.HOME / "FORMAL_ACCEPTANCE.json"), "executed_by_observer": False,
        },
        "retained_technical_byte_replay_attempt1": {
            "log": A.pin(observer / "technical_byte_delta.attempt1.log"),
            "exit_receipt": A.pin(observer / "technical_byte_delta.attempt1.exit"),
            "reason": "The failed comparison used the event's sorted record order for the insertion-ordered progress wire format. The passing retry used the independently identified original field order.",
        },
        "formal_ledger_written": False, "production_restarted": False, "shared_heavy_flock_acquired": False,
        "limitations": {"actual_vendor_publication_timestamps_verified": False,
                        "all_key_values_independently_recomputed": False},
        "remaining": ["Controller independently reviews the scoped evidence recovery route and may use it to execute the original formal transaction.",
                      "Publish the new collector route through the controller so later waves can read the new formal pair."],
    }
    print(json.dumps(pair.save(pair.HOME / "RESULT.json", answer), ensure_ascii=False))


if __name__ == "__main__":
    main()
