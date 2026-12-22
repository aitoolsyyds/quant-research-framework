"""Assemble the observer's handoff from real receipts and immutable evidence."""
import json
from pathlib import Path

import observe_existing as observer

pair, A = observer.p, observer.A
HOME = Path(__file__).resolve().parent


def pinned_if_present(path):
    return A.pin(path) if path.is_file() else None


def exit_command(code, exit_stem, log_stem=None, args=()):
    exit_file = HOME / f"{exit_stem}.exit"
    return {"argv": [str(A.PYTHON), "-B", "-u", str(HOME / code), *args],
            "exit_code": int(exit_file.read_text()) if exit_file.is_file() else None,
            "exit_receipt": pinned_if_present(exit_file),
            "log": pinned_if_present(HOME / f"{log_stem or exit_stem}.log")}


def original_phase(role):
    exit_path = pair.RUN / f"{role}.exit.json"
    if not exit_path.is_file():
        return {"exit_code": None, "exit_receipt": None,
                "launch": pinned_if_present(pair.RUN / f"{role}.launch.json")}
    body = A.read(exit_path)
    return {"pid": body["pid"], "argv": body["argv"], "exit_code": body["exit_code"],
            "exit_source": body["source"], "exit_receipt": A.pin(exit_path),
            "launch": A.pin(pair.RUN / f"{role}.launch.json"),
            "identity": A.pin(pair.RUN / f"{role}.identity.json"),
            "log": pinned_if_present(pair.RUN / f"{role}.log")}


def main():
    watch = exit_command("observe_existing.py", "observe", args=("--wait", "3600"))
    terminal_readback = exit_command("verify_terminal.py", "terminal_verify")
    next_preflight = exit_command("prepare_next.py", "prepare_next")
    sample_pretest = exit_command("verify_terminal.py", "observer_sample_pretest", args=("--sample-keys-only",))
    original = {role: original_phase(role) for role in ("compute", "check")}
    final = HOME / "FINAL_VERIFICATION.json"
    followup = HOME / "NEXT_CANDIDATE.json"
    terminal = HOME / "TERMINAL_OBSERVATION.json"
    parallel_result = HOME / "parallel_audit/RESULT.json"
    early_candidate = HOME / "early_b_candidate/RESULT.json"
    original_overlap = HOME / "early_b_candidate/ORIGINAL_NATIVE_OVERLAP_READBACK.json"
    passed = (watch["exit_code"] == terminal_readback["exit_code"] == next_preflight["exit_code"]
              == sample_pretest["exit_code"] == 0 and all(phase["exit_code"] == 0 for phase in original.values())
              and final.is_file() and followup.is_file() and terminal.is_file()
              and parallel_result.is_file() and A.read(parallel_result)["status"] == "PASS"
              and early_candidate.is_file() and A.read(early_candidate)["status"] == "PASS"
              and original_overlap.is_file())
    native = A.read(final) if final.is_file() else None
    nxt = A.read(followup) if followup.is_file() else None
    if passed:
        assert native["keys"] == pair.KEYS and native["parquet_files"] == 896
        assert native["committed_buckets"] == dict.fromkeys(pair.PERIODS, 64)
        assert native["prespecified_differences"] == 0 and native["this_attempt_released_shared_lock"]
        assert sum(row["keys"] for row in native["fixed_sample_readback"].values()) == 5832
        assert nxt["first_missing_after_observed_attempt"] == "201804" and nxt["keys"] == 757026

    handoff = {
        "status": "PASS" if passed else "ISSUES", "at": A.now(),
        "scope": pair.SCOPE, "working_directory": str(A.ROOT), "output_directory_owned_by_this_chat": str(HOME),
        "controller_chat": "REF_REDACTED",
        "clickup_keys": ["02:F03-03"], "clickup_task_id": "14znrcgtw53",
        "production_native_commands": original,
        "local_commands": {"observer": watch, "terminal_verify": terminal_readback,
                           "next_candidate_metadata": next_preflight, "sample_key_pretest": sample_pretest,
                           "original_early_b_overlap_posthoc": exit_command(
                               "early_b_candidate/audit_original_overlap.py", "original_overlap"),
                           "next_original_preflight": A.read(HOME / "NEXT_NATIVE_PREFLIGHT_EXIT.json")
                               if (HOME / "NEXT_NATIVE_PREFLIGHT_EXIT.json").is_file() else None},
        "local_diagnostics": {"observer_first_attempt": exit_command("observe_existing.py", "observe-attempt1",
                                                                    args=("--wait", "3600")),
                              "observer_first_attempt_resolution": "fixed argv prefix length from five to six",
                              "sample_pretest_first_attempt": exit_command("verify_terminal.py",
                                    "observer_sample_pretest-attempt1", args=("--sample-keys-only",)),
                              "sample_pretest_first_attempt_resolution":
                                 "digest uses original security, source, period and component serialization",
                              "terminal_readback_first_attempt": exit_command("verify_terminal.py",
                                    "terminal_verify-attempt1"),
                              "terminal_readback_first_attempt_resolution":
                                 "compare the entire legacy group to its frozen process snapshot and check the three stopped PIDs explicitly"},
        "delivered": {"observed_start": pinned_if_present(HOME / "OBSERVED_START.json"),
                      "terminal_observation": pinned_if_present(terminal),
                      "read_only_all_files_and_samples": pinned_if_present(final),
                      "next_candidate": pinned_if_present(followup),
                      "parallel_boundary_audit": pinned_if_present(parallel_result),
                      "early_b_candidate": pinned_if_present(early_candidate),
                      "original_early_b_overlap_posthoc": pinned_if_present(original_overlap),
                      "observer_code": A.pin(HOME / "observe_existing.py"),
                      "next_candidate_code": A.pin(HOME / "prepare_next.py"),
                      "terminal_readback_code": A.pin(HOME / "verify_terminal.py"),
                      "assemble_code": A.pin(Path(__file__).resolve())},
        "input_proofs": {"staging": A.pin(pair.STAGING), "native_verification": pinned_if_present(
            pair.HOME / "VERIFICATION.json"), "controller_release": A.pin(pair.HOME / "MODERATOR_CONTROLLER_ORDER.json")},
        "business_evidence": {"current": None if native is None else {
            "keys": native["keys"], "keys_by_month": {p: n["keys"] for p, n in native["structure"].items()},
            "parquet_files": native["parquet_files"], "committed_buckets_by_month": native["committed_buckets"],
            "fixed_cases_by_month": {p: n["keys"] for p, n in native["fixed_sample_readback"].items()},
            "fixed_differences": native["prespecified_differences"],
            "shared_lock_released_by_observed_processes": native["this_attempt_released_shared_lock"],
            "frozen_io": native["prepared_and_sample_boundary"],
            "pre_posting_official_months": native["official_baseline_from_runner"]["official_months"],
            "pre_posting_official_keys": native["official_baseline_from_runner"]["official_keys"]},
                              "next": None if nxt is None else {"scope": nxt["target"], "keys": nxt["keys"],
            "fixed_cases": nxt["fixed_b_cases"], "original_state": nxt["scheduler_row"]["state"],
            "prepared_bodies_opened": nxt["prepared_bodies_opened"], "ready_for_activation": nxt["ready_for_activation"]}},
        "outer_parent_exit": {"pid": observer.PARENT, "process_ended": bool(terminal.is_file()),
                              "numeric_exit_code": None, "source": "controller owns the outer wait receipt"},
        "effects": {"production_restarted": False, "formal_posted": False, "clickup_updated": False,
                    "shared_lock_claimed": False, "legacy_process_actions": False},
        "remaining": ["controller owns formal adoption and any new run authorization",
                      "full-key independent arithmetic and actual historical publication timestamps are outside verified coverage",
                      "early B opt-in is locally rehearsed; it has not been used by native production"],
    }
    A.save(HOME / "RESULT.json", handoff)
    print(json.dumps({"result": A.pin(HOME / "RESULT.json"), "status": handoff["status"]}, ensure_ascii=False))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
