"""Read run receipts and verify that the two-owner evidence is ready for handoff."""
import ast
from datetime import datetime
import difflib
from pathlib import Path
import subprocess
import sys

import audit as a


def run():
    first, second, check = sys.argv[1:]
    for name in (first, second, check):
        a.need(Path(name).name == name and (a.HERE / name).is_dir(), "EXACT_LOCAL_EVIDENCE_ROOT")
    pre = a.doc(a.HERE / "PREFLIGHT.json")
    case = pre["case"]
    check_exit = a.pin(a.HERE / f"{check}.exit")
    a.need(a.read(check_exit["path"], check_exit).strip() == b"0", "ACTUAL_B_EXIT_ZERO")
    report_path = a.HERE / check / "MIXED_B_COMPARISON.json"
    report_pin = a.pin(report_path)
    report = a.checked(report_pin)
    b = report["whole_year"]
    a.need(report["status"] == "PASS_PRIVATE_MIXED_SOURCE_FULL_B_COMPARISON_CANDIDATE_ONLY"
           and (b["full_keys"], b["numerical_keys"]) == (a.FULL_KEYS, a.SAMPLES)
           and not b["structural_differences"] and not b["independent_sample_differences"]
           and set(report["sample_keys_in_new_parts"]) == set(a.TAGS)
           and report["official_B_receipt"] is False and report["formal_credit_delta"] == 0,
           "ANNUAL_B_REPORT_CLOSURE")
    old_pins = [case[k] for k in ("scope_ref", "plan", "compute_binding", "native_attempt_stamp")]
    old_pins += [*case["parts"].values(), *case["wire_verified_files"]]
    a.ALLOW_BODY.update(Path(p["path"]) for p in case["wire_verified_files"])
    for ref in old_pins:
        a.read(ref["path"], ref)
    a.need({p.name for p in (a.OUT / "baseline").iterdir()} == set(case["parts"])
           and not (a.ATTEMPT / "exit.json").exists(), "ORIGINAL_OWNER_AND_TERMINAL_UNCHANGED")
    protected = a.doc(a.HERE / "NATIVE_ENTRY_READBACK_002.json")
    for ref in protected["original_launch_pins"]:
        a.read(ref["path"], ref)
    process = subprocess.run(["ps", "-p", "45917", "-o", "pid=,ppid=,pgid=,stat=,start="],
                             capture_output=True, text=True, timeout=10, check=True)
    a.need(process.stdout.split()[3].startswith("T"), "ORIGINAL_PROCESS_STILL_STOPPED")

    attempts = {}
    for label, exit_field in ((first, "first_private_compute_exit"), (second, "private_compute_exit")):
        exit_ref = a.pin(a.HERE / f"{label}.exit.json")
        native = a.checked(exit_ref)
        launch = a.doc(a.HERE / label / "STARTED.json")
        metrics = a.doc(a.HERE / label / "RESOURCE.json")
        output = a.HERE / label / "new_output"
        product_pin = a.pin(output / "CANDIDATE_OUTPUT.json")
        product = a.checked(product_pin)
        note = a.checked(product["invocation"])
        disk_used = sum(p.stat().st_size for p in output.rglob("*") if p.is_file())
        resource = pre["provenance"]["resource"]["compute"]
        a.need(exit_ref == report[exit_field] and native["exit"] == 0 and native["reason"] is None
               and note["pid"] == native["pid"] == metrics["pid"] == launch["pid"]
               and disk_used <= resource["output_bytes"]
               and max(native["peak_group_rss_sampled"], metrics["peak_rss_bytes"]) < resource["rss_bytes"]
               and metrics["read_windows"] == metrics["allowed_windows"] == len(pre["approved_windows"])
               and not metrics["refused_open_paths"] and note["original_quote_opens"] == 0,
               "REAL_WORKER_EXIT_RESOURCE_AND_INPUTS:" + label)
        exact_inputs = {(x["path"], x["cache_rg"]): x["logical_hash"] for x in note["owned_native_events"]}
        a.need(exact_inputs == {(x["path"], x["cache_rg"]): x["sha256"] for x in pre["approved_windows"]},
               "MATCHED_PHYSICAL_DECODE_GROUP_DIGESTS:" + label)
        attempts[label] = {
            "exit_receipt": exit_ref, "resource": a.pin(a.HERE / label / "RESOURCE.json"),
            "candidate_result": product_pin, "pid": native["pid"], "exit": native["exit"],
            "elapsed_seconds": native["elapsed_seconds"], "process_peak_rss": metrics["peak_rss_bytes"],
            "sampled_peak_group_rss": native["peak_group_rss_sampled"], "output_bytes": disk_used,
            "groups": len(exact_inputs), "cache_part_files": len({path for path, _ in exact_inputs}),
            "cache_physical_bytes": note["owned_cache_encoded_bytes"],
            "cache_arrow_bytes": note["owned_cache_arrow_bytes"],
            "source_rows_decoded": sum(x["observed_rows"] for x in note["owned_native_events"]),
            "source_rows_used_after_cap": sum(x["selected_rows"] for x in note["owned_native_events"]),
            "source_rows_clipped": sum(x["excluded_after_native_cap"] for x in note["owned_native_events"]),
            "frozen_reference_bytes": note["reference_cache_bytes"],
            "original_quote_opens": note["original_quote_opens"],
        }
    result = a.checked(report["private_compute_output"])
    a.need(result["nonce"] == second, "COMPARISON_USES_SECOND_CONFIRMED_RUN")
    start = a.doc(a.HERE / second / "STARTED.json")
    source = a.read(start["original_launcher"]["path"], start["original_launcher"]).decode()
    node, = [n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "run_phase"]
    frozen_dispatch = ast.get_source_segment(source, node) + "\n"
    private_dispatch = a.read(result["candidate_dispatch"]["path"], result["candidate_dispatch"]).decode()
    diff_path = a.HERE / "A92_DISPATCH.diff"
    with diff_path.open("x") as handle:
        handle.writelines(difflib.unified_diff(frozen_dispatch.splitlines(keepends=True),
                                               private_dispatch.splitlines(keepends=True),
                                               fromfile="frozen_A92_run_phase", tofile="private_run_phase"))
    joined = {}
    for pin in result["new_commits"]:
        commit = a.checked(pin)
        tag = commit["part"]
        replay = report["deterministic_two_block_rerun"][tag]
        joined[tag] = dict(commit=pin, states=commit["states"], keys=commit["keys"],
                           canonical_rows_sha256=commit["plain_sha256"], key_sha256=commit["key_sha256"],
                           two_run_byte_identical_parquet_files=replay["identical_parquet_bodies"],
                           original_B_sample_keys=report["sample_keys_in_new_parts"][tag])
    a.need(set(joined) == set(a.TAGS) and sum(p["keys"] for p in joined.values()) == a.NEW_KEYS,
           "MISSING_PARTS_COMPLETE")
    b_metrics = a.doc(a.HERE / check / "RESOURCE.json")
    a.need(b_metrics["peak_rss_bytes"] < a.CAP and not b_metrics["denied"], "B_RESOURCE_AND_AUDITED_OPENS")
    a.record(a.HERE / "RESULT.json", dict(
        status="MONTH61_54_2019_PRIVATE_RECOVERY_REPLAY_AND_FROZEN_B_CHECK_PASSED",
        scope=a.SID, completed_local=datetime.now().astimezone().isoformat(),
        deliverable=str(a.HERE / second / "new_output"),
        retained_parts=len(case["parts"]), retained_keys=a.OLD_KEYS, new_keys=a.NEW_KEYS,
        retained_pins_rechecked=len(old_pins), original_parquet_files=len(case["wire_verified_files"]),
        new_parts=joined, whole_year_parts=len(b["part_receipts"]), whole_year_keys=b["full_keys"],
        whole_year_states=b["all_states"], frozen_B_samples=b["numerical_keys"],
        frozen_B_sample_states=b["actual_sample_states"], original_B_maximum_sample_abs_error=b["maximum_sample_abs_error"],
        original_B_finite_exact_bits=b["exact_sample_finite_bits"],
        actual_runs=attempts, comparison_exit=check_exit, comparison=report_pin,
        comparison_resources=a.pin(a.HERE / check / "RESOURCE.json"),
        comparison_exact_file_opens=len(report["exact_mixed_data_reads"]),
        original_process_status_at_end=process.stdout.strip(),
        original_check_refusal=protected["check_native_terminal"], original_terminal_observed=False,
        original_B_single_owner_failures=report["original_B_wrapper_single_owner_rejections"],
        official_B_receipt=False, formal_credit_delta=0,
        official_admission_pending=[
            "Supported ownership and acceptance contract for both independent roots",
            "Real accepted native producer/check terminal witnesses bound to the applicable acceptance route",
            "Independent central acceptance and formal ledger transaction",
        ],
        preflight=a.pin(a.HERE / "PREFLIGHT.json"), original_entry=a.pin(a.HERE / "NATIVE_ENTRY_READBACK_002.json"),
        candidate_dispatch_delta=a.pin(diff_path),
        effective_experience={"release": "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                              "revision": 1, "applied": ["BASE-RESPONSE-STYLE"]}))
    print(f"Verified handoff for {a.FULL_KEYS} annual keys and {a.SAMPLES} frozen samples")


if __name__ == "__main__":
    sys.addaudithook(a.audit)
    run()
