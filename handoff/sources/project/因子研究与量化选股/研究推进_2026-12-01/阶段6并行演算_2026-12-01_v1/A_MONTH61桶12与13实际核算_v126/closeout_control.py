"""Freeze production control receipts without reopening output value bodies."""

from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
WAVE = HERE.parent / "A_MONTH61后续波次通用运行与03_04准备_v104"
OUT = WAVE / "runs/a122_b12_b13_2010_2025"
NATIVE = WAVE / "waves/b12_b13_2010_2025/a122_b12_b13_2010_2025/native"
PLAN = HERE.parent / "A_MONTH61桶12与13公开波次准备_v122/annual_binding_and_budget.json"


def control(path, expected=None):
    assert path.suffix == ".json" and path.name != "dependency_windows.json", path
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    assert expected is None or ref == expected, path
    return json.loads(raw), ref


def linked(ref):
    return control(Path(ref["path"]), ref)[0]


def save(name, data):
    path = HERE / name
    with path.open("x") as stream:
        stream.write(json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
    return control(path)[1]


def annual(native, row, ready_ref, index):
    label = row["job_id"]
    job = OUT / f"job_{label}"
    ready = linked(ready_ref)
    result = linked(ready["result"])
    manifest = linked(ready["manifest"])
    assert len(result["batches"]) == 1 and not manifest["raw_copies"]
    batch, = result["batches"]
    assert batch["job_id"] == native["year"] == label
    assert (batch["native_exit"], batch["pid"], batch["pty"]) == (native["exit"], native["pid"], native["pty"])
    assert not result["efficacy_started"] and not result["independent_numerical_acceptance"]
    assert linked(batch["native_scheduler_receipt"]) == native
    refs = {ref["path"]: ref for ref in batch["output_pins"]}
    assert len(refs) == len(batch["output_pins"])
    for name, ref in refs.items():
        path = Path(name)
        assert path.is_relative_to(Path(batch["run_path"])) and path.stat().st_size == ref["bytes"], path
    assert len(batch["commits"]) == len({row["part"] for row in batch["commits"]})
    states = Counter()
    keys = 0
    for row_commit in batch["commits"]:
        ticket_ref = row_commit["commit"]
        commit = linked(ticket_ref)
        assert refs[ticket_ref["path"]] == ticket_ref and commit["identity"] == batch["identity"]
        assert commit["part"] == row_commit["part"] and commit["key_sha256"] == row_commit["key_sha256"]
        assert commit["complete_wire_match"] and commit["result_origin"] == "REAL"
        keys += commit["keys"]
        states.update(commit["states"])
    assert keys == batch["actual_keys"] == sum(states.values()) and dict(states) == batch["states"]
    comparison = None
    if native["exit"] == 0:
        assert (keys, batch["key_sha256"]) == (row["formal_keys"], row["full_key_sha256"])
        assert batch["exact_planned_keys"] is True and len(batch["commits"]) == row["microbatches"]
        ticket, comparison = control(job / "comparison_ticket.json")
        assert ticket["status"] == "A104_COMPARISON_TICKET_UNDER_EXACT_WAVE"
        assert ticket["production_release_index"] == index and ticket["max_parallel_comparators"] == 1
        assert ticket["efficacy"] is False and ticket["bucket"] == row["bucket"]
        ticket_year, = ticket["years"]
        assert ticket_year["job_id"] == label and ticket_year["result_ready"] == ready_ref
        assert ticket_year["production_result"] == ready["result"] and ticket_year["manifest"] == ready["manifest"]
        assert {ref["path"] for ref in ticket["commits"]} == {c["commit"]["path"] for c in batch["commits"]}
    cases = []
    for evidence in batch["early_history_readback"]:
        assert evidence["actual_null_output_bits"] == 61
        cases.append({"job": label, "native": evidence["native"], "month": evidence["period"],
                      "source_null_keys": 61, "unit_contract": evidence["bound_unit_contract"]})
    runtime = batch["runtime"]
    return {
        "keys": keys, "scheduled_keys": row["formal_keys"], "key_sha256": batch["key_sha256"],
        "states": dict(states), "commits": len(batch["commits"]), "output_stat_count": len(refs),
        "exit": native["exit"], "pid": native["pid"], "pty": native["pty"], "wall_s": native["wall_s"],
        "exit_receipt": batch["native_scheduler_receipt"], "log": str(NATIVE / native["log"]),
        "manifest": ready["manifest"], "result": ready["result"], "ready": ready_ref,
        "comparison_ticket": comparison, "peak_rss_bytes": runtime.get("peak_rss_bytes"),
        "native_failure_details": batch["part_failures"], "original_quote_opens": runtime["original_quote_opens"],
        "output_pinned_bytes": sum(ref["bytes"] for ref in refs.values()), "early_history": cases,
    }


def main(terminal):
    binding, binding_ref = control(HERE / "native_start_binding.json")
    outer_start, outer_start_ref = control(OUT / "outer_start.json")
    outer, outer_ref = control(OUT / "outer_exit.json")
    assert outer_start["pid"] == outer["pid"] == binding["production_start"]["scheduler_pid"]
    ready, ready_ref = control(OUT / "RESULT_READY.json")
    summary, summary_ref = control(OUT / "production_summary.json", ready["result"])
    scheduler, scheduler_ref = control(NATIVE / "scheduler_result.json", summary["scheduler_result"])
    assert scheduler["automatic_retries"] == 0 and scheduler["max_concurrent_children"] <= 2
    assert summary["effect_calls"] == 0 and not summary["production_numeric_independent_acceptance"]
    assert summary["native_dispatch_exit"] == outer["native_exit"]
    index, index_ref = control(Path(binding["controller_index"]))
    assert index_ref["sha256"] == binding["controller_index_sha256"]
    plan, _ = control(PLAN)
    planned = {row["job_id"]: row for row in plan["jobs"]}
    natives = {row["year"]: row for row in scheduler["results"]}
    assert len(planned) == 32 and len(natives) == len(scheduler["results"])
    extern = terminal["events"]
    assert {event["year"]: event["exit"] for event in extern if event.get("event") == "native_exit"} == {
        label: row["exit"] for label, row in natives.items()}
    jobs = {label: annual(natives[label], planned[label], ref, index_ref) for label, ref in summary["annual"].items()}
    states = Counter()
    per_bucket = {}
    for b in (12, 13):
        selected = [job for label, job in jobs.items() if label.startswith(f"{b:02}_")]
        subset_states = Counter()
        for job in selected:
            subset_states.update(job["states"])
        states.update(subset_states)
        per_bucket[str(b)] = {"jobs": len(selected), "keys": sum(j["keys"] for j in selected),
                              "states": dict(subset_states)}
    keys = sum(job["keys"] for job in jobs.values())
    assert keys == summary["actual_validated_keys"] == sum(states.values()) and dict(states) == summary["states"]
    failed = sorted(label for label, row in natives.items() if row["exit"])
    complete = terminal["exit"] == outer["native_exit"] == 0 and not failed and not summary["issues"]
    tickets = sum(bool(row["comparison_ticket"]) for row in jobs.values())
    cases = [case for job in jobs.values() for case in job["early_history"]]
    if complete:
        assert set(jobs) == set(planned) == set(natives) and keys == 811849 and tickets == 32
        assert [(c["job"], c["month"], c["native"], c["source_null_keys"]) for c in cases] == [
            ("12_2020", "202006", 631628, 61)]
    report = {
        "status": "COMPLETE_PRODUCTION_HANDOFF" if complete else "PARTIAL_PRODUCTION_HANDOFF",
        "release_index": index_ref, "production_summary": summary_ref, "production_ready": ready_ref,
        "preflight": outer_start["preflight"], "native_start_binding": binding_ref, "terminal_native": terminal,
        "native_dispatch_exit": outer_ref, "native_dispatch_start": outer_start_ref, "native_scheduler_result": scheduler_ref,
        "keys": keys, "states": dict(states), "comparison_tickets": tickets, "jobs": jobs, "per_bucket": per_bucket,
        "automatic_retries": scheduler["automatic_retries"], "max_concurrency": scheduler["max_concurrent_children"],
        "readback_issues": summary["issues"], "missing_jobs": sorted(set(planned) - set(jobs)), "retained_failed_jobs": failed,
        "no_history_cases": cases, "no_history_source_null_keys": sum(c["source_null_keys"] for c in cases),
        "output_file_stat_count": sum(job["output_stat_count"] for job in jobs.values()), "effect_calls": 0,
        "evidence_limit": "Control receipts, committed key and state counts, and linked files' size/stat. No output value body reopened by this closeout.",
        "independent_acceptance": "Tracked separately by the independent comparison process and controller.",
    }
    report_ref = save("wave_execution_closeout.json", report)
    script = Path(__file__).read_bytes()
    script_ref = {"path": str(Path(__file__)), "bytes": len(script), "sha256": sha256(script).hexdigest()}
    members = [binding_ref, report_ref, script_ref]
    manifest = save("delivery_manifest.json", {"status": "A126_WAVE_EXECUTION_EVIDENCE",
                    "files": members, "linked_production_summary": report["production_summary"], "source_effect_tests_started": False})
    print(json.dumps({"manifest": manifest, "report": report_ref, "keys": keys, "states": dict(states),
                      "tickets": tickets, "retained_failed_jobs": failed, "complete": complete}, ensure_ascii=False))


if __name__ == "__main__":
    main(json.load(sys.stdin))
