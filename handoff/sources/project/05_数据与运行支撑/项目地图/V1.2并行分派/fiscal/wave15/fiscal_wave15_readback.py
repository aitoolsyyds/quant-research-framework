"""Validate both subprocess waits and the full output/authorized I/O closure."""
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path

def read_proof(r, phase, admitted, stage_ref):
    A = r.A
    launch = r.RUN / f"{phase}.launch.json"
    terminal = r.RUN / f"{phase}.exit.json"
    identity = r.RUN / f"{phase}.identity.json"
    l, t, i = map(A.read, (launch, terminal, identity))
    cmd = l["argv"]
    assert cmd[:6] == [str(A.PYTHON), "-B", "-u", str(r.CODE), "child", phase]
    assert len(cmd) == 8 and cmd[6].isdigit() and cmd[7] == stage_ref["sha256"]
    assert t["argv"] == cmd and A.digest(cmd) == l["argv_sha256"] == t["argv_sha256"]
    assert i["staged_sha256"] == stage_ref["sha256"] and t["launched"] == A.pin(launch)
    assert t["exit_code"] == 0 and t["source"] == "OWN_SUBPROCESS_WAIT" and t["sqlite_written"] is False
    assert l["pid"] == t["pid"] == i["pid"] == i["pgid"]
    assert i["ppid"] > 1 and l["observed_process_identity"] == [i["pgid"], i["start_identity"]]
    assert l["heavy_lock_inode"] == i["inherited_lock_inode"] == admitted["lock_inode"]
    assert l["heavy_lock_device"] == i["inherited_lock_device"] == admitted["lock_device"]
    assert datetime.fromisoformat(l["at"]) <= datetime.fromisoformat(i["at"]) <= datetime.fromisoformat(t["at"])
    return {"pid": i["pid"], "ppid": i["ppid"], "pgid": i["pgid"], "start_identity": i["start_identity"],
            "exit_code": t["exit_code"], "started": l["at"], "exited": t["at"],
            "launch": A.pin(launch), "identity": A.pin(identity), "wait": A.pin(terminal)}


def verify_completed(r, transition):
    """Read completed launch/wait, frozen evidence and all output files without writing."""
    A = r.A
    stage_ref = A.pin(r.STAGING)
    stage = A.read(r.STAGING)
    admission = A.read(r.RUN / "admission.json")
    assert admission["staged"] == stage_ref and stage["implementation"] == admission["code"] == A.pin(r.CODE)
    native = {phase: read_proof(r, phase, admission, stage_ref) for phase in ("compute", "check")}
    assert native["compute"]["pid"] != native["check"]["pid"]
    assert native["compute"]["ppid"] == native["check"]["ppid"]
    assert datetime.fromisoformat(native["compute"]["exited"]) <= datetime.fromisoformat(native["check"]["started"])
    final = A.read(r.RUN / "final_live_readback.json")
    admitted=admission["readback"]
    assert transition["status"]=="PASS_EXACT_FISCAL_BASELINE_WITH_PROVED_OFFICIAL_APPEND"
    assert transition["admission"]==admitted["fiscal_transaction_files"]
    assert transition["closing"]==final["fiscal_transaction_files"]
    assert transition["fiscal_index"]==admitted["fiscal_index"]==final["fiscal_index"]
    assert all(transition[k] is True for k in ("fiscal_progress_equal","fiscal_readback_equal","event_prefix_equal"))
    assert final["task_identity"] == stage["baseline"]["task_identity"]

    ready_path, report_path, attempt_path = (r.OUT / "RESULT_READY.json", r.RUN / "independent_comparison.json",
                                            r.OUT / "attempt.json")
    ready, report, attempt = map(A.read, (ready_path, report_path, attempt_path))
    body_path = A.checked(ready["result"])
    body = A.read(body_path)
    assert ready["status"] == "PRODUCED_AWAITING_INDEPENDENT_CHECK" and ready["native_scope"] == r.SCOPE
    assert stage["policy"] == ready["policy"] == report["policy"] == attempt["release"] == attempt["plan"]
    assert attempt["origin"] == "REAL" and attempt["pid"] == native["compute"]["pid"]
    assert report["scope"] == r.SCOPE and report["pid"] == native["check"]["pid"]
    assert report["expected"] == stage["expected"]
    assert report["result"] == ready["result"] and report["ready"] == A.pin(ready_path)
    assert report["code"] == stage["comparator"] and report["official_posted"] is False
    assert ready["effects"] is body["effects"] is report["all_keys_independent_arithmetic"] is False
    assert body["original_inputs"] == body["independent_answer_reads"] == 0
    assert admission["predecessors"]["ready"] is True
    predecessors = admission["predecessors"]
    fields = ("controller_order_receipt",) if "controller_order_receipt" in predecessors else (
        "technical_trace", "daily_result", "cross_result")
    for field in fields:
        A.checked(predecessors[field])

    ledger = r.OUT / "ledger.jsonl"
    events = [json.loads(line) for line in ledger.read_bytes().splitlines()]
    want = {p["path"]: p for p in stage["prepared_manifest"]}
    began = [e for e in events if e["event"] == "PREPARED_STARTED"]
    done = [e for e in events if e["event"] == "PREPARED_RETURNED"]
    arrived = [{k: e[k] for k in ("path", "bytes", "sha256")} for e in done]
    assert len(began) == len(done) == len(want) == body["prepared_objects"] == 709
    assert {e["path"]: e["bytes"] for e in began} == {p: item["bytes"] for p, item in want.items()}
    assert {e["path"]: e for e in arrived} == want
    assert sum(e["bytes"] for e in arrived) == body["prepared_bytes"] == 350760923
    assert events[0]["event"] == "START" and events[0]["pid"] == native["compute"]["pid"]
    assert events[-1]["event"] == "COMPLETE" and events[-1]["keys"] == body["keys"] == r.KEYS
    rss = events[-1]["rss_bytes"]
    assert rss <= stage["caps"]["rss_bytes"] and report["peak_rss_bytes"] <= 2 * 2**30

    calendar = {p: {"decision_at": item["decision_at"], "total_keys": item["keys"]}
                for p, item in stage["calendar"].items()}
    files, months = A.E.verify_outputs(r.OUT, ready, body, r.PERIODS, calendar)
    assert len(files) == 896 and sum(item["keys"] for item in months.values()) == r.KEYS
    payloads = [A.pin(Path(path)) for path in sorted(files)]
    assert all(ref == files[ref["path"]] for ref in payloads)
    assert {p for p in r.OUT.rglob("*.parquet")} == {Path(ref["path"]) for ref in payloads}
    commits = {period: [ready["commits"][period]["commits"][str(i)] for i in range(64)]
               for period in r.PERIODS}
    for p in r.PERIODS:
        independent = report["results"][p]
        assert independent["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES"
        assert independent["keys"] == months[p]["keys"] and independent["period"] == p
        assert independent["states"] == months[p]["state_counts"]
        assert independent["independent_cases"] == months[p]["prespecified_numeric_cases"] == 2916
        assert independent["difference_count"] == 0 and independent["sources"] == 162
        assert independent["strictPIT"] is independent["all_keys_independent_arithmetic"] is False
    samples = sum(item["independent_cases"] for item in report["results"].values())
    assert samples == stage["expected_samples"] == 5832
    expected_files = {p: A.pin(A.checked(item["expected_rows"])) for p, item in report["expected"].items()}
    print("PREPARED_IO_ALLOWLIST_PASSED", len(want), body["prepared_bytes"], flush=True)
    print("INDEPENDENT_NUMERIC_CASES", samples, "ZERO_DIFFERENCES", flush=True)
    print("OUTPUT_CLOSURE_128_COMMITS_896_PARQUET", body["keys"], flush=True)
    verification = {
        "status": "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK",
        "at": A.now(), "scope": r.SCOPE, "task_id": r.SCOPE,
        "task_identity": final["task_identity"], "native": native,
        "official_unchanged": final, "observed_approved_io": {"compute_prepared": len(want),
            "compute_prepared_bytes": body["prepared_bytes"], "raw_original_inputs": 0, "compute_kernel_oracle_reads": 0,
            "check_oracle_bodies": expected_files, "compute_ledger": A.pin(ledger)},
        "structure": months, "keys": body["keys"], "prespecified_samples": samples,
        "prespecified_differences": 0, "independent_month_reports": report["results"],
        "compute_rss_bytes": rss, "check_peak_rss_bytes": report["peak_rss_bytes"],
        "staged": stage_ref, "producer_attempt": A.pin(attempt_path), "producer_ready": A.pin(ready_path),
        "producer_result": A.pin(body_path), "check_report": A.pin(report_path),
        "commit_pins": commits, "payload_pins": payloads, "expected": report["expected"],
        "original_scheduler_attempts": 0, "original_scheduler_result_identity": None,
        "predecessors": admission["predecessors"],
        "all_keys_independent_arithmetic": False, "strict_publication_PIT_verified": False, "formal_posted": False,
    }
    return verification


def publish(r, *, lease_fd, transition):
    """Publish only from the same live lock used by both numerical phases."""
    A = r.A
    lease, existing = os.fstat(lease_fd), A.HEAVY.stat()
    admission = A.read(r.RUN / "admission.json")
    assert (lease.st_dev, lease.st_ino) == (existing.st_dev, existing.st_ino) == (
        admission["lock_device"], admission["lock_inode"])
    fcntl.flock(lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert A.checked(transition)==r.RUN/"publication_baseline.json"
    baseline=A.read(A.checked(transition))
    for key,side in (("admitted_progress","admission"),("closing_progress","closing")):
        snapshot=baseline[key]
        original=baseline[side]["阶段进度百分比_当前.json"]
        assert all(snapshot[k]==original[k] for k in ("bytes","sha256"))
        A.checked(snapshot)
    verification = verify_completed(r, baseline) | {"verification_published_under_shared_flock": True,
        "publication_baseline":transition,
        "shared_lock":{"path":str(A.HEAVY),"device":lease.st_dev,"inode":lease.st_ino}}
    A.checked(baseline["fiscal_index"])
    path = r.HOME / "VERIFICATION.json"
    A.save(path,verification)
    with path.open("rb") as data:
        os.fsync(data.fileno())
    assert A.read(path) == verification
    print(json.dumps(A.pin(path), ensure_ascii=False), flush=True)
    return verification
