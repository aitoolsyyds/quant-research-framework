"""An isolated frozen B check over the settled month61.49.2012 compute."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave2"))
from resume_monthly import (GC, HIST, LEGACY, PIPE, ROOT, NATIVE, checked, doc, module,
                            need, pin, reconcile, save)
from isolated_entry import install_write_boundary
from finalize import exit_readback

SCOPE = "month61.49.2012"
B_HOME = HIST / "month61_remaining_preparation/bucket_49"
OUT = LEGACY / "runs" / SCOPE
OLD_ATTEMPT = LEGACY / "native_state/attempts" / SCOPE
ORIGINAL = LEGACY / "entry.py"
PRIVATE = HERE / SCOPE
STATE = PRIVATE / "state"
CHECK = STATE / "attempts" / SCOPE / "check-002"
LOCK = HERE.parents[1] / "v12-heavy.lock"
COMPUTE = OLD_ATTEMPT / "compute-001"
READY = OUT / "producer_attempts/001/RESULT_READY.json"


def original_node():
    records = doc(GC / "NODE_MANIFEST.json")["jobs"]
    record, = (item for item in records if item["scope"] == SCOPE)
    runtime = doc(checked(record["node"]))
    original_pin = runtime["runtime_binding"]["original_node"]
    old = doc(checked(original_pin))
    need(runtime["logical_task_identity"] == old["identity"] and
         runtime["attempt"] == 1 and runtime["mode"] == "fresh" and
         old["task"]["outputs"] == [str(OUT)], "Wrong retained scope or ownership")
    for ref in old["task"]["inputs"] + old["code_pins"]:
        checked(ref)
    return old, runtime, original_pin, record["node"]


def stopped_check():
    folder = OLD_ATTEMPT / "check-001"
    adapter = doc(folder / "adapter_launched.json")
    receipt = folder / "receipt.json"
    need(not receipt.exists() and not (folder / "exit.json").exists(), "Old check now settled")
    evidence = subprocess.run(
        ["ps", "-ww", "-p", f'{adapter["pid"]},{adapter["adapter_pid"]}', "-o", "pid,ppid,pgid,stat,command"],
        capture_output=True, text=True, check=True
    ).stdout.splitlines()[1:]
    processes = {int(row.split()[0]): row.strip() for row in evidence}
    worker = processes[adapter["pid"]]
    member = processes.get(adapter["adapter_pid"])
    need(worker.split()[3].startswith("T") and SCOPE in worker, "Original worker no longer stopped")
    from processes import process_identity
    need(process_identity(adapter["pid"]) == (adapter["pgid"], adapter["start_identity"]),
         "Stopped legacy worker identity changed")
    if member:
        fields = member.split(maxsplit=4)
        need(int(fields[1]) == adapter["pid"] and int(fields[2]) == adapter["pgid"],
             "Original check adapter process group changed")
        if fields[3].startswith("Z"):
            adapter_state = "DEFUNCT_AWAITING_PAUSED_WORKER_NO_NATIVE_EXIT_EVIDENCE"
        else:
            need(fields[3].startswith("T") and SCOPE in member and
                 process_identity(adapter["adapter_pid"]) == (adapter["pgid"], adapter["adapter_start_identity"]),
                 "Historical adapter became active or changed identity")
            adapter_state = "STOPPED"
    else:
        adapter_state = "NOT_PRESENT_NO_NATIVE_EXIT_EVIDENCE"
    return {
        "actual_process_states": [row.strip() for row in evidence],
        "adapter_state": adapter_state,
        "directory": str(folder), "adapter_launch": pin(folder / "adapter_launched.json"),
        "no_exit_or_receipt_observed": True,
    }


def production_proof(old, runtime, runtime_pin):
    known = exit_readback(COMPUTE / "exit.json", runtime, "command")
    bridge = doc(COMPUTE / "RUNTIME_LOGICAL_BRIDGE.json")
    need(bridge["runtime_node"] == runtime_pin and bridge["logical_task_identity"] == old["identity"]
         and bridge["actual_adapter_pid"] == known["adapter_pid"], "Original compute binding mismatch")
    ready = doc(READY)
    note = ready["input_io"]
    need(ready["task_identity"] == old["identity"] and ready["key_count"] == 25437
         and ready["scope"] == SCOPE and len(ready["commits"]) == 15
         and note["counts"]["new_keys"] == 25437 and note["pid"] == known["adapter_pid"]
         and note["original_quote_opens"] == 0 and ready["effects"] is False, "Wrong retained production proof")
    plan = doc(checked(ready["plan"]))
    parts = {f'{group}_{part["sequence"]:02}':part for group, record in plan["phase_keys"].items()
             for part in record["microbatches"]}
    covered = set()
    members = []
    for ref in ready["commits"]:
        commit = doc(checked(ref))
        actual_part = commit["part"]
        need(actual_part in parts and actual_part not in covered, "Repeated or unexpected committed part")
        covered.add(actual_part)
        part = parts[actual_part]
        need(commit["keys"]==part["keys"] and commit["key_sha256"]==part["expected_canonical_key_sha256"],
             "Committed part disagrees with frozen plan")
        members.extend([ref,*commit["files"].values(),*commit["coordinate_pins"]])
    need(covered == parts.keys(), "Missing original part")
    for ref in members:
        checked(ref)
    return known, members


def preflight():
    sys.path.insert(0, str(PIPE / "scheduler_v2"))
    old, runtime, original_pin, runtime_pin = original_node()
    policy = doc(checked(old["execution_scope"]))
    inventory = checked(policy["inventory"])
    row, baseline = reconcile(SCOPE, doc(inventory))
    need(row["keys"] == 25437 and row["source_expectation_keys"] == 1464 and not row["overlay_keys"],
         "Incorrect frozen evidence scope")
    expected_pin = policy["annual"][SCOPE]["expected_ready"]
    expected = doc(checked(expected_pin))["years"]["2012"]
    stopped = stopped_check()
    open_fds = subprocess.check_output(["lsof","-Fnpc",str(LOCK)],text=True).splitlines()
    pids = [line[1:] for line in open_fds if line.startswith("p")]
    holder_state = subprocess.check_output(
        ["ps","-ww","-p",",".join(pids),"-o","pid,ppid,stat,command"], text=True
    ).splitlines()[1:]
    need(bool(holder_state) and all("technical/" in row for row in holder_state),
         "Cannot establish parallel PRICE265 lock owner")
    memory = subprocess.check_output(["memory_pressure","-Q"],text=True)
    mem = int(memory.split("free percentage:")[1].split("%")[0])
    need(mem >= 20 and os.statvfs(HERE).f_bavail * os.statvfs(HERE).f_frsize > 8*(1<<30),
         "Insufficient memory or disk headroom for the independent check")
    native_exit, prior_members = production_proof(old, runtime, runtime_pin)
    preflight_record = {
        "scope":SCOPE,"formal_axis":baseline["axis"],"ledger":baseline["events"],"progress":baseline["progress"],
        "source_key_hash":row["full_key_sha256"],"inventory":pin(inventory),"original_node":original_pin,
        "original_runtime_node":runtime_pin,"original_compute":native_exit,"reused_product_ready":pin(READY),
        "reused_members":prior_members,"expected":expected,"frozen_expected":expected_pin,
        "original_entry":pin(ORIGINAL),"frozen_inputs":old["task"]["inputs"],"old_check":stopped,
        "observed_technical_holders":holder_state,"observed_memory_free_pct":mem,"production_lock_requested":False,
        "observed_at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
    }
    return preflight_record, old, runtime


def install_read_boundary():
    install_write_boundary(PRIVATE)

    def reject_payload(event, args):
        if event != "open" or isinstance(args[0],int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        # The original checker may read only the old product, the frozen B oracle,
        # and its own emitted files for binary content.
        if path.is_relative_to(ROOT) and path.suffix in {".parquet",".zip",".gz",".arrow"}:
            if not any(path.is_relative_to(base) for base in (OUT,B_HOME,PRIVATE)):
                raise PermissionError(f"Read outside retained product and frozen oracle: {path}")
    sys.addaudithook(reject_payload)


def entry():
    install_read_boundary()
    prep = doc(PRIVATE / "PRECHECK.json")
    node = doc(PRIVATE / "NODE.json")
    source = checked(prep["original_entry"]).read_text()
    edits = {
        'HOME = Path(__file__).resolve().parent':f"HOME = Path({str(LEGACY)!r})",
        'directory = HOME / "native_state/attempts" / scope / f"{phase}-001"':f"directory = Path({str(CHECK)!r})",
        'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':
            'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME["identity"]',
        'os.environ["PIPELINE_ATTEMPT"] == "1"':'os.environ["PIPELINE_ATTEMPT"] == "2"',
        'command = node["task"]["command" if phase == "compute" else "check_command"]':
            'command = RUNTIME["task"]["check_command"]',
        'mode="fresh", index=1,':'mode="fresh", index=2,',
        '(annual.produce if phase == "compute" else annual.independent)(scope, out, env, adoption, policy, loaded)':
            'annual.independent(scope, out, env, adoption, policy, loaded)',
    }
    for before,after in edits.items():
        need(source.count(before) == 1, f"Original adapter drift: {before}")
        source = source.replace(before,after)
    line = "loaded = annual.binding(scope, adoption, policy, inventory, row)"
    need(source.count(line) == 1,"Frozen binding call drift")
    source = source.replace(line,line + """
old_actual_completion = annual.actual_completion

def retained_actual_completion(out, env, *args, **kwargs):
    return old_actual_completion(out, env | {"directory": OLD_RECEIPTS}, *args, **kwargs)

annual.actual_completion = retained_actual_completion
""")
    sys.argv = [str(ORIGINAL),"check",SCOPE]
    exec(compile(source,str(ORIGINAL),"exec"),{
        "__name__":"__isolated_check_only__", "__file__":str(ORIGINAL),"RUNTIME":node,
        "OLD_RECEIPTS":OLD_ATTEMPT/"check-001",
    })


def run():
    precheck, old, runtime = preflight()
    PRIVATE.mkdir()
    save(PRIVATE/"PRECHECK.json",precheck)
    (PRIVATE/"scratch").mkdir()
    os.environ["TMPDIR"] = str(PRIVATE/"scratch")
    from contracts import digest
    task = old["task"] | {
        "cwd":str(PRIVATE),"check_command":[str(ROOT/".venv-qlib/bin/python"),"-B","-u",str(Path(__file__)), "child"],
    }
    binding = {
        "task":task,"source_runtime":precheck["original_runtime_node"],"old_logical_identity":old["identity"],
        "frozen_retained_compute":precheck["original_compute"]["receipt"],"attempt":2,
        "adapter":pin(Path(__file__)),
    }
    node = old | {"identity":digest(binding),"task":task,"private_binding":binding}
    need(node["check_resource"]==runtime["check_resource"],"Frozen check resource budget changed")
    save(PRIVATE/"NODE.json",node)
    native = module("_original_check_supervisor",NATIVE)
    native.ID, native.ATTEMPT, native.HERE = SCOPE,2,PRIVATE
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,native.stop)
    with (PRIVATE/"private-check.lock").open("xb") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt_path = native.phase(STATE,node,"check",lease.fileno())
    native_exit = exit_readback(CHECK/"exit.json",node,"check_command")
    receipt = doc(receipt_path)
    native.checked_receipt(receipt_path,node | {"identity":old["identity"]})
    comparison_path = CHECK/"independent_comparison/result.json"
    full_result = doc(comparison_path)
    comparison = full_result["years"]["2012"]
    expected = precheck["expected"]
    need(comparison["full_keys"] == expected["full_keys"] and comparison["sample_keys"] == expected["sample_keys"]
         and comparison["sample_states"] == expected["states"]
         and comparison["differences"] == {"structure":0,"sample":0}
         and receipt["comparison"]["abs"] == 1e-12 and receipt["comparison"]["rel"] == 1e-10,
         "Frozen B counts, sample states, or tolerance mismatch")
    need(receipt["scope"]["full_key_sha256"]==expected["full_key_sha256"] and
         receipt["scope"]["sample_key_sha256"]==expected["sample_keys_sha256"],"Frozen key digests changed")
    need(all(not full_result[field] for field in ("raw_market_opens","A73_quote_payload_opens",
                                                 "not_released_results_opened","labels_or_effects")),
         "Unexpected whole-source or efficacy input")
    for ref in receipt["observed"]["pins"] + receipt["artifacts"]:
        checked(ref)
    expected_ledger, expected_progress = precheck["ledger"], precheck["progress"]
    checked(expected_ledger)
    checked(expected_progress)
    need(stopped_check()==precheck["old_check"],"Old check ownership evidence changed")
    save(PRIVATE/"VERIFIED.json",{
        "scope":SCOPE,"status":"CHECK_ONLY_NATIVE_PASS","prior_compute":precheck["original_compute"],
        "new_check":native_exit,"full_keys":expected["full_keys"],"B_samples":expected["sample_keys"],
        "comparison":comparison,"comparison_report":pin(comparison_path),"original_quote_opens":0,
        "new_receipt":pin(receipt_path),"source_old_ready":precheck["reused_product_ready"],
        "historical_ledger_unchanged":True,"historical_attempt_unchanged":True,
    })


if __name__ == "__main__":
    if sys.argv[1:] == ["run"]:
        run()
    elif sys.argv[1:] == ["child"]:
        entry()
    else:
        raise SystemExit("Use run")
