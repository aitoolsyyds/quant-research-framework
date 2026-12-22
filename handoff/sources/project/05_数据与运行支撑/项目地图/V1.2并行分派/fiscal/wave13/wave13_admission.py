"""Read the last accepted fiscal pair and exact technical lock predecessor."""
from datetime import datetime
from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import json
import os
import subprocess
import sys


HOME = Path(__file__).resolve().parent
WAVE12 = HOME.with_name("wave12")
TECH = HOME.parents[1] / "technical/wave9"
TECH_OWNER = TECH / "2010_03_192707"
TECH_TASK = "tech265.03.2010.SHARADAR:192707"
NATIVE = 192707
MODERATOR = "REF_REDACTED"
INDEX = (100, 38_468_358)


def exact_module(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert Path(module.__file__).resolve() == path
    return module


@cache
def previous_acceptance():
    prior_driver = exact_module("_fiscal_wave12_base_driver", WAVE12/"run_pair.py")
    current = sys.modules.get("run_pair")
    sys.modules["run_pair"] = prior_driver
    try:
        return exact_module("_fiscal_wave12_actual_acceptance", WAVE12/"accept_pair.py")
    finally:
        if current is None:
            del sys.modules["run_pair"]
        else:
            sys.modules["run_pair"] = current


def live(r):
    a = r.A
    prior = previous_acceptance()
    observed, verified = prior.verified_observation()
    adapter = prior.adapter_for(observed, verified)
    base = prior.T.lc.load()[0]["base"]
    official = adapter.read_ledger(prior.T, prior.CONTROL, base)
    totals = (len(official["official"]), sum(official["official"].values()))
    assert totals == INDEX
    index = a.pin(prior.CONTROL / prior.L.INDEX)
    event_path = prior.CONTROL / prior.L.EVENTS
    official_files = {name: a.pin(prior.CONTROL / name) for name in prior.L.NAMES}
    assert {name: ref["sha256"] for name, ref in official_files.items()} == {
        name: prior.L.sha(blob) for name, blob in official["raw"].items()}
    formal_path = WAVE12 / "moderator_acceptance/FORMAL_ACCEPTANCE.json"
    formal = a.read(formal_path)
    assert formal["status"] == "PASS_FISCAL_201802_201803_OFFICIAL"
    assert (formal["official_months"], formal["official_keys"]) == totals
    assert formal["task"] == r.PREVIOUS and formal["formal_index"] == index and formal["repeat_added"] == 0
    assert formal["keys_this_pair"] == 754596 and formal["samples_this_pair"] == 5832
    recovery = adapter.accepted_records(prior.T, base, official)[r.PREVIOUS]["recovery"]
    assert recovery["verification"] == verified
    matches = [entry for line in official["raw"][prior.L.EVENTS].splitlines()
               if (entry := json.loads(line)).get("task_id") == r.PREVIOUS
               and entry.get("event") == prior.L.EVENT]
    assert len(matches) == 1 and matches[0]["standalone_recovery"] == recovery
    release_info = a.read(a.checked(formal["independent_review"]))
    assert len(release_info["trials"]) == 2
    policy_ref, policy, _, _ = r.frozen_controls()
    missing = sorted(scope for scope in base["nodes"] if scope.startswith("fiscal162.")
                     and scope.split(".")[1:] in policy["fiscal_pairs"]
                     and set(scope.split(".")[1:]).isdisjoint(official["official"]))
    assert missing[0] == r.SCOPE
    state = a.scheduler_capture()
    row, node = state["tasks"][r.SCOPE], base["nodes"][r.SCOPE]
    task = node["task"]
    assert node["identity"] == row["identity"] and row["state"] == "pending"
    assert row["compute_attempts"] == row["check_attempts"] == 0
    assert all(row[n] is None for n in ("pid", "claim_token", "receipt", "result_identity"))
    assert task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1
    assert task["command"][6:8] == [policy_ref["path"], policy_ref["sha256"]]
    output, attempt = Path(task["outputs"][0]), a.LIVE / "attempts" / r.SCOPE
    assert not output.exists() and not attempt.exists()
    assert not {p for p in HOME.glob("run-*") if p != r.RUN}
    cmdlines = subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="],text=True,timeout=6)
    for line in cmdlines.splitlines():
        _, status, cmd = line.strip().split(maxsplit=2)
        assert r.SCOPE not in cmd or status.startswith("Z") or "Python" not in cmd.split(maxsplit=1)[0]
    old = a.read(HOME.parent / "wave5/LIVE_READBACK.json")
    group = a.ps_members({54806,67237,67240})
    assert {str(k): v for k,v in group.items()} == old["observed_process_members"]
    assert all(group[pid]["os_state"].startswith("T") for pid in (54806,67237,67240))
    for item in [old["original_owner"], *[old["active_scope_cache"][key]["worker"] for key in (a.APR,a.JUN)]]:
        assert a.process_identity(item["pid"]) == (item["pgid"], item["start_identity"])
    for month in r.PERIODS:
        assert base["months"][month]["total_keys"] > 0 and month not in official["official"]
    return {"official_months":totals[0],"official_keys":totals[1],"fiscal_index":index,
            "fiscal_transaction_files":official_files,"fiscal_events":str(event_path),
            "prior_pair_formal":True,"prior_formal_receipt":a.pin(formal_path),"prior_terminal_readback":observed,
            "prior_pair_formal_identity":recovery["independent_recovery_identity"],
            "previously_accepted":{k:v["recovery"]["independent_recovery_identity"]
                                   for k,v in adapter.accepted_records(prior.T,base,official).items()},
            "task_identity":row["identity"],"original_state":row["state"],"original_attempts":0,
            "original_output":str(output),"original_attempt":str(attempt),
            "old_processes":{str(k):v for k,v in group.items()},"earliest_frozen_candidates":missing[:5]}


def capture_technical(r):
    a = r.A
    trace = TECH/"TRIALS.jsonl"
    acquired, = [row for row in r.read_lines(trace) if row["event"] == "LOCK_ACQUIRED"]
    lock = r.lock_ref()
    assert {k: acquired[k] for k in lock} == lock
    slot_path = TECH/"COORDINATOR_SLOT.json"
    assert acquired["slot"] == a.pin(slot_path)
    slot = a.read(slot_path)
    assert slot["issuer_chat"] == MODERATOR and slot["task"] == TECH_TASK and slot["output_owner"] == str(TECH_OWNER)
    assert acquired["command"][-2:] == ["run-after-predecessors", acquired["slot"]["sha256"]]
    child_path = TECH_OWNER / "native/192707_segment001/compute.launch.json"
    child = a.read(child_path)
    assert child["argv"] == [str(a.PYTHON),"-B","-u",str(TECH_OWNER/"recover.py"),"compute","192707_segment001"]
    assert child["shared_lock"] == lock["path"] and child["lock_fd_inherited"] is True
    resources = r.resources()
    observed = {}
    for label, process in (("supervisor",acquired),("first_compute",child)):
        ident = a.process_identity(process["pid"])
        if ident == tuple(process["identity"]):
            observed[label] = process["pid"]
    assert observed.get("supervisor")==acquired["pid"] and acquired["pid"] in resources["open_descriptor_pids"]
    child_listing = subprocess.run(["/bin/ps","-ww","-p",str(child["pid"]),"-o","ppid=,command="],
                                    capture_output=True,text=True,timeout=6).stdout.strip()
    if "first_compute" in observed:
        assert child["pid"] in resources["open_descriptor_pids"] and child_listing.split()[0] == str(acquired["pid"])
    return {"at":a.now(),"task":TECH_TASK,"acquisition":acquired,"child_receipt":a.pin(child_path),
            "supervisor_pid":acquired["pid"],"first_compute_pid":child["pid"],
            "observed_matching_processes":observed,"first_compute_ps":child_listing,
            "prepared_plan":a.pin(TECH_OWNER/"PREFLIGHT.json"),"trace_path":str(trace),"resources":resources}


def success_wait(r, path, pin):
    a = r.A
    assert Path(pin["path"]) == path
    wait = a.read(a.checked(pin))
    launch = a.read(path.with_name(path.name.replace(".exit.json",".launch.json")))
    assert wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
    assert wait["native_exit"] == 0 and wait["reason"] is None
    assert wait["pid"] == launch["pid"] and wait["identity"] == launch["identity"]
    assert launch["shared_lock"] == str(a.HEAVY) and launch["lock_fd_inherited"] is True
    assert a.process_identity(wait["pid"]) != tuple(wait["identity"])
    return launch, wait


def technical_completion(r, active_path):
    a = r.A
    pin = a.pin(active_path)
    active = a.read(active_path)
    tech = active["acquisition"]
    assert active["task"] == TECH_TASK and active["trace_path"] == str(TECH/"TRIALS.jsonl")
    trace_path = TECH/"TRIALS.jsonl"
    rows = r.read_lines(trace_path)
    assert [row for row in rows if row["event"] == "LOCK_ACQUIRED"] == [tech]
    if a.process_identity(tech["pid"]) == tuple(tech["identity"]):
        return None
    if [row["event"] for row in rows[-2:]] != ["ALL_READ_BACK","LEAVING_LOCK_CONTEXT"]:
        return None
    assert not any(row["event"] == "ERROR" for row in rows)
    computed = [row for row in rows if row["event"] == "COMPUTE_COMPLETE"]
    check_events = [row for row in rows if row["event"] == "CANDIDATE_READBACK"]
    assert len(check_events)==1 and 1<=len(computed)<=6
    assert [row["task"] for row in computed] == [f"{NATIVE}_segment{i:03d}" for i in range(1,len(computed)+1)]
    assert [row["full"] for row in computed] == [False]*(len(computed)-1)+[True]
    expected_fds = {tech["pid"]}
    for row in computed:
        assert row["native"] == NATIVE
        launch, wait = success_wait(r, TECH_OWNER/"native"/row["task"]/"compute.exit.json", row["exit"])
        assert launch["argv"][-3:] == [str(TECH_OWNER/"recover.py"),"compute",row["task"]]
        expected_fds.add(wait["pid"])
    assert active["child_receipt"] == a.pin(TECH_OWNER/"native/192707_segment001/compute.launch.json")
    result = check_events[0]
    retirement = TECH_OWNER/"READBACK.json"
    assert Path(result["evidence"]["path"]) == retirement and result["native"] == NATIVE
    document = a.read(a.checked(result["evidence"]))
    assert (result["keys"],result["samples"]) == (79632,0)
    assert document["record"]["keys"] == result["keys"] and document["record"]["samples"] == result["samples"]
    assert document["structure_differences"] == document["numeric_differences"] == 0
    check = TECH_OWNER/"native/192707_isolated_check/check.exit.json"
    launch, wait = success_wait(r, check, a.pin(check))
    assert launch["argv"][-1] == str(NATIVE)
    expected_fds.add(wait["pid"])
    assert expected_fds.isdisjoint(r.resources()["open_descriptor_pids"])
    return {"task":TECH_TASK,"active_binding":pin,"native_trace":a.pin(trace_path),
            "compute_waits":[row["exit"] for row in computed],"check_wait":a.pin(check),
            "native_readback":result["evidence"],"previous_lock_owner":tech["pid"],
            "same_lock_released":True}


def controller_order(r, path, staged, baseline):
    a = r.A
    assert path == HOME/"CONTROLLER_ORDER.json"
    if not path.is_file():
        print("WAIT_FOR_ACTUAL_CONTROLLER_ORDER_NO_LOCK_ATTEMPT")
        return None
    ref = a.pin(path)
    data = a.read(a.checked(ref))
    assert data["issuer_chat"] == MODERATOR and data["status"] == "RELEASED_FOR_THIS_SCOPE"
    assert data["scope"] == r.SCOPE and data["staging"] == a.pin(r.STAGING)
    assert data["formal_index"] == baseline["fiscal_index"]
    assert data["prior_fiscal_formal_receipt"] == baseline["prior_formal_receipt"]
    assert data["shared_lock"] == staged["shared_lock"] == r.lock_ref()
    assert data["predecessor"] == TECH_TASK and data["technical_active_binding"] == staged["technical_active_binding"]
    start, end, now = map(datetime.fromisoformat, (data["start_at"], data["end_at"], a.now()))
    if not start <= now < end:
        print("CONTROLLER_WINDOW_NOT_CURRENT_NO_LOCK_ATTEMPT")
        return None
    complete = technical_completion(r, a.checked(staged["technical_active_binding"]))
    if complete is None:
        print("TECHNICAL_PREDECESSOR_UNSETTLED_NO_LOCK_ATTEMPT")
        return None
    assert data["technical_completion"] == complete
    return {"ready":True,"controller_order_receipt":ref,"technical_completion":complete}
