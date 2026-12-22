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
WAVE13 = HOME.with_name("wave13")
TECH = HOME.parents[1] / "technical/wave9/std5_full_year_candidate_v3"
TECH_TASK = "price265_std5_v3_2010_03_192707"
TECH_CONTROL = TECH/"moderator_20261208_1541"
TECH_SLOT = "e8bdef9f759eb3b1bce81572e5db7dfce24f50aff00db353269f885c354dfbcd"
MODERATOR = "REF_REDACTED"
INDEX = (102, 39_225_384)
AXIS = (192, 79_327_674)


def exact_module(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert Path(module.__file__).resolve() == path
    return module


@cache
def previous_acceptance():
    sys.path.insert(0,str(WAVE13))
    try:
        prior_driver = exact_module("_fiscal_wave13_base_driver", WAVE13 / "run_pair.py")
    finally:
        sys.path.remove(str(WAVE13))
    current = sys.modules.get("run_pair")
    sys.modules["run_pair"] = prior_driver
    sys.path.insert(0,str(WAVE13))
    try:
        return exact_module("_fiscal_wave13_actual_acceptance", WAVE13 / "accept_pair.py")
    finally:
        sys.path.remove(str(WAVE13))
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
    frozen_months = base["months"]
    assert set(frozen_months) == {f"{y}{m:02d}" for y in range(2010,2026) for m in range(1,13)}
    assert (len(frozen_months),sum(row["total_keys"] for row in frozen_months.values())) == AXIS
    assert all(len(key)==6 and key in frozen_months for key in official["official"])
    index = a.pin(prior.CONTROL / prior.L.INDEX)
    event_path = prior.CONTROL / prior.L.EVENTS
    official_files = {name: a.pin(prior.CONTROL / name) for name in prior.L.NAMES}
    assert {name: ref["sha256"] for name, ref in official_files.items()} == {
        name: prior.L.sha(blob) for name, blob in official["raw"].items()}
    formal_path = WAVE13 / "moderator_acceptance/FORMAL_ACCEPTANCE.json"
    formal = a.read(formal_path)
    assert formal["status"] == "PASS_FISCAL_201804_201805_OFFICIAL"
    assert (formal["official_months"], formal["official_keys"]) == totals
    assert formal["task"] == r.PREVIOUS and formal["formal_index"] == index and formal["repeat_added"] == 0
    assert formal["keys_this_pair"] == 757026 and formal["samples_this_pair"] == 5832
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
    parent_wait = a.read(WAVE13/"MODERATOR_PARENT_WAIT.json")
    prior_terminal = a.read(a.checked(observed))
    assert parent_wait["pid"]==prior_terminal["parent_identity"]["pid"] and parent_wait["exit_code"]==0
    assert parent_wait["source"]=="OWN_SUBPROCESS_WAIT"
    lock_probe = a.read(WAVE13/"MODERATOR_LOCK_RELEASE_PROBE.json")
    assert lock_probe["native_parent_wait"]==a.pin(WAVE13/"MODERATOR_PARENT_WAIT.json")
    assert lock_probe["acquired"] and lock_probe["closed"]
    assert {key:lock_probe[key] for key in r.lock_ref()} == r.lock_ref()
    for month in r.PERIODS:
        assert base["months"][month]["total_keys"] > 0 and month not in official["official"]
    return { "official_months":totals[0],"official_keys":totals[1],"fiscal_index":index,
            "planned_months":AXIS[0],"planned_keys":AXIS[1],"remaining_keys":AXIS[1]-totals[1],
            "prior_parent_wait":a.pin(WAVE13/"MODERATOR_PARENT_WAIT.json"),
            "prior_same_lock_release":a.pin(WAVE13/"MODERATOR_LOCK_RELEASE_PROBE.json"),
            "fiscal_transaction_files":official_files,"fiscal_events":str(event_path),
            "prior_pair_formal":True,"prior_formal_receipt":a.pin(formal_path),"prior_terminal_readback":observed,
            "prior_pair_formal_identity":recovery["independent_recovery_identity"],
            "previously_accepted":{k:v["recovery"]["independent_recovery_identity"]
                                   for k,v in adapter.accepted_records(prior.T,base,official).items()},
            "task_identity":row["identity"],"original_state":row["state"],"original_attempts":0,
            "original_output":str(output),"original_attempt":str(attempt),
            "old_processes":{str(k):v for k,v in group.items()},"earliest_frozen_candidates":missing[:5]}


def cache_witness(r, prepared):
    a = r.A
    stage_ref = a.pin(WAVE13/"STAGING.json")
    old_stage = a.read(a.checked(stage_ref))
    production = a.read(WAVE13/"VERIFICATION.json")
    trace = production["observed_approved_io"]["compute_ledger"]
    assert production["scope"]==r.PREVIOUS and production["staged"]==stage_ref
    assert old_stage["policy"] == r.frozen_controls()[0]
    assert prepared == old_stage["prepared_manifest"]
    known = {item["path"]:item for item in prepared}
    past = [row for row in r.read_lines(a.checked(trace)) if row["event"] == "PREPARED_RETURNED"]
    observed = {row["path"]:{k:row[k] for k in ("path","bytes","sha256")} for row in past}
    assert observed==known and len(past)==len(known)==709
    assert sum(x["bytes"] for x in observed.values())==350760923
    return {"scope_using_same_cache":old_stage["scope"],"prior_stage":stage_ref,
            "prior_actual_io":trace,"prior_published_verification":a.pin(WAVE13/"VERIFICATION.json"),
            "same_exact_prepared_pins":len(known),"same_read_once_bytes":350760923,
            "source_read_at_preflight":False,"new_period_reuses_old_values":False,
            "effect":"reuse approved prepared cache as input; one new pass only under later authorized run"}


def capture_technical(r):
    a = r.A
    resources=r.resources()
    outer_path=TECH_CONTROL/"LAUNCH.json"
    acquire_path=TECH_CONTROL/"PREDECESSOR_RELEASE_AND_ACQUISITION.json"
    stored=a.read(outer_path)
    acquired=a.read(acquire_path)
    assert stored["lock"]==acquired["lock"]==r.lock_ref()
    slot_path=TECH/"slots"/(TECH_SLOT+".json")
    assert stored["slot"]==a.pin(slot_path)
    registered=a.read(slot_path)
    assert registered["task"]==TECH_TASK and registered["lock"]==r.lock_ref()
    assert stored["argv"][-3:]==["run-authorized",TECH_SLOT,"3"]
    launches=[p for p in (TECH/"invocations").glob("*/LAUNCH.json")
              if a.read(p)["launcher"]==stored["pid"] and a.read(p)["slot"]==stored["slot"]]
    launch_path,=launches
    native=a.read(launch_path)
    assert native["lock"]==r.lock_ref() and native["argv"][-4:]==[
        "--production-lease-fd","3","--production-lease-path",str(a.HEAVY)]
    core={stored["coordinator_pid"],stored["pid"],native["scheduler"]}
    live_native={pid:list(identity) for pid in resources["open_descriptor_pids"]
                 if (identity:=a.process_identity(pid)) is not None}
    assert core.issubset(live_native), "CURRENT_TECH_OWNER_CHANGED_RECHECK_ATOMIC_OBSERVATION"
    state={}
    for pid in live_native:
        listing=subprocess.check_output(["/bin/ps","-ww","-p",str(pid),"-o","ppid=,command="],
                                        text=True,timeout=5).strip()
        state[str(pid)]={"identity":live_native[pid],"ppid":int(listing.split()[0]),"native_argv":listing}
    assert state[str(stored["pid"])]["ppid"]==stored["coordinator_pid"]
    assert state[str(native["scheduler"])]["ppid"]==stored["pid"]
    return {"at":a.now(),"scope":TECH_TASK,"lock":r.lock_ref(),"controller_pid":stored["coordinator_pid"],
            "launcher_pid":stored["pid"],"scheduler_pid":native["scheduler"],"started":a.pin(launch_path),
            "controller_launch":a.pin(outer_path),"acquisition":a.pin(acquire_path),"original_slot":stored["slot"],
            "lock_openers":state,"resources":resources}


def technical_completion(r, active_path):
    a=r.A
    active=a.read(active_path)
    assert active["scope"]==TECH_TASK and active["lock"]==r.lock_ref()
    for pid,value in active["lock_openers"].items():
        if a.process_identity(int(pid)) == tuple(value["identity"]):
            return None
    launch=a.read(a.checked(active["started"]))
    a.checked(active["controller_launch"])
    a.checked(active["acquisition"])
    path=Path(active["started"]["path"]).with_name("WAIT.json")
    if not path.is_file():
        return None
    native=a.read(path)
    assert native["pid"]==launch["scheduler"]==active["scheduler_pid"]
    original=a.read(a.checked(native["scheduler_state"]))
    if native["exit"]!=0 or native["release_requested"]:
        return {"status":"ORIGINAL_TECH_WAIT_WITHOUT_SUCCESSFUL_FINAL_PHASES","scope":TECH_TASK,
                "native_wait":a.pin(path),"scheduler_state":native["scheduler_state"],
                "requires_independent_coordinator_disposition":True}
    assert original["counts"]["passed"]==original["counts"]["total"]==1
    phases={}
    scope=TECH/"state/attempts"/TECH_TASK
    for phase in ("compute","check"):
        exits=sorted(scope.glob(f"{phase}-*/exit.json"))
        assert exits
        actual=exits[-1]
        done=a.read(actual)
        assert done["phase"]==phase and done["native_exit"]==done["supervisor_exit"]==0
        assert done["reason"] is None and done["reconciled_orphan"] is False
        for evidence in done["proofs"].values():
            a.checked(evidence)
        phases[phase]=a.pin(actual)
    tracked={int(pid) for pid in active["lock_openers"]}
    assert tracked.isdisjoint(r.resources()["open_descriptor_pids"])
    return {"status":"PASSED_NATIVE_COMPUTE_AND_CHECK_AND_OBSERVED_OLD_RELEASE","scope":TECH_TASK,
            "native_wait":a.pin(path),"scheduler_state":native["scheduler_state"],"phases":phases,
            "technical_acquisition":a.pin(active_path),"controller_pid":active["controller_pid"],
            "launcher_pid":active["launcher_pid"],"scheduler_pid":active["scheduler_pid"]}


def controller_order(r, path, staged, baseline):
    a=r.A
    assert path==HOME/"CONTROLLER_ORDER.json"
    if not path.is_file():
        print("WAIT_FOR_ACTUAL_CONTROLLER_ORDER_NO_LOCK_ATTEMPT")
        return None
    ref=a.pin(path)
    data=a.read(a.checked(ref))
    assert data["issuer_chat"]==MODERATOR and data["status"]=="RELEASED_FOR_THIS_SCOPE"
    assert data["scope"]==r.SCOPE and data["staging"]==a.pin(r.STAGING)
    assert data["formal_index"]==baseline["fiscal_index"] and data["prior_fiscal_formal_receipt"]==baseline["prior_formal_receipt"]
    assert data["shared_lock"]==staged["shared_lock"]==r.lock_ref() and data["predecessor"]==TECH_TASK
    assert data["technical_active_binding"]==staged["technical_active_binding"]
    start,end,now=map(datetime.fromisoformat,(data["start_at"],data["end_at"],a.now()))
    if not start<=now<end:
        print("CONTROLLER_WINDOW_NOT_CURRENT_NO_LOCK_ATTEMPT")
        return None
    complete=technical_completion(r,a.checked(staged["technical_active_binding"]))
    if complete is None or complete["status"]!="PASSED_NATIVE_COMPUTE_AND_CHECK_AND_OBSERVED_OLD_RELEASE":
        print("TECHNICAL_PREDECESSOR_UNSETTLED_NO_LOCK_ATTEMPT")
        return None
    assert data["technical_completion"]==complete
    return {"ready":True,"controller_order_receipt":ref,"technical_completion":complete}
