"""Read-only acceptance of Daily54 and monitor the original paired controller to terminal."""
from collections import Counter
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
DAILY = HERE.parent
PARALLEL = DAILY.parents[1]
ROOT = HERE.parents[5]
PAIR = PARALLEL / "monthly/wave23/controller_runs/mp43_dp54_20261208_1515"
LOCK = PARALLEL / "v12-heavy.lock"
BOARD = ROOT / "因子研究与量化选股/V1.2全量验收/daily6_wave11_54_2023_run_001"
OUT = BOARD / "outputs/real_first"
TASK = "other39-daily6.54.2023"
PARENT, DAILY_PARENT = 26026, 27423
KEYS, SAMPLES = 66312, 72
PHASES = ("control_plan", "projection", "expected", "producer_preflight", "production_plan", "installed_final_plan")


def now():
    return datetime.now(timezone.utc).isoformat()


def save(name, value):
    with (HERE/name).open("x",encoding="utf-8") as dest:
        json.dump(value,dest,ensure_ascii=False,indent=2)
        dest.write("\n")


def pin(path):
    assert path.is_absolute() and path.resolve() == path and path != LOCK
    with path.open("rb") as f:
        digest = hashlib.file_digest(f,"sha256").hexdigest()
    return {"path":str(path),"sha256":digest,"bytes":path.stat().st_size}


def checked(ref, expected=None):
    p = Path(ref["path"])
    assert p.is_relative_to(ROOT) and (expected is None or p == expected)
    assert ref == pin(p), p
    return p


def read(p):
    return json.loads(p.read_bytes())


def maybe(path):
    try:
        return read(path)
    except (FileNotFoundError,json.JSONDecodeError):
        return None


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def live_state():
    stat = LOCK.stat()
    opened = subprocess.run(["lsof","-nP","-Fp",str(LOCK)],capture_output=True,text=True,timeout=8,check=False)
    owners = [int(line[1:]) for line in opened.stdout.splitlines() if line.startswith("p")]
    ps = subprocess.run(["/bin/ps","-ww","-axo","pid=,ppid=,pgid=,stat=,command="],
                        capture_output=True,text=True,check=True,timeout=8)
    roles = {}
    for line in ps.stdout.splitlines():
        pid, pp, pg, state, argv = line.strip().split(maxsplit=4)
        if int(pid) in {PARENT, DAILY_PARENT, *owners}:
            roles[str(pid)] = {"ppid":int(pp),"pgid":int(pg),"state":state,"argv":argv}
    return {"at":now(),"lock":{"path":str(LOCK),"device":stat.st_dev,"inode":stat.st_ino},
            "lsof_exit":opened.returncode,"openers":owners,"processes":roles}


def audit(event,args):
    assert event != "fcntl.flock"
    if event == "open" and isinstance(args[0],(str,bytes,os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        assert path != LOCK
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert path.is_relative_to(HERE), path


def waited_native(name, lease):
    folder = BOARD/"native"
    term = folder/f"{name}.exit.json"
    done = read(term)
    launch = read(checked(done["launch"],folder/f"{name}.launch.json"))
    checked(done["log"],folder/f"{name}.log")
    assert type(done["native_exit"]) is int and done["native_exit"] == 0 and done["native_wait"] is True
    assert done["reason"] is None and done["pid"] == launch["pid"] and launch["parent_pid"] == DAILY_PARENT
    assert launch["cwd"] == str(BOARD)
    planned_fd = None if name in {"control_plan","installed_final_plan"} else lease["fd"]
    assert launch["shared_lease_fd"] == planned_fd
    assert datetime.fromisoformat(launch["at"]) <= datetime.fromisoformat(done["at"])
    return {"pid":done["pid"],"argv":launch["argv"],"exit":0,"started_at":launch["at"],"exited_at":done["at"],
            "launch":done["launch"],"wait":pin(term),"log":done["log"],"inherited_fd":planned_fd}


def phase_exit(name, branch, lease):
    folder = BOARD/"state/attempts"/TASK/f"{name}-001"
    asserted = branch["native"][name]
    waited = read(checked(asserted["exit"],folder/"exit.json"))
    assert waited["phase"] == name and type(waited["native_exit"]) is int
    assert waited["native_exit"] == waited["supervisor_exit"] == 0 and waited["reason"] is None
    assert waited["reconciled_orphan"] is False and waited["proofs"] == asserted["proofs"]
    checked(asserted["worker_log"],folder/"worker.log")
    children = {k:read(checked(ref,folder/f"{k}.json")) for k,ref in waited["proofs"].items()}
    assert set(children) == {"adapter_launched","worker_launched","worker_completed"}
    for item in children.values():
        assert item["claim_token"] == waited["claim_token"] and item["production_lease"] == lease
        assert item["pid"] == item["pgid"] == waited["supervisor_pid"] == waited["supervisor_pgid"]
        assert item["start_identity"] == waited["supervisor_start_identity"]
    adapter = children["adapter_launched"]
    completed = children["worker_completed"]
    assert adapter["adapter_pid"] == completed["adapter_pid"] == waited["adapter_pid"] == waited["pid"]
    assert adapter["adapter_start_identity"] == waited["adapter_start_identity"]
    assert completed["native_exit"] == 0 and children["worker_launched"]["argv_sha256"] == completed["argv_sha256"] == adapter["argv_sha256"]
    return {"pid":waited["pid"],"supervisor_pid":waited["supervisor_pid"],"exit":0,
            "production_lease":lease,"wait":asserted["exit"],"proofs":waited["proofs"]}


def output_readback(branch, receipt):
    ready = read(checked(branch["ready"],OUT/"RESULT_READY.json"))
    req = read(checked(ready["request"],BOARD/"REQUEST.json"))
    expected = read(checked(req["independent_ready"],BOARD/"EXPECTED_READY.json"))
    assert expected["sample_count"] == SAMPLES and expected["scope"] == ready["scope"] == receipt["scope"]["serial"]
    assert expected["scope"]["bucket"] == 54 and expected["scope"]["year"] == "2023"
    assert expected["production_operators_imported"] is expected["production_results_opened"] is False
    samples = read(checked(expected["samples"]))
    fixed = {tuple(row["key"]):row for row in expected["values"]}
    assert len(fixed)==SAMPLES==len(expected["values"])==len(samples["samples"])
    assert set(fixed)=={tuple(row["key"]) for row in samples["samples"]}
    assert sorted(Counter(k[2] for k in fixed).values())==[12]*6
    assert receipt["comparison"] == {"mode":"tolerance","passed":True,"abs":1e-12,"rel":1e-12}
    assert expected["tolerance"] == {"abs":1e-12,"rel":1e-12}
    assert [p["pin"] for p in ready["partitions"]] == branch["partitions"]
    assert set(OUT.iterdir()) == {Path(part["path"]) for part in branch["partitions"]} | {OUT/"RESULT_READY.json"}
    assert len(ready["partitions"]) == len({p["native"] for p in ready["partitions"]}) == 48
    assert ready["origin"] == "REAL" and ready["effects"] is False and ready["source_count"]==6
    assert ready["reads"]["source_archives"] == 0
    unique, seen_sample = set(), set()
    states, terms, sample_states = Counter(),Counter(),Counter()
    digest = hashlib.sha256()
    for part in ready["partitions"]:
        ref = part["pin"]
        path = Path(ref["path"])
        n = part["native"]
        assert path == OUT/f"native={n}.jsonl.gz" and path.resolve()==path and n % 64 == 54
        payload = path.read_bytes()
        assert len(payload)==ref["bytes"] and hashlib.sha256(payload).hexdigest()==ref["sha256"]
        rows = 0
        with gzip.GzipFile(fileobj=io.BytesIO(payload)) as zipped:
            for line in zipped:
                row = json.loads(line)
                k = tuple(row[field] for field in ("period_id","native_security_id","source_id","component_id"))
                assert k not in unique and k[1]==n and k[2] in {idx[2] for idx in fixed} and k[3]=="raw"
                assert k[0].startswith("2023-") and row["origin"]=="REAL" and row["effects"] is False
                assert row["actual_available_at"] is row["actual_published_at"] is None
                unique.add(k)
                digest.update(wire(k)+b"\n")
                state = row["state"]
                states[state]+=1
                rows+=1
                if k in fixed:
                    ft = fixed[k]
                    assert row["state"] == ft["state"] and row["signal_available_at"] == ft["signal_available_at"]
                    sample_states[state]+=1
                    if state == "FINITE":
                        if "exact" in ft:
                            assert row["exact_fraction"]==ft["exact"]
                            terms["exact"]+=1
                        else:
                            assert math.isclose(row["raw"],ft["raw"],rel_tol=1e-12,abs_tol=1e-12)
                            terms["tolerance"]+=1
                    if "reason" in ft:
                        assert any(ft["reason"] in reason for reason in row["reasons"])
                    seen_sample.add(k)
        assert rows==part["keys"]
    assert len(unique)==ready["keys"]==KEYS and seen_sample==set(fixed)
    assert dict(states)==ready["states"]==receipt["observed"]["states"]
    assert dict(terms)==receipt["observed"]["literal_finite"]
    assert digest.hexdigest()==ready["canonical_key_sha256"]
    return {"actual_unique_keys":len(unique),"partition_count":len(ready["partitions"]),
            "file_pins":branch["partitions"],"ordered_key_sha256":digest.hexdigest(),"states":dict(states),
            "sample_keys":len(fixed),"sample_states":dict(sample_states),"finite_comparisons":dict(terms),
            "sample_differences":0,"recomputed_factor_formulas":False,
            "original_independent_result":req["independent_ready"],"frozen_sample_axis":expected["samples"],
            "preexisting_value_comparison_only":True,"producer_pid":ready["pid"]}


def verify_daily():
    stage = read(DAILY/"START_CANDIDATE.json")
    common = read(PAIR/"LOCK_ACQUIRED.json")
    joint_path = PAIR/"JOINT_SLOT.json"
    joint = read(joint_path)
    slot_path = PAIR/"DAILY_SLOT.json"
    slot = read(slot_path)
    admission_path = DAILY/f"ADMISSION_{DAILY_PARENT}.json"
    admission = read(admission_path)
    lease = {k:common[k] for k in ("fd","device","inode")}
    st = LOCK.stat()
    assert common["pid"] == joint["controller_pid"] == slot["controller_pid"] == PARENT
    assert common["lock"]==str(LOCK) and (st.st_dev,st.st_ino)==(lease["device"],lease["inode"])
    canonical_lock = {"path":str(LOCK),"device":lease["device"],"inode":lease["inode"]}
    assert joint["shared_lock"]==slot["shared_lock"]==canonical_lock
    assert slot["scope"]==TASK and slot["board"]==str(BOARD) and slot["staging"]==pin(DAILY/"START_CANDIDATE.json")
    assert joint["controller_identity"]==slot["controller_identity"] and joint["controller_identity"][0]==PARENT
    assert admission["pid"]==DAILY_PARENT and admission["task"]==TASK
    assert {k:admission[k] for k in lease}==lease and admission["slot"]==pin(slot_path)
    assert stage["keys"]==KEYS and stage["B_samples"]==SAMPLES and stage["board"]==str(BOARD)

    parent = read(PAIR/"daily.launch.json")
    wait_path = PAIR/"daily.exit.json"
    outer_wait = read(wait_path)
    assert parent["pid"]==outer_wait["pid"]==DAILY_PARENT and parent["parent"]==PARENT
    assert parent["process_identity"] == admission["identity"] and parent["inherited_fd"] == lease["fd"]
    assert parent["argv"][3:] == [str(DAILY/"launch54.py"),"run-inherited","--slot",str(slot_path),
                                  "--slot-sha256",pin(slot_path)["sha256"],"--production-lease-fd",str(lease["fd"])]
    assert outer_wait["source"]=="OWN_SUBPROCESS_WAIT" and outer_wait["native_exit"]==0
    assert outer_wait["interruption"] is None and not outer_wait["escalated"]
    checked(outer_wait["launch"],PAIR/"daily.launch.json")
    last = checked(outer_wait["stdout"],PAIR/"daily.stdout").read_text().splitlines()[-1]
    checked(outer_wait["stderr"],PAIR/"daily.stderr")
    branch_ref = json.loads(last)
    branch_path = checked(branch_ref,DAILY/"NATIVE_RESULT.json")
    branch = read(branch_path)
    assert branch["status"]=="PASS" and branch["scope_id"]==TASK and branch["admission"]==pin(admission_path)
    assert branch["formal_writes"]==0 and branch["old_paths_written"] is branch["clickup_written"] is False

    prepared = read(PAIR/"DAILY_PREPARED.json")
    assert prepared["task"]==TASK and prepared["parent_pid"]==DAILY_PARENT
    assert branch["config"]==prepared["config"]==pin(BOARD/"config.json")
    assert branch["policy"]==prepared["policy"]==pin(BOARD/"policy.json")
    steps = {name:waited_native(name,lease) for name in PHASES}
    assert {k:{"exit":v["wait"],"launch":v["launch"],"log":v["log"]} for k,v in steps.items()}==prepared["native_preparation"]
    assert all(datetime.fromisoformat(steps[x]["exited_at"])<=datetime.fromisoformat(steps[y]["started_at"])
               for x,y in zip(PHASES,PHASES[1:]))
    original_plan = read(checked(steps["production_plan"]["log"]))
    installed_plan = read(checked(steps["installed_final_plan"]["log"]))
    assert original_plan["dry_run"] and installed_plan["dry_run"] and original_plan["tasks"]==installed_plan["tasks"]
    task, = installed_plan["tasks"]
    assert task["id"]==TASK and task["identity"]==prepared["identity"] and task["resume_policy"]=="fresh_only"
    scheduler = waited_native("scheduler",lease)
    assert scheduler["wait"]==branch["scheduler_exit"]
    assert scheduler["argv"][-5:]==["run","--production-lease-fd",str(lease["fd"]),"--production-lease-path",str(LOCK)]
    assert datetime.fromisoformat(steps["installed_final_plan"]["exited_at"])<=datetime.fromisoformat(scheduler["started_at"])
    assert datetime.fromisoformat(scheduler["exited_at"])<=datetime.fromisoformat(outer_wait["at"])
    phases = {name:phase_exit(name,branch,lease) for name in ("compute","check")}
    assert phases["compute"]["pid"]!=phases["check"]["pid"]
    assert len({*map(lambda v:v["pid"],steps.values()),scheduler["pid"],DAILY_PARENT,PARENT})==len(PHASES)+3

    status = read(checked(branch["calculation_status"], BOARD/"state/status.json"))
    assert status["counts"]["passed"]==status["counts"]["check_passed"]==status["counts"]["total"]==1
    receipt_path = checked(branch["receipt"],BOARD/"state/attempts"/TASK/"check-001/receipt.json")
    receipt = read(receipt_path)
    assert receipt["status"]=="passed" and receipt["complete"] and receipt["task_id"]==TASK
    assert receipt["task_identity"]==task["identity"] and receipt["efficacy_authorized"] is receipt["effects"] is False
    assert receipt["observed"]["counts"] == {
        "structure":{"mode":"full","checked":KEYS,"expected":KEYS,"differences":0},
        "numeric":{"mode":"prespecified_sample","checked":SAMPLES,"expected":SAMPLES,"differences":0}}
    assert receipt["observed"]["counts"]=={"numeric":branch["independent_comparison"],"structure":branch["structure"]}
    for ref in receipt["observed"]["pins"] + branch["oracle"]:
        checked(ref)
    output = output_readback(branch, receipt)
    assert output["producer_pid"]==phases["compute"]["pid"]
    month = read(PAIR/"month.launch.json")
    assert month["parent"]==PARENT and month["inherited_fd"]==lease["fd"]
    assert datetime.fromisoformat(scheduler["started_at"])<=datetime.fromisoformat(month["at"])<datetime.fromisoformat(scheduler["exited_at"])
    private = read(PAIR/"MONTH_PRIVATE_LOCK.json")
    assert private["pid"]==month["pid"] and private["shared_fd"]==lease["fd"] and private["shared_inode"]==lease["inode"]
    assert private["inode"]!=lease["inode"]

    return {"at":now(),"status":"PASS_NATIVE_DAILY_BRANCH_READONLY","scope":TASK,"task_identity":task["identity"],
            "admission":pin(admission_path),"controller_lock_acquisition":pin(PAIR/"LOCK_ACQUIRED.json"),
            "joint_slot":pin(joint_path),"daily_slot":pin(slot_path),"lease":lease,"native_readback":branch_ref,
            "preparation":steps,"scheduler":scheduler,"native_phases":phases,"receipt":branch["receipt"],
            "output":output,"daily_parent":{"pid":DAILY_PARENT,"argv":parent["argv"],"exit":0,"wait":pin(wait_path)},
            "overlap":{"monthly_parent_pid":month["pid"],"monthly_launch":pin(PAIR/"month.launch.json"),
                       "monthly_private_lock":pin(PAIR/"MONTH_PRIVATE_LOCK.json"),
                       "monthly_started_while_daily_scheduler_alive":True},
            "frozen_predecessor_from_admission":admission["official"],"formal_written":False,
            "new_compute_started":False,"observer_acquired_lock":False}


def await_pair(deadline):
    previous = None
    while time.monotonic()<deadline:
        snapshot = live_state()
        pair_result = maybe(PAIR/"RESULT.json")
        alive = str(PARENT) in snapshot["processes"] and (
            "coordinator.py real --job mp43_dp54_20261208_1515" in snapshot["processes"][str(PARENT)]["argv"])
        stable = (alive,bool(pair_result),tuple(snapshot["openers"]))
        if stable!=previous:
            print(json.dumps({"at":snapshot["at"],"controller_alive":alive,"pair_result_present":bool(pair_result),
                              "lock_openers":snapshot["openers"]},ensure_ascii=False),flush=True)
            previous=stable
        if not alive and pair_result is not None:
            return snapshot,pair_result
        if not alive and not pair_result and PARENT not in snapshot["openers"]:
            # Publication can lag the first process poll when reading durable files.
            time.sleep(2)
            return live_state(), maybe(PAIR/"RESULT.json")
        time.sleep(12)
    return live_state(),None


def main():
    sys.addaudithook(audit)
    initial = live_state()
    if not (HERE/"FIRST_OBSERVATION.json").exists():
        save("FIRST_OBSERVATION.json",initial)
    deadline = time.monotonic()+2400
    while not ((DAILY/"NATIVE_RESULT.json").is_file() and maybe(PAIR/"daily.exit.json")):
        assert time.monotonic()<deadline
        time.sleep(8)
    daily = verify_daily()
    save("DAILY_VERIFICATION.json",daily)
    print(json.dumps({"daily":"PASS","keys":daily["output"]["actual_unique_keys"],
                      "fixed_B":daily["output"]["sample_keys"],"daily_pid":DAILY_PARENT},ensure_ascii=False),flush=True)
    final, joint = await_pair(deadline)
    pair_pin = pin(PAIR/"RESULT.json") if joint else None
    verified = False
    if joint:
        assert joint["acquisition"] == daily["controller_lock_acquisition"]
        assert joint["waits"]["daily"] == read(checked(daily["daily_parent"]["wait"]))
        assert joint["business"]["daily"]["result"]==daily["native_readback"]
        assert joint["business"]["daily"]["receipt"]==daily["receipt"]
        assert joint["business"]["daily"]["exits"] == [daily["native_phases"][key]["wait"] for key in ("compute","check")]
        branch_pids={PARENT,DAILY_PARENT,daily["scheduler"]["pid"],daily["overlap"]["monthly_parent_pid"]}
        branch_pids.update(p for v in daily["native_phases"].values() for p in (v["pid"],v["supervisor_pid"]))
        assert branch_pids.isdisjoint(final["openers"]) and str(PARENT) not in final["processes"]
        verified = joint["shared_fd_closed"] is True and joint["drain"]["all_other_openers_gone"] is True
    terminal={"at":now(),"pair_result":pair_pin,"source_status":None if joint is None else joint["status"],
              "same_original_lock_released":verified,"last_observed_state":final,
              "monthly_arithmetic_independently_evaluated":False}
    save("JOINT_TERMINAL_READBACK.json",terminal)
    result={"status":"PASS" if verified else "ISSUES","scope":TASK,"at":now(),"clickup_keys":["02:F03-03"],
            "controller_chat":"REF_REDACTED",
            "executed":[{"argv":sys.orig_argv,"exit_code":0 if verified else 1,"cwd":str(ROOT)}],
            "daily_acceptance":pin(HERE/"DAILY_VERIFICATION.json"),"joint_terminal":pin(HERE/"JOINT_TERMINAL_READBACK.json"),
            "first_observation":pin(HERE/"FIRST_OBSERVATION.json"),"observer_code":pin(Path(__file__).resolve()),
            "actual_keys":daily["output"]["actual_unique_keys"],"fixed_B":daily["output"]["sample_keys"],
            "B_differences":daily["output"]["sample_differences"],"partitions":daily["output"]["partition_count"],
            "shared_lock_released":verified,"pair_status_seen":terminal["source_status"],
            "native_daily_parent":daily["daily_parent"],"native_scheduler":daily["scheduler"],"native_phases":daily["native_phases"],
            "remaining":["controller formal adoption","full-key independent arithmetic and strict publication PIT outside scope"],
            "effects":{"new_compute":False,"shared_lock_acquired":False,"formal_written":False,
                       "clickup_written":False,"external_notifications":False}}
    save("RESULT.json",result)
    print(json.dumps(pin(HERE/"RESULT.json"),ensure_ascii=False),flush=True)
    return 0 if verified else 1


if __name__=="__main__":
    raise SystemExit(main())
