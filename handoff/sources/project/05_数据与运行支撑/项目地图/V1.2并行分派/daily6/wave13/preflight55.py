"""Read official Daily54 and run only the original Daily55 plan in an isolated owner."""
from collections import Counter
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W12 = HERE.with_name("wave12")
sys.path.insert(0,str(W12))
import launch54 as old

H, W, S, R, D = old.H, old.W, old.S, old.R, old.D
TASK = "other39-daily6.55.2023"
PRIOR = old.TASK
KEYS, SAMPLES, FRAMES = 71436, 72, 1475
FROZEN = S.FROZEN/TASK/"execution_v1"
BOARD = S.BOARD/"V1.2全量验收/daily6_wave13_55_2023_run_001"
FORMAL = W12/"moderator_54_acceptance/FORMAL_ACCEPTANCE.json"
PAIR = S.PARALLEL/"monthly/wave23/controller_runs/mp43_dp54_20261208_1515"
NATIVE = W12/"NATIVE_RESULT.json"


def write(path, value):
    assert path.resolve()==path and path.is_relative_to(HERE)
    with path.open("x",encoding="utf-8") as stream:
        json.dump(value,stream,ensure_ascii=False,indent=2)
        stream.write("\n")


def official_position():
    raw = H.raw_formal()["raw"]
    accept = S.read(FORMAL)
    candidate = W.checked(accept["candidate"])
    before = json.loads(raw[H.L.PROGRESS])[S.AXIS]
    assert accept["status"]=="PASS_DAILY6_54_2023_OFFICIAL" and accept["repeat_added"]==0
    assert accept["task"]==PRIOR and accept["added"]==[PRIOR] and accept["progress"]==before
    assert (before["accepted_bucket_years"],before["planned_bucket_years"],before["accepted_keys"])==(893,1024,53208366)
    matrix = H.frozen_matrix()
    agenda = H.QUEUE/"QUEUE.json"
    queue = S.read(agenda)["tasks"]
    events = {}
    for line in raw[H.L.EVENTS].splitlines():
        event = json.loads(line)
        task = event.get("task_id")
        if event.get("event") == S.EVENT:
            assert task not in events and task in matrix and event["slots"]==[task]
            assert (event["keys"],event["samples"])==(matrix[task]["keys"],matrix[task].get("samples",72))
            events[task]=event
        else:
            assert task not in matrix and set(event.get("slots") or []).isdisjoint(matrix)
    assert len(events)==before["accepted_bucket_years"] and sum(e["keys"] for e in events.values())==before["accepted_keys"]
    assert len(matrix)==before["planned_bucket_years"] and sum(row["keys"] for row in matrix.values())==before["planned_keys"]
    missing = [key for key in queue if key not in events]
    assert set(missing)==matrix.keys()-events.keys() and len(missing)==len(set(missing))==131
    assert queue[queue.index(PRIOR)+1]==missing[0]==TASK
    event = events[PRIOR]
    assert event["evidence"]==accept["candidate"] and event["keys"]==66312 and event["samples"]==72
    assert candidate["result"]==S.pin(NATIVE) and candidate["task_id"]==PRIOR
    branch = W.checked(candidate["result"])
    assert branch["status"]=="PASS" and branch["receipt"]==candidate["B_receipt"]
    assert branch["scheduler_exit"]==S.pin(old.BOARD/"native/scheduler.exit.json")
    assert W.checked(branch["scheduler_exit"])["native_exit"]==0
    pair_path = PAIR/"RESULT.json"
    pair = S.read(pair_path)
    assert pair["status"]=="PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
    assert pair["business"]["daily"]["result"]==candidate["result"]
    assert pair["waits"]["daily"]["native_exit"]==0 and pair["waits"]["month"]["native_exit"]==0
    assert not pair["formal_write"]
    wait = W.checked(candidate["outer_wait"])
    assert wait==pair["waits"]["daily"] and wait["source"]=="OWN_SUBPROCESS_WAIT"
    assert candidate["pair"]==S.pin(pair_path)
    return {"current_earliest":TASK,"formal_52":events["other39-daily6.52.2023"],
            "formal_54":event,"formal_54_acceptance":S.pin(FORMAL),"prior_pair_terminal":S.pin(pair_path),
            "prior_daily_wait":candidate["outer_wait"],"prior_actor_scheduler":branch["scheduler_exit"],
            "prior_axis":before,"frozen_queue":S.pin(agenda),"ledger_files":{name:S.pin(S.CTL/name) for name in raw}}


def input_plan():
    entry = H.frozen_matrix()[TASK]
    ready = S.read(FROZEN/"READY.json")
    projection = S.read(FROZEN/"PROJECTION_SCOPE.json")
    plan, samples = [W.checked(ready[key]) for key in ("first_bucket_plan","sample_plan")]
    frozen_scope = W.checked(entry["scope"])
    assert (entry["keys"],entry["samples"],entry["bucket"],entry["year"])==(KEYS,SAMPLES,55,"2023")
    assert not entry["special_open_input_required"] and plan["scope"]==ready["scope"]
    assert plan["output_keys"]==ready["full_keys"]==frozen_scope["keys"]==KEYS
    assert projection["plan"]==ready["first_bucket_plan"] and projection["samples"]==ready["sample_plan"]
    assert samples["samples"]==frozen_scope["samples"] and samples["tolerance"]=={"abs":1e-12,"rel":1e-12}
    keys = [tuple(row["key"]) for row in samples["samples"]]
    assert len(set(keys))==len(keys)==SAMPLES and dict(Counter(k[2] for k in keys))=={source:12 for source in S.SOURCES}
    assert len(plan["parts"])==12 and plan["exact_candidate_frame_count"]==FRAMES
    refs=[S.pin(FROZEN/"READY.json"),S.pin(FROZEN/"PROJECTION_SCOPE.json"),entry["scope"],
          ready["first_bucket_plan"],ready["sample_plan"],ready["targets"]]
    pinned = plan["controls"]+list(plan["code"].values())+list(plan["source_bindings"].values())
    pinned += [plan[k] for k in ("calendar","qual_commit","qual_index","qual_npz","census","native_index")]
    return entry,ready,plan,samples,projection,refs,{ref["path"]:ref for ref in pinned+plan["parts"]}


def scope_inventory():
    assert BOARD.resolve()==BOARD and BOARD.is_relative_to(S.BOARD/"V1.2全量验收")
    assert not BOARD.exists() and not S.owned_native(TASK).exists()
    assert not any((FROZEN/name).exists() for name in ("PROJECTION.json","EXPECTED_READY.json","EXPECTED_CANDIDATE.json"))
    results = subprocess.check_output(["rg","--files","--hidden","--no-ignore","-g","RESULT_READY.json","-g","SEGMENT_READY.json",
                      "-g","!**/.venv*/**",str(S.BOARD),str(S.PARALLEL)],text=True,timeout=30)
    prior = []
    for path in results.splitlines():
        body = S.read(path)
        coordinate = body.get("scope")
        if (TASK in (body.get("task"),body.get("task_id"),body.get("scope_id")) or
            (isinstance(coordinate,dict) and coordinate.get("bucket")==55 and coordinate.get("year")=="2023"
             and body.get("version")=="OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1" and body.get("origin")=="REAL")):
            prior.append(S.pin(path))
    assert not prior, prior
    live = R.process_snapshot()
    ps = subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="],text=True,timeout=8)
    matches = []
    for line in ps.splitlines():
        pid, state, argv = line.strip().split(maxsplit=2)
        if "python" in argv.split(maxsplit=1)[0].lower() and (TASK in argv or str(BOARD) in argv) and not state.startswith("Z"):
            matches.append(int(pid))
    assert not matches
    return {"planned_owner":str(BOARD),"planned_state":str(BOARD/"state"),"planned_private_lock":str(BOARD/"state/scheduler.lock"),
            "planned_output":str(BOARD/"outputs/real_first"),"existing_manifest_matches":prior,
            "existing_processes":matches,"native_manifest_files_checked":len(results.splitlines()),
            "canonical_old_owner":str(S.owned_native(TASK)),"resource_observation":live}


def install_audit(manifest):
    allow = {Path(path) for path in manifest}
    opened=Counter()
    def guard(event,args):
        assert event!="fcntl.flock"
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0])).resolve()
        assert path!=R.LOCK
        if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            assert path.is_relative_to(HERE), path
        if path.is_relative_to(S.BOARD) and path.suffix in (".parquet",".npz",".csv",".gz",".zip",".npy"):
            assert path in allow, path
            opened[str(path)]+=1
    sys.addaudithook(guard)
    return opened


def native_call(argv,label,cwd):
    finished=subprocess.run(argv,cwd=cwd,capture_output=True,text=True,timeout=45)
    log=HERE/f"{label}.stdout"
    error=HERE/f"{label}.stderr"
    log.write_text(finished.stdout)
    error.write_text(finished.stderr)
    record={"argv":argv,"cwd":str(cwd),"exit":finished.returncode,"stdout":S.pin(log),"stderr":S.pin(error)}
    write(HERE/f"{label}.exit.json",record)
    assert finished.returncode==0, finished.stderr
    return record,json.loads(finished.stdout)


def main():
    entry,ready,plan,samples,projection,refs,manifest=input_plan()
    opened=install_audit(manifest)
    official = official_position()
    owner = scope_inventory()
    tested = S.validate_input(entry|{"plan":ready["first_bucket_plan"]},hash_cache=True)
    assert tested["verified_references"]==len(manifest)==31 and tested["verified_prepared_parquet_hashes"]==12
    assert tested["qualification_coordinates"]*6==KEYS and tested["raw_archive_reads"]==0
    S.verify_pins(refs+list(projection["code"].values()))
    oracle = S.load("_daily55_original_oracle",S.FROZEN/"oracle_job.py")
    materializer, _ = oracle.bind(FROZEN)
    _,_,frozen_samples,frames=materializer.preflight()
    assert frozen_samples==samples and sum(len(r["windows"]) for r in frames["observations"].values())==FRAMES
    control=FunctionType(H.preflight_control.__code__,H.preflight_control.__globals__ | {
        "HERE":HERE,"TASK":TASK,"FROZEN":FROZEN,"BOARD_OWNER":BOARD,"write":write})
    sandbox=Path(mkdtemp(prefix="daily55-control-",dir=HERE))/"owner"
    plans=control(sandbox,{"keys":KEYS,"frozen_references":refs},isolated=True)
    exact=plans["dry_runs"]["exact_registry"]
    legacy=plans["dry_runs"]["legacy_registry"]
    assert exact["native_exit"]==0 and legacy["native_exit"]==2
    assert W.checked(legacy["exit"])["native_exit"]==2
    assert W.checked(exact["exit"])["native_exit"]==0
    candidate=S.read(W12/"START_CANDIDATE.json")
    installed=candidate["installed"]
    S.verify_pins([installed[k] for k in ("entry","manifest","scheduler")])
    original_argv = R.command(Path(plans["config"]["path"]),Path(plans["exact_policy"]["path"]),"plan")
    fresh_argv = list(original_argv)
    fresh_argv[3]=installed["scheduler"]["path"]
    installed_exit,replay=native_call(fresh_argv,"installed_plan",sandbox)
    assert replay["dry_run"] and replay["tasks"]==exact["body"]["tasks"] and replay["tasks"][0]["id"]==TASK
    runtime_exit,runtime=native_call(D.runtime_readback_argv(installed),"installed_runtime",sandbox)
    assert not runtime["real_task_started"]
    assert official_position()==official
    assert not BOARD.exists() and not (sandbox/"state").exists() and not (sandbox/"outputs").exists()
    mem=S.load("_daily55_resource_snapshot",S.PIPE/"scheduler_v2/processes.py")
    disk=shutil.disk_usage(BOARD.parent).free
    resources={"at":R.now(),"available_memory_bytes":mem.memory_available(),"available_disk_bytes":disk,
               "lsof":R.process_snapshot(),"shared_lock":{"path":str(R.LOCK),"inode":R.LOCK.stat().st_ino,
                                                           "device":R.LOCK.stat().st_dev},
               "heavy_lock_attempted":False}
    doc={"status":"PASS_DAILY55_FORMAL_AND_ORIGINAL_READONLY_PLAN","at":R.now(),"scope":TASK,
         "keys":KEYS,"B_samples":SAMPLES,"frame_count":FRAMES,"official":official,"ownership":owner,
         "readset":{"hashes":list(manifest.values()),"raw_archive_bytes":0,"quote_payload_decoded":False,
                    "prepared_parts":len(plan["parts"]),"prepared_bytes":sum(x["bytes"] for x in plan["parts"]),
                    "logical_input_bytes":plan["logical_encoded_bytes"],"caps":plan["caps"],
                    "qualification_and_reference_check":tested,"frozen_references":refs,"plan":ready["first_bucket_plan"],
                    "frozen_samples":ready["sample_plan"],"source_versions":plan["sources"],"source_bindings":plan["source_bindings"],
                    "oracle_programs":projection["code"],"observed_approved_file_body_opens":dict(opened)},
         "roles":W.checked(plans["exact_policy"]),"original_native":plans,"original_native_replay_argv":original_argv,
         "installed_native":installed_exit,"installed_runtime":runtime_exit,"installed":installed,"resources":resources,
         "production_began":False,"formal_written":False}
    write(HERE/"PREFLIGHT.json",doc)
    print(json.dumps({"found":TASK,"keys":KEYS,"B_samples":SAMPLES,"frozen_input_files":len(manifest),
                      "original_exit":0,"installed_exit":installed_exit["exit"],"status":doc["status"]},ensure_ascii=False))


if __name__=="__main__":
    main()
