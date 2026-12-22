"""Verify the Day55 interface without a real slot, scheduler run, or original lock."""
import fcntl
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import mkdtemp

import launch55 as L

P,S,R,D = L.P,L.S,L.R,L.D
HERE=L.HERE


def execute(argv, label):
    result=subprocess.run(argv,capture_output=True,text=True,timeout=35,cwd=S.BOARD)
    out,err=(HERE/f"{label}.{suffix}" for suffix in ("stdout","stderr"))
    with out.open("x") as handle: handle.write(result.stdout)
    with err.open("x") as handle: handle.write(result.stderr)
    P.write(HERE/f"{label}.exit.json",{"argv":argv,"exit":result.returncode,
             "stdout":S.pin(out),"stderr":S.pin(err)})
    return result, S.pin(HERE/f"{label}.exit.json")


def verify_private_fd(installed):
    home=Path(mkdtemp(prefix="private-fd-fixture-",dir=HERE))
    lease,wrong=home/"controller.synthetic.lock",home/"wrong.synthetic.lock"
    lease.touch(exist_ok=False)
    wrong.touch(exist_ok=False)
    private=home/"daily-private-state"
    private.mkdir()
    with lease.open("rb") as held,wrong.open("rb") as unrelated:
        fd=held.fileno()
        no_lock=D.verify_inherited_fd(installed,fd,lease,private)
        assert no_lock.returncode!=0 and "PRODUCTION_LEASE_WAS_NOT_HELD" in no_lock.stderr
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        accepted=D.verify_inherited_fd(installed,fd,lease,private)
        refused=D.verify_inherited_fd(installed,unrelated.fileno(),lease,private)
        assert accepted.returncode==0 and accepted.stdout.strip()==str(fd)
        assert refused.returncode!=0 and "PRODUCTION_LEASE_FILE_IDENTITY" in refused.stderr
    outcomes={k:{"argv":v.args,"exit":v.returncode,"stdout":v.stdout,"stderr":v.stderr}
              for k,v in (("held_fd",accepted),("unlocked_fd",no_lock),("wrong_inode",refused))}
    return {"fixture":str(home),"outputs":outcomes,"real_lock":str(R.LOCK),"shared_lock_acquired":False}


def monthly_overlap(bound):
    path=S.PARALLEL/"monthly/wave24/MONTH_CONTROL.json"
    assert path.is_file()
    monthly=S.read(path)
    m=monthly["month"]
    year=L.W.checked(m["year_readset"])
    both=set(Path(r["path"]) for r in bound["input_refs"]) & {
        Path(r["path"]) for r in year["prepared_payloads"]+year["B_payloads"]+year["public_references"]}
    assert not ({Path(x["path"]) for x in bound["cache"]} & {Path(x["path"]) for x in year["prepared_payloads"]})
    roots=[Path(bound["board"]),Path(m["owner"])]
    assert not (roots[0].is_relative_to(roots[1]) or roots[1].is_relative_to(roots[0]))
    assert monthly["share_lock"]==str(R.LOCK) and m["private_lock"]!=bound["private_scheduler_lock"]
    assert not any(Path(x).exists() for x in (m["state"],m["output"],bound["native_state"],bound["output"]))
    assert bound["installed"]==monthly["installed"]
    cap=bound["caps"]
    month_work=monthly["resource"]["work_resource"]
    cap_disk=cap["min_free_disk_bytes"]+cap["output_bytes"]+month_work["output_bytes"]
    cap_mem=cap["rss_bytes"]+month_work["rss_bytes"]
    resources=S.load("_daily55_readonly_capacity",S.PIPE/"scheduler_v2/processes.py")
    actual={"at":R.now(),"memory_available":resources.memory_available(),
            "disk_free_by_owner_parent":{str(p.parent):shutil.disk_usage(p.parent).free for p in roots},
            "shared_lock_observation":R.process_snapshot()}
    assert actual["memory_available"]>=cap_mem and all(n>=cap_disk for n in actual["disk_free_by_owner_parent"].values())
    return {"monthly_scope":m["scope"],"monthly_native_control":S.pin(path),"monthly_owner":m["owner"],
            "monthly_private_lock":m["private_lock"],"daily_owner":bound["board"],
            "daily_private_lock":bound["private_scheduler_lock"],
            "declared_pair_rss_bytes":cap_mem,"declared_pair_threads":cap["threads"]+month_work["threads"],
            "declared_pair_output_bytes":cap["output_bytes"]+month_work["output_bytes"],
            "required_free_bytes_with_reserve":cap_disk,"readonly_path_intersections":sorted(map(str,both)),
            "prepared_market_part_intersection":0,"resources":actual,
            "monthly_input_bodies_opened":0,"isolated_outputs_and_state":True,
            "requires_actual_joint_slot":True,"native_concurrent_production_started":False}


def main():
    bound=S.read(L.MATERIAL)
    assert bound==L.prospective_binding() and not L.BOARD.exists()
    interface=S.read(HERE/"PAIR_DAILY_BINDING.json")
    assert interface["daily"]["staging"]==S.pin(L.MATERIAL) and interface["daily"]["launcher"]==bound["launcher"]
    assert not interface["controller_slot_supplied"]
    args=[R.PYTHON,"-B","-u",str(HERE/"launch55.py")]
    facts, ref=execute(args+["predecessor-readback"],"predecessor_readback")
    assert facts.returncode==0
    actual=json.loads(facts.stdout)
    assert actual==L.predecessor_facts()
    P.write(HERE/"PREDECESSOR_EVIDENCE.json",actual)
    missing=HERE/"NO_REAL_CONTROLLER_SLOT.json"
    assert not missing.exists()
    refuse, ref2=execute(args+["run-inherited","--slot",str(missing),"--slot-sha256","0"*64,
                                  "--production-lease-fd","99"],"missing_slot")
    assert refuse.returncode!=0 and not refuse.stdout and missing.name in refuse.stderr
    denial=[candidate for candidate in HERE.glob("REFUSAL_OR_FAILURE_*.json") if S.read(candidate)["slot"]==str(missing)]
    assert len(denial)==1 and S.read(denial[0])["scheduler_started_receipt"] is None
    assert not (HERE/"launch-owner.lock").exists() and not L.BOARD.exists()
    fixture=verify_private_fd(bound["installed"])
    month=monthly_overlap(bound)
    record={"status":"PASS_DAILY55_INHERITED_ENTRY_AND_DISJOINT_MONTHLY_PLAN","at":R.now(),"scope":L.TASK,
            "predecessor":S.pin(HERE/"PREDECESSOR_EVIDENCE.json"),"predecessor_command":ref,
            "missing_slot_command":ref2,"actual_missing_slot_refusal":S.pin(denial[0]),
            "inherited_guard_private_fixture":fixture,"real_monthly_candidate":month,"real_slot_issued":False,
            "real_lock_opened":False,"native_recompute_started":False,"formal_written":False}
    P.write(HERE/"INTERFACE_VERIFICATION.json",record)
    print(json.dumps(S.pin(HERE/"INTERFACE_VERIFICATION.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
