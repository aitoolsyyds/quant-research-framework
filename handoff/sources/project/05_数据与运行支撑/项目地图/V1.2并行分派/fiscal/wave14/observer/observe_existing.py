"""Observe one already-running fiscal attempt without claiming a lock or restarting it."""
from pathlib import Path
import argparse
import json
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import run_pair as p

A = p.A
PARENT, PRODUCTION = 93356, 93387


def openers():
    result=subprocess.run(["lsof","-Fp",str(A.HEAVY)],capture_output=True,text=True,check=False)
    return [int(line[1:]) for line in result.stdout.splitlines() if line.startswith("p")]


def read_complete(path):
    if not path.is_file():
        return None
    try:
        return A.read(path)
    except json.JSONDecodeError:
        # An exclusive create can be visible briefly before its complete JSON is flushed.
        return None


def snapshot(pids):
    phase = {}
    for role in ("compute","check"):
        launch = read_complete(p.RUN/f"{role}.launch.json")
        ident = read_complete(p.RUN/f"{role}.identity.json")
        waited = read_complete(p.RUN/f"{role}.exit.json")
        if launch:
            pid=launch["pid"]
            if role=="compute":
                assert pid==PRODUCTION
            now=A.process_identity(pid)
            if now:
                assert list(now)==launch["observed_process_identity"]
            if ident:
                assert ident["pid"]==pid and ident["ppid"]==PARENT
            if waited:
                assert waited["pid"]==pid and waited["source"]=="OWN_SUBPROCESS_WAIT"
            phase[role]={"pid":pid,"active":bool(now),"native_exit":None if not waited else waited["exit_code"],
                         "observed_start_identity":launch["observed_process_identity"]}
    current=A.process_identity(PARENT)
    if current:
        assert list(current)==pids["parent"]["identity"]
    buckets={period:len(list((p.OUT/f"period={period}").glob("bucket=*/commit.json")))
             for period in p.PERIODS}
    assert all(0<=count<=64 for count in buckets.values())
    return {"at":A.now(),"scope":p.SCOPE,"parent_alive":bool(current),"native":phase,
            "committed_buckets":buckets,"verification_visible":read_complete(p.HOME/"VERIFICATION.json") is not None}


def main(wait_seconds):
    admission=A.read(p.RUN/"admission.json")
    init=A.read(p.RUN/"compute.launch.json")
    child=A.read(p.RUN/"compute.identity.json")
    command=[str(A.PYTHON),"-B","-u",str(p.CODE),"child","compute"]
    assert init["pid"]==child["pid"]==PRODUCTION and child["ppid"]==PARENT
    assert init["argv"][:6]==command
    assert p.lock_ref()["inode"]==admission["lock_inode"]==child["inherited_lock_inode"]
    assert admission["code"]==A.pin(p.CODE) and admission["staged"]==A.pin(p.STAGING)
    controller=A.read(A.checked(admission["predecessors"]["controller_order_receipt"]))
    assert controller["scope"]==p.SCOPE and controller["staging"]==admission["staged"]
    baseline = admission["readback"]
    assert baseline["prior_pair_formal"] is True
    assert (baseline["official_months"], baseline["official_keys"]) == (102, 39225384)
    assert baseline["fiscal_index"] == controller["formal_index"]
    assert baseline["prior_formal_receipt"] == controller["prior_fiscal_formal_receipt"]
    assert admission["predecessors"]["technical_completion"] == controller["technical_completion"]
    captured_parent=A.process_identity(PARENT)
    handoff = p.HOME/"moderator_native_handoff_1557/LAUNCH.json"
    custodian = p.HOME/"moderator_fiscal_custody_1606/LIVE_PARENT_IDENTITY.json"
    outer = A.read(handoff)
    held = A.read(custodian)
    assert outer["pid"] == held["pid"] == PARENT
    assert outer["order"] == admission["predecessors"]["controller_order_receipt"]
    assert held["launch"] == A.pin(handoff)
    assert captured_parent and list(captured_parent) == held["identity"]
    assert captured_parent[0] == outer["controller_pid"]
    assert list(A.process_identity(PRODUCTION))==init["observed_process_identity"]
    observed=openers()
    assert {PARENT,PRODUCTION}.issubset(observed)
    cmd=subprocess.check_output(["/bin/ps","-ww","-p",str(PARENT),"-o","command="],text=True,timeout=5).strip()
    assert "fiscal/wave14/run_pair.py run " in cmd and admission["staged"]["sha256"] in cmd
    bound={"at":A.now(),"status":"OBSERVED_EXISTING_RUN_LOCKED","scope":p.SCOPE,
           "parent":{"pid":PARENT,"identity":list(captured_parent),"argv_readback":cmd},
           "producer":{"pid":PRODUCTION,"identity":init["observed_process_identity"],"ppid":PARENT},
           "controller_order":admission["predecessors"]["controller_order_receipt"],"admission":A.pin(p.RUN/"admission.json"),
           "staged":admission["staged"],"lock":p.lock_ref(),"observed_lock_openers":observed,
           "producer_launch":A.pin(p.RUN/"compute.launch.json"),"controller_native_launch":A.pin(handoff),
           "independent_parent_custody":A.pin(custodian),"production_started_by_this_observer":False}
    A.save(HERE/"OBSERVED_START.json",bound)
    end=time.monotonic()+wait_seconds
    previous=None
    while True:
        now=snapshot(bound)
        statuses=now["native"]
        key=(now["parent_alive"], tuple((k,v["native_exit"]) for k,v in statuses.items()),
             tuple(v//16 for v in now["committed_buckets"].values()),now["verification_visible"])
        if key!=previous:
            print(json.dumps(now,ensure_ascii=False),flush=True)
            previous=key
        if not now["parent_alive"] and not any(v["active"] for v in statuses.values()):
            lock_openers=openers()
            assert {PARENT,*[v["pid"] for v in statuses.values()]}.isdisjoint(lock_openers)
            terminal=now|{"observed_lock_openers":lock_openers,"start":A.pin(HERE/"OBSERVED_START.json"),
                  "success":now["verification_visible"] and set(statuses)=={"compute","check"}
                            and all(v["native_exit"]==0 for v in statuses.values())}
            A.save(HERE/"TERMINAL_OBSERVATION.json",terminal)
            return 0 if terminal["success"] else 1
        if time.monotonic()>=end:
            return 75
        time.sleep(15)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait",type=int,default=3600)
    raise SystemExit(main(parser.parse_args().wait))
