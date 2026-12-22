"""Controller's start and native wait for the one post-recovery day/month pair."""
from datetime import datetime,timedelta,timezone
from pathlib import Path
import json
import subprocess
import sys
import time

out=Path(__file__).resolve().parent
wave=out.parent
sys.path.insert(0,str(wave))
import coordinator
import joint_queue
from pair_binding import CONTRACT, DECISION, ISSUER, PY, REAL_LOCK, RELEASE, checked, pin, read, seal
from pair_parent import observed_openers, runtime
from test_fiscal_recovery import actual_arguments

def now():
    return datetime.now(timezone.utc)

release, c = coordinator.load_release(pin(RELEASE)["sha256"])
assert RELEASE.name=="RELEASE_V3.json"
queue=c["queue"]
lock=queue["lock"]
_, identity, available = runtime(c["installed"])
assert not observed_openers(REAL_LOCK)
testing=wave/"synthetic/joint_v3_actual/fiscal_recovery/RECOVERY_ACCEPTANCE.json"
assert read(testing)["status"]=="PASS_ACTUAL_PREDECESSORS_READ_ONLY_AND_ISOLATED_REFUSALS"
for name in ("build-joint-v3.exit","fiscal-recovery-v3.exit","queue-joint-v3.exit","joint-audit-v3.exit","synthetic-joint-v3.exit"):
    assert (wave/name).read_text().strip()=="0"
assert available()>=c["resource_group"]["rss"]
fiscal_owner,fiscal_fields,tech_owner,tech_fields=actual_arguments(queue)
daily=read(checked(queue["daily55_predecessor"]))
daily_owner={key:daily[key] for key in ("scope","pid","identity")}
resolutions=[]
for tag,owner,fields in (
    ("DAY55",daily_owner,{key:daily[key] for key in ("completion_evidence","native_terminals")}),
    ("TECH192707",tech_owner,tech_fields),("FISCAL201806_07",fiscal_owner,fiscal_fields),
):
    path=out/(tag+"_TERMINAL.json")
    body={"issuer_chat":ISSUER,"scope":owner["scope"],"disposition":"NATIVE_COMPLETE_AND_RELEASED",**fields}
    if path.is_file():
        assert read(path)==body
        ref=pin(path)
    else:
        ref=seal(path,body)
    resolutions.append({**owner,"verified_terminal_and_release":ref})
cleared=joint_queue.validate({"predecessors":resolutions,"shared_lock":lock,"start_at":now().isoformat()},queue,
                             identity,observed_openers(REAL_LOCK))
assert cleared["fiscal"]["recovered_parent_exit"]==1
assert cleared["fiscal"]["formal_receipt"]==fiscal_fields["recovery"]["formal_receipt"]
assert coordinator.read_daily(c).checked_predecessors({"predecessors":resolutions,"shared_lock":lock})
seal(out/"PRELAUNCH_READBACK.json",{"at":now().isoformat(),"closure":cleared,"released_contract":pin(CONTRACT),
                                    "release":release,"predecessors":resolutions,"production_started":False})
job_name="mp36_dp56_20261208_recovered_v3"
job=wave/"controller_runs"/job_name
assert not job.exists()
argv=[str(PY),"-I","-B",str(wave/"coordinator.py"),"real","--release-sha256",release["sha256"],
      "--job",job_name,"--wait-seconds","150"]
with (out/"native.stdout").open("xb") as log, (out/"native.stderr").open("xb") as err:
    proc=subprocess.Popen(argv,cwd=wave.parent.parents[3],stdout=log,stderr=err,stdin=subprocess.DEVNULL)
    try:
        until=time.monotonic()+45
        request_path=job/"REQUEST.json"
        request=None
        while time.monotonic()<until:
            if request_path.is_file():
                try:
                    request=read(request_path)
                except json.JSONDecodeError:
                    time.sleep(.05)
                    continue
                break
            assert proc.poll() is None, proc.returncode
            time.sleep(.12)
        assert request is not None
        assert request["pid"]==proc.pid and tuple(request["identity"])==identity(proc.pid)
        assert request["release"]==release and request["contract"]==pin(CONTRACT) and request["pair"]==c["pair"]
        begin=now()
        slot={"issuer_chat":ISSUER,"decision":DECISION,"request":pin(request_path),
              "controller_pid":proc.pid,"controller_identity":request["identity"],"release":release,
              "contract":pin(CONTRACT),"pair":c["pair"],"shared_lock":lock,"start_at":begin.isoformat(),
              "end_at":(begin+timedelta(minutes=24)).isoformat(),"predecessors":resolutions}
        assert joint_queue.validate(slot,queue,identity,observed_openers(REAL_LOCK))==cleared
        ref=seal(job/"JOINT_SLOT.json",slot)
        with (job/"JOINT_SLOT.sha256").open("x") as marker:
            marker.write(ref["sha256"]+"\n")
        seal(out/"LAUNCHED.json",{"submitted_at":now().isoformat(),"pid":proc.pid,"identity":request["identity"],
                                 "argv":argv,"request":pin(request_path),"slot":ref})
        print(json.dumps({"pid":proc.pid,"job":str(job),"slot":ref},ensure_ascii=False),flush=True)
        code=proc.wait()
    finally:
        # Do not cancel a launched worker merely because a pre-sign check failed.
        # A never-signed controller has a 150-second native timeout.
        if proc.poll() is None:
            proc.wait()
    seal(out/"WAIT.json",{"source":"ACTUAL_PARENT_WAIT","pid":proc.pid,"native_exit":code,"at":now().isoformat(),
                          "controller_result":pin(job/"RESULT.json") if (job/"RESULT.json").exists() else None})
    raise SystemExit(code)
