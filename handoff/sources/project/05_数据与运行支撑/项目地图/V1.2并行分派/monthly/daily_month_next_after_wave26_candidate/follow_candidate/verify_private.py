"""Run the real follower against true short OS subprocesses in private fixture roots."""
from pathlib import Path
import json
import os
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import follow as F


STUB = '''from datetime import datetime, timezone
import fcntl, hashlib, json, os
from pathlib import Path
import subprocess, sys, time

TARGET = Path(__file__).resolve()
BASE = TARGET.parents[1]
M = BASE / "managed_pair_candidate"
A = BASE / "adoption_candidate"
FISCAL = BASE / "fiscal-private.json"
JOB = M / "controller_runs/day01-month31-after-fiscal128"
PAIR = ["other39-daily6.01.2024", "month61.31.2018"]
OWNER = "REF_REDACTED"
DECISION = "RUN_DAILY01_2024_AND_MONTH31_2018_AFTER_FISCAL128"
TOTALS = {"MONTH61_formal_axis_current": [662,19069210],"OTHER39_daily6_formal_axis_current":[904,53960706]}
C = json.loads((BASE/"config.json").read_text())
mode = sys.argv[1]

def now():
 return datetime.now(timezone.utc).isoformat()

def pin(p):
 raw=p.read_bytes()
 return {"path":str(p),"bytes":len(raw),"sha256":hashlib.sha256(raw).hexdigest()}

def put(p, val):
 with p.open("x") as s: json.dump(val,s)
 return pin(p)

def read(p):
 return json.loads(p.read_text())

def emit(val, code=0):
 print(json.dumps(val))
 raise SystemExit(code)

def trace(verb):
 with (BASE/"operations.log").open("a") as s: s.write(verb+"\\n")

def lock_id():
 p=BASE/"private.lock"; i=p.stat()
 return {"path":str(p),"device":i.st_dev,"inode":i.st_ino}

flags={"production_started":False,"production_lock_opened":False,"formal_write":False,"issued":False}
if TARGET.name=="controller.py":
 if mode=="preflight":
  gate= "WAIT_FOR_COORDINATOR_STAGE_WITH_CURRENT_ORIGINAL_QUEUE" if (BASE/"READY").exists() else "WAIT_FOR_WAVE26_ACTUAL_AB_FORMAL128_AND_SAME_INODE_RELEASE"
  emit(dict(status="PENDING_NO_COMPUTE",reason=gate,**flags),75)
 if mode=="stage":
  trace(mode)
  put(M/"PAIR_INPUTS.json",{"private_fixture":True})
  if C.get("stage_error"): emit({"reason":"private partial stage error"},21)
  emit(dict(status="READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE",pair=PAIR,stage=True,
            contract_sha256="private-contract",fiscal=pin(FISCAL),**flags))
 if mode=="dispatch":
  trace(mode)
  JOB.mkdir(parents=True)
  args=[sys.executable,"-I","-B","-u",str(TARGET),"parent",*sys.argv[2:]]
  out,err=JOB/"parent.stdout",JOB/"parent.stderr"
  with out.open("xb") as outputs,err.open("xb") as errors:
   proc=subprocess.Popen(args,stdout=outputs,stderr=errors,cwd=BASE)
   started=put(JOB/"LAUNCH.json",{"argv":args,"pid":proc.pid,"dispatcher_pid":os.getpid(),"at":now(),"fixture":True})
   code=proc.wait()
  result=pin(JOB/"RESULT.json") if (JOB/"RESULT.json").is_file() else None
  receipt=put(JOB/"WAIT.json",{"source":"ACTUAL_PARENT_WAIT","pid":proc.pid,"native_exit":code,"at":now(),
        "controller_result":result,"launch":started,"stdout":pin(out),"stderr":pin(err)})
  emit(receipt,code)
 if mode=="parent":
  put(JOB/"REQUEST.json",{"pid":os.getpid(),"pair":PAIR,"identity":[os.getpid(),"private-fixture"],
                           "contract_sha256":"private-contract","at":now()})
  if C.get("foreign_slot"): put(JOB/"JOINT_SLOT.json",{"FOREIGN_FIXTURE":True})
  end=time.monotonic()+2
  while not (JOB/"JOINT_SLOT.sha256").is_file() and time.monotonic()<end: time.sleep(.02)
  if not (JOB/"JOINT_SLOT.sha256").is_file(): raise SystemExit(19)
  lock=lock_id()
  with Path(lock["path"]).open("rb") as f:
   fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
   if C.get("native_error"): raise SystemExit(13)
   branches={}
   for branch in ("daily","month"):
    phases=[]
    for phase in ("compute","check"):
     run=subprocess.run([sys.executable,"-I","-B","-c","pass"])
     phases.append(put(JOB/(branch+"_"+phase+".json"),{"phase":phase,"actual_exit":run.returncode,"fixture":True}))
    branches[branch]=phases
   put(JOB/"RESULT.json",{"private_fixture":True,"shared":lock,"branches":branches})
  raise SystemExit(0)
 if mode=="slot-binding":
  trace(mode)
  req=read(JOB/"REQUEST.json"); os.kill(req["pid"],0)
  emit({"issuer_chat":OWNER,"decision":DECISION,"pair":PAIR,"contract_sha256":req["contract_sha256"],
        "request":pin(JOB/"REQUEST.json"),"controller_pid":req["pid"],"controller_identity":req["identity"],
        "shared_lock":lock_id(),"fiscal_formal":pin(FISCAL),
        "wave26_handoff":{"final":pin(FISCAL),"counts":[128,49305672],"fiscal128_closed_at":read(FISCAL)["closed_at"]}})

def native():
 return pin(JOB/"WAIT.json"),pin(JOB/"RESULT.json")

if TARGET.name=="release.py":
 if mode=="release":
  trace(mode); lock=lock_id()
  with Path(lock["path"]).open("rb") as f: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
  p,r=native()
  put(JOB/"SAME_INODE_RELEASE.json",lock|{"source":"EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",
        "acquired":True,"closed":True,"parent_actual_wait":p,"pair_result":r,"closed_at":now()})
 p,r=native()
 emit({"status":"ACTUAL_PAIR_DAY01_MONTH31_RELEASED","pair":PAIR,"actual_parent_wait":p,
       "original_result":r,"same_inode_release":pin(JOB/"SAME_INODE_RELEASE.json"),"formal_write":False})

p,r=native()
proof={"parent_wait":p,"pair":r,"same_inode_release":pin(JOB/"SAME_INODE_RELEASE.json"),
       "fiscal128":{"final":pin(FISCAL)},"projected_counts":TOTALS}
if mode=="review":
 trace(mode)
 put(A/"review-private.json",proof)
 emit({"evidence":proof,"status":"private actual subprocess independent review"})
if mode=="plan":
 assert read(A/"review-private.json")==proof
 emit({"issuer_chat":OWNER,"decision":"POST_REAL_DAILY01_2024_MONTH31_2018_AFTER_FISCAL128",
       "pair":PAIR,"evidence":proof,"formal_output":str(A/"FORMAL_POST.json")})
if mode=="post-once":
 trace(mode)
 if C.get("post_error"): emit({"reason":"private original post actual failure"},28)
 subprocess.run([sys.executable,"-I","-B","-c", "from pathlib import Path; import sys; Path(sys.argv[1]).write_text('{}')",str(A/"FORMAL_POST.json")],check=True)
 grant=pin(Path(sys.argv[sys.argv.index("--grant")+1]))
 put(A/"FINAL_READBACK.json",{"status":"NATIVE_PAIR_FORMAL_READBACK_PASSED","scope":PAIR,"native_wait":p,
      "native_result":r,"same_inode_release":proof["same_inode_release"],"fiscal_final":pin(FISCAL),"formal_grant":grant,
      "counts":TOTALS,"key_total_this_pair":96573,"sample_total_this_pair":1536,"repeat_added":0})
 emit({"status":"private coordinator post subprocess finished"})
if mode=="final-readback":
 file=A/"FINAL_READBACK.json"
 if not file.is_file(): emit({"reason":"private final absent"},75)
 emit(read(file))
'''


def setup(root, **settings):
    root.mkdir()
    base, home = root / "pair", root / "follow"
    base.mkdir()
    home.mkdir()
    managed, adoption = base/"managed_pair_candidate", base/"adoption_candidate"
    managed.mkdir()
    adoption.mkdir()
    for script in (managed/"controller.py",managed/"release.py",adoption/"adopt.py"):
        script.write_text(STUB,encoding="utf-8")
    proof = base/"fiscal-private.json"
    F.write(proof, {"status":"WAVE26_FISCAL128_READBACK","scope":F.FISCAL_SCOPE,"closed_at":"2020-01-01T00:00:00+00:00",
                    "private_fixture":True})
    (base/"private.lock").touch()
    F.write(base/"config.json",settings)
    return F.Driver(home,base,base,proof,{})


def refuse(call, word, typ=F.Preserve):
    try:
        call()
    except typ as exc:
        assert word in str(exc), repr(exc)
        return str(exc)
    raise AssertionError("expected refusal: "+word)


def operations(driver):
    return (driver.base/"operations.log").read_text().splitlines()


def run(root):
    success=setup(root/"success")
    assert success.preview()["actual_exit"] == 75
    refuse(lambda:success.follow(0),"WAIT_FOR_WAVE26_ACTUAL_AB_FORMAL128_AND_SAME_INODE_RELEASE",F.Pending)
    assert not (success.base/"operations.log").exists()
    (success.base/"READY").touch()
    completed=success.follow(0)
    trace=operations(success)
    assert completed["key_total"] == 96573 and completed["fixed_samples"] == 1536
    assert trace==["stage","dispatch","slot-binding","release","review","post-once"], trace
    assert success.follow(0) == completed and operations(success)==trace
    assert F.read(success.board/"DISPATCH_WAIT.json")["actual_exit"]==0
    assert F.read(success.job/"WAIT.json")["native_exit"]==0
    assert all(F.read(Path(p["path"]))["actual_exit"] == 0
               for phase in F.read(success.job/"RESULT.json")["branches"].values() for p in phase)
    (success.board/"POST.json").rename(success.board/"POST.fixture-preserved.json")
    (success.board/"FINAL_READBACK.json").rename(success.board/"FINAL_READBACK.fixture-preserved.json")
    assert success.follow(0) == completed and operations(success)==trace
    assert not (success.board/"POST.json").exists()

    failed_stage=setup(root/"stage-error",stage_error=True)
    (failed_stage.base/"READY").touch()
    for _ in range(2): refuse(lambda:failed_stage.follow(0),"actual exit 21")
    assert operations(failed_stage)==["stage"]

    unknown=setup(root/"stage-unknown")
    unknown.board.mkdir()
    F.write(unknown.stage_intent(),{"argv":unknown.cmd(unknown.controller,"stage")})
    refuse(lambda:unknown.follow(0),"UNKNOWN_ACTUAL_OUTCOME_DO_NOT_REPEAT:STAGE")
    assert not (unknown.base/"operations.log").exists()
    external=setup(root/"external")
    (external.managed/"PAIR_INPUTS.json").touch()
    refuse(lambda:external.follow(0),"EXTERNAL_OR_PREEXISTING_STAGE")
    assert not (external.base/"operations.log").exists()

    failed_native=setup(root/"native-error",native_error=True)
    (failed_native.base/"READY").touch()
    for _ in range(2): refuse(lambda:failed_native.follow(0),"ACTUAL_PAIR_PARENT_EXIT_13")
    assert operations(failed_native)==["stage","dispatch","slot-binding"]
    assert F.read(failed_native.job/"WAIT.json")["native_exit"]==13
    assert not (failed_native.job/"SAME_INODE_RELEASE.json").exists()

    failed_post=setup(root/"post-error",post_error=True)
    (failed_post.base/"READY").touch()
    for _ in range(2): refuse(lambda:failed_post.follow(0),"actual exit 28")
    assert operations(failed_post).count("post-once")==1
    assert not (failed_post.adoption/"FINAL_READBACK.json").exists()

    competing=setup(root/"foreign-slot",foreign_slot=True)
    (competing.base/"READY").touch()
    refuse(lambda:competing.follow(0),"PREEXISTING_OR_UNKNOWN_SLOT")
    until=time.monotonic()+5
    while not (competing.job/"WAIT.json").is_file() and time.monotonic()<until: time.sleep(.1)
    assert F.read(competing.job/"WAIT.json")["native_exit"]==19
    assert F.read(competing.job/"JOINT_SLOT.json")=={"FOREIGN_FIXTURE":True}
    assert not (competing.job/"JOINT_SLOT.sha256").exists()
    return {"status":"PASS_PRIVATE_ORIGINAL_ENTRY_CONDITIONAL_FOLLOW_REAL_SUBPROCESSES", "real_short_success_sequence":trace,
            "private_A_B_child_exits":[0,0,0,0], "prior_missing_waited":True, "successful_reentry_writes":0,
            "missing_follower_post_and_final_receipts_recovered_from_original_readback":True,
            "failed_partial_stage_actual_exit":21, "failed_or_unknown_stage_replays":0, "foreign_stage_refused":True,
            "failed_native_parent_actual_exit":13,"native_replay_after_failure":0,
            "foreign_slot_preserved_actual_parent_exit":19, "foreign_slot_resigned":False,
            "failed_post_actual_exit":28, "post_failure_replays":0,
            "production_started":False,"production_lock_opened":False,"formal_written":False}


if __name__=="__main__":
    def audit(event,args):
        if event=="open" and not isinstance(args[0],int):
            path=Path(os.fsdecode(args[0])).resolve()
            if path.name=="v12-heavy.lock":
                raise PermissionError("PRIVATE_PRODUCTION_LOCK_OPEN_FORBIDDEN")
    sys.addaudithook(audit)
    with TemporaryDirectory(prefix="private-follower-",dir=HERE) as t, patch.dict(os.environ,{"CODEX_THREAD_ID":F.OWNER}):
        output=run(Path(t))
    print(json.dumps(output,indent=2,ensure_ascii=False))
