"""Wait once for the finite13 native finish, then enter the adopted MONTH61 stage."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import threading
import time

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"month61_autonomous_v1"))
from controls import CTL,MIB,PIPE,STATE,doc,module,need,publish,read

STAGE=PIPE/"month61_first_batch_adoption_v2"
PARENT=PIPE/"runtime_multifamily_v2"
FINITE=PIPE/"validation/finite_handover_supervisor_v2/real_once"
RUN=HERE/"real_once"
PYTHON=PIPE.parents[1]/".venv-qlib/bin/python"
BINDING="48a229e9bf355b8338b04fdc0686005e43ab57415d5e85329f8c8278303bf266"
MANIFEST="e601b4a044db09e7d4dc76ecc59eaee81177b30df642b6f969f0c0fef1df1eca"
ENTRY="b58aed44529fdbc7548f07c47578c07a024a048d00d5baedb7696378d6bd45f5"
PARENT_BINDING="6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"
ACCEPT="a352e0de090a527bd1b4afd2c0a7dfc6b4aabc15d2ca642884707a5770e9131a"
ADOPTION="21c367060c4964d584f6c3ca76f0f36a2c6209cd8f5a16ff429b7723866ceecc"
FIRST="71e7769209ee164ae5fc504044d669ac549dc5e52f3f0cfec57063d81d649a27"
PROCESS_SHA="f1e8e8cfe4cbe88e0d93c0b5a61be41d738573e2bb14d4931a3be379be67bffd"
CONTRACTS_SHA="eb252667c82faf5979aeef0d60017d9b02d6397c312938ba4bf2936e9b6568cc"
STATES_DIR=PIPE/"scheduler_v2"
OWNER_KEYS={"pid","pgid","start_identity"}
SHA=re.compile(r"[0-9a-f]{64}")
LOG_MAX=4*MIB


def syncdir(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def stamp(path,body):
    ref=publish(path,{"at":datetime.now(timezone.utc).isoformat(),"effects":False,**body})
    syncdir(path.parent)
    return ref


def fixed_setup():
    manifest,mp=doc(STAGE/"delivery_manifest.json",MANIFEST)
    binding,bp=doc(STAGE/"binding.json",BINDING)
    approval,rp=doc(PIPE/"controller_checks/month61_first_batch_v2_root_acceptance.json",ACCEPT)
    adoption,ap=doc(CTL/"MONTH61自动流水线_首批六项接续采用_v1.json",ADOPTION)
    _parent,pp=doc(PARENT/"binding.json",PARENT_BINDING)
    need(manifest["binding"]==bp and manifest["effects"] is False and binding["parent"]==pp and
         manifest["files"] and all(read(Path(ref["path"]))[0]==ref for ref in manifest["files"]) and
         binding["entry"]==read(STAGE/"stage.py")[0] and binding["entry"]["sha256"]==ENTRY and
         approval["v2_manifest_sha256"]==mp["sha256"] and approval["v2_bundle_sha256"]==bp["sha256"] and
         approval["batch_configuration"]==ap and approval["authorized_entry"]==binding["entry"]["path"] and
         approval["efficacy"] is False and PYTHON.is_file(),"EXACT_ADOPTED_V2_SOURCE_AND_CONFIGURATION")
    _data,parent_start=doc(FINITE/"001_started.json",FIRST,cap=MIB)
    pc=read(STATES_DIR/"processes.py")[0]
    cc=read(STATES_DIR/"contracts.py")[0]
    need(pc["sha256"]==PROCESS_SHA and cc["sha256"]==CONTRACTS_SHA,"FROZEN_NATIVE_IDENTITY_HELPER")
    return dict(manifest=mp,binding=bp,adoption=ap,parent_binding=pp,controller_receipt=rp,
        parent_start=parent_start,identity_code=[pc,cc],
        argv=[str(PYTHON),"-B","-u",str(STAGE/"stage.py"),"run","--bundle-sha256",BINDING],
        planned_launches=1,actual_launches=0,real_authority_supplied_by_adopted_stage=True,effects=False)


def process_identity_function():
    # processes.py imports the original local contracts module by name.
    sys.path.insert(0,str(STATES_DIR))
    try:
        processes=module("_month61_finite_process_identity",STATES_DIR/"processes.py",PROCESS_SHA)
        return processes.process_identity
    finally:
        sys.path.remove(str(STATES_DIR))


def owner_tuple(obj):
    need(set(obj)==OWNER_KEYS and type(obj["pid"]) is int and obj["pid"]>0 and
         type(obj["pgid"]) is int and obj["pgid"]==obj["pid"] and
         isinstance(obj["start_identity"],str) and SHA.fullmatch(obj["start_identity"]),
         "INVALID_PARENT_NATIVE_IDENTITY")
    return obj["pgid"],obj["start_identity"]


def locks_idle(root):
    stack=[]
    try:
        for name in ("reconcile.lock","scheduler.lock"):
            path=root/name
            need(path.resolve()==path,"PARENT_LOCK_PATH_DRIFT")
            fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
            stack.append(fd)
            need(stat.S_ISREG(os.fstat(fd).st_mode),"PARENT_LOCK_NOT_REGULAR")
            try:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                return False
        return True
    finally:
        for fd in reversed(stack):
            os.close(fd)


def journal_event(root,num,name,*,expected=None):
    p=root/f"{num:03}_{name}.json"
    if not p.exists():
        return None
    try:
        row,ref=doc(p,expected,cap=MIB)
    except json.JSONDecodeError:
        # The older finite13 writer creates the file before writing JSON.
        if expected is None and time.time()-p.stat().st_mtime < 30:
            return None
        raise
    need(row.get("event")==name,"MISMATCHED_PARENT_JOURNAL_EVENT")
    return row,ref


def observe(binding,root,state,identity):
    need(not any(root.glob("*_halted.json")),"FINITE13_REPORTED_HALT")
    status,_=doc(state/"status.json",cap=MIB)
    need(status["stage"]=="calculation_correctness_only" and type(status["paused"]) is bool,"UNSUPPORTED_STATUS_PROJECTION")
    final=journal_event(root,10,"recovery_verified")
    last=journal_event(root,9,"resume_scheduler_terminal")
    if last is not None:
        need(type(last[0]["exit"]) is int and last[0]["exit"]==0,"FINITE13_CHILD_DID_NOT_EXIT_ZERO")
    if status["paused"]:
        # Finite13 itself intentionally pauses once to prove checkpoint recovery.
        # Observe that exact journal window. This program issues no resume.
        gate=journal_event(root,4,"safe_pause_gate")
        planned=journal_event(root,5,"pause_command_terminal")
        need(final is None and last is None and gate is not None and
             (planned is None or type(planned[0]["exit"]) is int and planned[0]["exit"]==0),
             "UNEXPECTED_PAUSE_EXPLICIT_RESUME_ONLY")
        return None
    if final is None:
        return None
    first=journal_event(root,1,"started",expected=binding["parent_start"]["sha256"])
    previous=journal_event(root,2,"old_nine_settled")
    resume=journal_event(root,8,"resume_scheduler_launched")
    need(first and previous and resume and last,"INCOMPLETE_FINITE13_NATIVE_PROOF")
    began,old,launched,terminal,closed=[r[0] for r in (first,previous,resume,last,final)]
    owner=launched["identity"]
    pid=owner["pid"]
    valid_identity=owner_tuple(owner)
    expected_argv=[str(PYTHON),"-B","-u",str(PARENT/"pipeline.py"),"resume",
                   "--adopt-bundle-sha256",binding["parent_binding"]["sha256"]]
    need(began["real_transition_authorized"] is True and began["scope"]["bundle"]==binding["parent_binding"]
         and len(began["scope"]["next_tasks"])==closed["all_tasks_passed"]==13 and
         len(began["scope"]["old_task_ids"])==len(old["native_tasks"])==9 and
         old["scheduler_exit_code"] is None and old["code_status"]=="UNKNOWN_NON_CHILD_EXIT_STATUS" and
         old["original_process_gone"] is old["owner_lock_free"] is True and closed["effects"] is False and
         closed["commits"]==128 and launched["pid"]==terminal["pid"]==pid and
         launched["argv"]==expected_argv and began["at"]<launched["at"]<=terminal["at"]<=closed["at"],
         "FINITE13_EXACT_SETTLED_SCOPE_AND_NATIVE_CHILD")
    need(status["counts"]["total"]==status["counts"]["passed"]==13 and
         status["counts"]["reused"]==0 and status["pending_queue_total"]==0 and not status["active_tasks"],
         "FINITE13_FINAL_PROJECTION_IS_NOT_SETTLED")
    if identity(pid)==valid_identity or not locks_idle(state):
        return None
    return dict(owner=owner,owner_released=True,parent_child_native_exit=terminal["exit"],
                prior_nonchild_exit=None,events=[v[1] for v in (first,previous,resume,last,final)])


class NativeWorld:
    def __init__(self):
        self.preflight=fixed_setup
        self.identity=process_identity_function()

    def observe(self,binding):
        return observe(binding,FINITE,STATE,self.identity)

    def launch(self,argv,dest):
        return NativeChild(argv,dest,self.identity)


class NativeChild:
    def __init__(self,argv,dest,identity):
        self.identity=identity
        self.log_path=dest/"child.log"
        self.log=self.log_path.open("xb")
        try:
            self.proc=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                                       stdin=subprocess.DEVNULL,start_new_session=True)
        except BaseException:
            self.log.close()
            raise
        self.pid=self.proc.pid
        self.output_bytes=0
        self.log_error=None
        self.drain=threading.Thread(target=self.copy_log,daemon=True)
        self.drain.start()
        self.start_identity=identity(self.pid)

    def copy_log(self):
        kept=0
        try:
            with self.proc.stdout, self.log:
                while block:=self.proc.stdout.read1(65536):
                    self.output_bytes+=len(block)
                    if kept<LOG_MAX:
                        kept+=self.log.write(block[:LOG_MAX-kept])
                self.log.flush()
                os.fsync(self.log.fileno())
        except OSError as exc:
            self.log_error=f"{exc.__class__.__name__}:{exc}"

    def poll(self):
        return self.proc.poll()

    def details(self):
        self.drain.join(timeout=2)
        return dict(observed_bytes=self.output_bytes,persisted_bytes=self.log_path.stat().st_size,
                    log_reader_complete=not self.drain.is_alive(),log_error=self.log_error)

    def stop(self):
        if self.poll() is None:
            need(self.start_identity is not None and self.identity(self.pid)==self.start_identity,
                 "OWN_CHILD_IDENTITY_UNKNOWN_REFUSE_SIGNAL")
            self.proc.terminate()
        try:
            return self.proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            return None


def once(world,dest,seconds,clock=time.monotonic,sleep=time.sleep,poll_seconds=15):
    # Fixed directory name is the persistent dispatch admission. A second
    # invocation must not infer whether a crashed spawn happened and start again.
    dest.mkdir()
    syncdir(dest.parent)
    child=None
    launch_intent=False
    native_exit=None
    deadline=clock()+seconds
    try:
        binding=world.preflight()
        stamp(dest/"started.json",dict(binding=binding,timeout_seconds=seconds))
        while clock()<deadline:
            proof=world.observe(binding)
            if proof is not None:
                need(world.preflight()==binding,"ADOPTED_SOURCE_OR_CONFIGURATION_CHANGED_WHILE_WAITING")
                final_probe=world.observe(binding)
                if final_probe==proof and clock()<deadline:
                    stamp(dest/"launch_intent.json",dict(argv=binding["argv"],parent=proof))
                    launch_intent=True
                    child=world.launch(binding["argv"],dest)
                    stamp(dest/"launched.json",dict(pid=child.pid,start_identity=child.start_identity))
                    break
            sleep(min(poll_seconds,max(0,deadline-clock())))
        need(child is not None,"FINITE13_WAIT_TIMEOUT")
        while (native_exit:=child.poll()) is None and clock()<deadline:
            sleep(min(poll_seconds,max(0,deadline-clock())))
        need(native_exit is not None,"MONTH61_CHILD_TIMEOUT")
        logs=child.details()
        stamp(dest/"native_terminal.json",dict(pid=child.pid,native_exit=native_exit,logs=logs,
             status="CHILD_EXIT_ZERO" if native_exit==0 else "CHILD_HALTED",retries=0))
        return native_exit if native_exit>=0 else 128-native_exit
    except BaseException as exc:
        stop_error=None
        if child is not None and native_exit is None:
            try:
                native_exit=child.stop()
            except Exception as stop_exc:
                stop_error=f"{type(stop_exc).__name__}:{stop_exc}"
        stamp(dest/"halted.json",dict(status="HALTED",reason=f"{type(exc).__name__}:{exc}",launch_intent=launch_intent,
              pid=child.pid if child is not None else None,native_exit=native_exit,
              identity_safe_stop_error=stop_error,retries=0))
        raise


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("plan","run"))
    args=parser.parse_args()
    if args.command=="plan":
        print(json.dumps(fixed_setup(),ensure_ascii=False))
        return 0
    def stop_requested(signum,_frame):
        raise InterruptedError(f"signal {signum}")
    for sig in (signal.SIGHUP,signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,stop_requested)
    return once(NativeWorld(),RUN,7*3600)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(str(error),file=sys.stderr)
        raise SystemExit(1)
