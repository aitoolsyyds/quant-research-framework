"""Bind the recovered nine-pair epoch to the existing finite thirteen and nineteen logic."""
import argparse
import ast
import json
import os
import signal
from pathlib import Path
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
OLD=PIPE/"finite_fiscal_recovery_v1"
sys.path.insert(0,str(OLD))
import recovery as recover
from controls import CTL, MIB, STATE, doc, module, need, read
sys.path.pop(0)

OLD_MAN="4ff0c688da915d2f1ff0fe210f85cb831b904cc8d8f28df62f92aeb74662739a"
OLD_CODE="d97fdfa9edfc8c0754abe5c0d11af6221a1160022faa9132aeeabbab0faec710"
S13=PIPE/"validation/finite_handover_supervisor_v2"
S13_MAN="158bf0ce09d36440f30914a8d1e23e0e7f9de7c3d3d078d635be02b2c7542278"
S13_HOST="5005938e1fcac7c3d5c508f7e2acaea5fe4c69b533dfca4860211cd214367d6f"
S13_CORE="7a13f924aa51448ca0d085ff588a40412b88e17b8c8ed1f983970d93fca56b30"
S19=PIPE/"month61_first_batch_adoption_v2"
S19_MAN="e601b4a044db09e7d4dc76ecc59eaee81177b30df642b6f969f0c0fef1df1eca"
S19_CODE="b58aed44529fdbc7548f07c47578c07a024a048d00d5baedb7696378d6bd45f5"
S19_BIND="48a229e9bf355b8338b04fdc0686005e43ab57415d5e85329f8c8278303bf266"
ADOPTION=CTL/"MONTH61自动流水线_首批六项接续采用_v1.json"
ADOPTION_SHA="21c367060c4964d584f6c3ca76f0f36a2c6209cd8f5a16ff429b7723866ceecc"
JOURNAL=HERE/"real_13_once"
OUTER=HERE/"dispatch_13_once"
LEDGER19=HERE/"handoff19"


def verify_sources():
    old,op=doc(OLD/"delivery_manifest.json",OLD_MAN)
    p13,p13_pin=doc(S13/"delivery_manifest.json",S13_MAN)
    p19,p19_pin=doc(S19/"delivery_manifest.json",S19_MAN)
    pins=[p for p in old["files"] if p["path"].endswith(".py")]+p13["code_files"]+p19["files"]
    need(all(read(Path(p["path"]))[0]==p for p in pins) and read(OLD/"recovery.py")[0]["sha256"]==OLD_CODE,
         "FROZEN_RECOVERY_AND_SUCCESSOR_CHAIN")
    _,ad=doc(ADOPTION,ADOPTION_SHA)
    return dict(recovery_manifest=op,finite13_manifest=p13_pin,stage19_manifest=p19_pin,adoption=ad)


def source_variant(base,filename,function,old,new,bindings):
    """Change only the wait-proof distinction, preserving original checks."""
    _,raw=read(filename)
    raw=raw.decode()
    declaration,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name==function)
    part=ast.get_source_segment(raw,declaration)
    need(part.count(old)==1,"FROZEN_NATIVE_PROOF_PATCH_POINT")
    space=dict(base,**bindings)
    exec(compile(part.replace(old,new),str(filename)+":orphan_aware_proof","exec"),space)
    return space[function]


def bridge_old9(root,ctx):
    """Trust only the newly launched child wait, never the original crashed PID's wait."""
    terminal,tp=doc(root/"scheduler_terminal.json",cap=MIB)
    owner,op=doc(root/"scheduler_owns_queue.json",cap=MIB)
    final,fp=doc(root/"old_nine_recovered.json",cap=MIB)
    eligible,ep=doc(root/"eligible_to_adopt.json",terminal["eligibility"],cap=MIB)
    old=eligible["proof"]
    need(terminal["source"]=="OWN_SUBPROCESS_WAIT" and type(terminal["native_exit"]) is int and
         terminal["native_exit"]==0 and terminal["wait_stop"] is None and
         terminal["original_scheduler_exit"] is terminal["orphan_wrapper_wait_exit"] is None and
         terminal["bundle"]==eligible["bundle"]==ctx["bundle"] and eligible["code"]==ctx["code"] and
         owner["owner"]==final["new_owner"] and owner["owner"]["pid"]==terminal["pid"] and
         owner["proof"]==old and final["status"]=="OLD_NINE_PASSED_AFTER_ORPHAN_ADOPTION" and
         owner["crashed_owner"]==final["original_owner"]==recover.OWNER and
         final["original_scheduler_exit"] is final["orphan_wrapper_wait_exit"] is None and
         final["child_scheduler_native_exit"]==0 and final["check_attempts"]==final["compute_attempts"]==1 and
         final["old_nine"]=={k:n["identity"] for k,n in ctx["plan"].items()} and final["effects"] is False and
         final["task"]==old["task"]==recover.TASK and final["next_thirteen_started"] is False and
         old["known_adapter_native_exit"]==0 and old["crashed_scheduler_exit"] is old["orphan_wrapper_wait_exit"] is None and
         old["worker"]==recover.WORKER and old["adapter"]==recover.ADAPTER,
         "EXACT_RECOVERED_OLD9_ACTUAL_WAIT_AND_QUEUE")
    return dict(owner=owner["owner"],eligibility=ep,terminal=tp,ownership=op,settled=fp,orphan=old)


def wait_admissible(task,phase,terminal,old):
    value=terminal["supervisor_exit"]
    if type(value) is int and value==0:
        return terminal.get("reconciled_orphan") is not True
    return (task==recover.TASK and phase=="compute" and value is None and
         terminal.get("reconciled_orphan") is True and
         all(terminal.get(k)==v for k,v in old["phase_terminal"].items()) and
         terminal["supervisor_pid"]==recover.WORKER["pid"] and terminal["pid"]==recover.ADAPTER["pid"] and
         terminal["native_exit"]==0)


def native13_helpers():
    sys.path.insert(0,str(S13))
    try:
        # The frozen real environment imports the same frozen supervisor by name.
        supervisor=module("supervisor",S13/"supervisor.py",S13_CORE)
        native=module("_orphan_aware_native13_environment",S13/"real_world.py",S13_HOST)
    finally:
        sys.path.remove(str(S13))
    return supervisor,native


def run13(old,cutoff):
    supervisor,env=native13_helpers()
    world=env.Real()
    manifest,pin=doc(S13/"delivery_manifest.json",S13_MAN)
    world.adopt_supervisor_code(pin,manifest["code_files"])
    children=[]
    launch=world.launch
    def register(action,dest):
        child=launch(action,dest)
        children.append(child)
        return child
    world.launch=register
    world.old_owner=old["owner"]
    world.scope=world.scope|dict(previous_recovered_epoch={k:v for k,v in old.items() if k!="orphan"})
    env.native=source_variant(env.native.__globals__,Path(env.native.__code__.co_filename),"native",
         "completed['supervisor_exit']==0","known_wait(task,phase,completed)",
         {"known_wait":lambda task,phase,value: wait_admissible(task,phase,value,old["orphan"])})
    orig=supervisor.old_handoff
    def continued(world,cutoff):
        return orig(world,cutoff)|dict(scheduler_exit_code=0,code_status="RECOVERED_SCHEDULER_OWN_WAIT_ZERO",
              earlier_crashed_scheduler_exit=None,recovery_terminal=old["terminal"])
    supervisor.old_handoff=continued
    try:
        return supervisor.supervise(world,JOURNAL,max(0,(cutoff-time.monotonic())/3600))
    except BaseException:
        # The frozen phase starts a new session. Relay an interruption only to
        # our exact child identity, never to the orphan or another scheduler.
        failures=[]
        for child in reversed(children):
            identity=child.identity
            try:
                if child.child.poll() is None and world.process(child.pid)==(identity["pgid"],identity["start_identity"]):
                    child.child.terminate()
                    child.child.wait(timeout=15)
            except Exception as exc:
                failures.append(dict(pid=child.pid,reason=f"{type(exc).__name__}:{exc}"))
        if failures:
            recover.save(OUTER/"13_child_stop_errors.json",failures=failures)
        raise


def proof13(cfg,old,identities,task_proofs):
    need(not any(JOURNAL.glob("*_halted.json")),"NEW_FINITE13_REPORTED_HALT")
    events={}
    pins={}
    for n,name in ((1,"started"),(2,"old_nine_settled"),(8,"resume_scheduler_launched"),
                   (9,"resume_scheduler_terminal"),(10,"recovery_verified")):
        e,p=doc(JOURNAL/f"{n:03}_{name}.json",cap=8*MIB)
        need(e["event"]==name,"NEW_FINITE13_EVENT_TYPE")
        events[name]=e
        pins[name]=p
    first,prior,launch,end,final=events.values()
    owner=launch["identity"]
    target="fiscal162cp.201210.201211"
    argv=[str(recover.PYTHON),"-B","-u",str(PIPE/"runtime_multifamily_v2/pipeline.py"),"resume",
          "--adopt-bundle-sha256",cfg["sha256"]]
    need(first["real_transition_authorized"] is True and first["scope"]["bundle"]==cfg and
         first["scope"]["next_tasks"]==identities and first["scope"]["target"]==target and
         first["scope"]["previous_recovered_epoch"]=={k:v for k,v in old.items() if k!="orphan"} and
         prior["original_owner"]==old["owner"] and prior["recovery_terminal"]==old["terminal"] and
         type(prior["scheduler_exit_code"]) is int and prior["scheduler_exit_code"]==0 and
         prior["earlier_crashed_scheduler_exit"] is None and prior["code_status"]=="RECOVERED_SCHEDULER_OWN_WAIT_ZERO" and
         prior["owner_lock_free"] is prior["original_process_gone"] is True and
         set(first["scope"]["old_task_ids"])==set(prior["native_tasks"]) and
         all(identities[k]==v for k,v in first["scope"]["old_task_ids"].items()) and
         launch["argv"]==argv and owner["pid"]==owner["pgid"]==end["pid"]==launch["pid"] and
         type(end["exit"]) is int and end["exit"]==0 and first["at"]<launch["at"]<=end["at"]<=final["at"] and
         final["effects"] is False and final["all_tasks_passed"]==13 and final["commits"]==128 and
         final["check_receipt"]==task_proofs[target]["receipt"] and
         final["compute"]["exit"]==task_proofs[target]["compute"]["exit"] and
         final["independent_check"]["exit"]==task_proofs[target]["check"]["exit"],
         "NEW_FINITE13_BOUND_NATIVE_RECOVERY_RESULT")
    for task,e in prior["native_tasks"].items():
        need(all(task_proofs[task][k]==e[k] for k in ("compute","check","result_identity")),"OLD9_COMPUTATION_OR_CHECK_DRIFT")
    outer=supervisor_outer13(old,pins["recovery_verified"])
    return dict(owner=owner,child_scheduler_exit=end["exit"],older_nonchild_scheduler_exit=None,
                events=pins,supervisor_wait=outer,recovered_nine_epoch_terminal=old["terminal"],source=read(HERE/"bridge.py")[0])


def supervisor_outer13(old,final_ref):
    outer,pin=doc(OUTER/"13_native_terminal.json",cap=MIB)
    request,rp=doc(OUTER/"13_launch_intent.json",outer["intent"],cap=MIB)
    returned,rr=doc(OUTER/"13_returned.json",outer["returned"],cap=8*MIB)
    need(type(outer["native_exit"]) is int and outer["native_exit"]==0 and outer["wait_stop"] is None and
         outer["source"]=="OWN_SUBPROCESS_WAIT" and outer["pid"]==returned["pid"] and
         returned["status"]=="FINITE13_RETURNED" and returned["final"]==final_ref and
         request["old"]==old and request["argv"]==phase_argv(13) and
         returned["effects"] is outer["effects"] is request["effects"] is False,
         "FINITE13_OUTER_NATIVE_TERMINAL_AND_ORIGINAL_HANDOFF")
    return dict(terminal=pin,returned=rr,admission=rp)


def run19(old,action):
    stage=module("_new_epoch_stage19_frozen",S19/"stage.py",S19_CODE)
    stage.ensure_frozen_v1()
    b,bp=doc(S19/"binding.json",S19_BIND)
    first,_,_,proof,core,priority=stage.previous.checked_bundle(stage.V1_SHA)
    need(first["parent"]==b["parent"] and first["config"]==b["config"] and first["registry"]==b["registry"],
         "NINETEEN_FIXED_IDENTITIES_AND_LIMITS")
    stage.native_success=source_variant(vars(stage),S19/"stage.py","native_success",
         'type(terminal["supervisor_exit"]) is int and terminal["supervisor_exit"]==0',
         "known_wait(task_id,phase,terminal)",
         {"known_wait":lambda task,phase,value: wait_admissible(task,phase,value,old["orphan"])})
    stage.supervisor_terminal=lambda _path,cfg,ids,proofs: proof13(cfg,old,ids,proofs)
    LEDGER19.mkdir(exist_ok=True)
    original_binding=b["entry"]
    need(original_binding==read(S19/"stage.py")[0],"FROZEN_19_SOURCE_PIN")
    stage.HOME=LEDGER19
    return stage.start(action,b,bp,first,proof,core,priority)


def phase_argv(phase):
    return [str(recover.PYTHON),"-B","-u",str(HERE/"bridge.py"),f"_execute{phase}"]


def wait_old9(ctx,cutoff,*,clock=time.monotonic,sleep=time.sleep,root=OLD/"real_once"):
    while clock()<cutoff:
        need(not (root/"halted.json").exists(),"OLD9_RECOVERY_SUPERVISOR_HALTED")
        _,_,paused,generation=recover.snapshot(ctx["core"],STATE)
        need(not paused and generation==0,"OPERATOR_PAUSE_KEEP_EXISTING_STATE")
        if (root/"old_nine_recovered.json").exists():
            return bridge_old9(root,ctx)
        sleep(min(15,max(0,cutoff-clock())))
    raise TimeoutError("FINITE_SUCCESSOR_WAIT_FOR_OLD9_TIMEOUT")


def dispatch_phase(phase,old,cutoff,*,native=None):
    need(time.monotonic()<cutoff,"FINITE_SUCCESSOR_DEADLINE")
    argv=phase_argv(phase)
    intent=recover.save(OUTER/f"{phase}_launch_intent.json",argv=argv,old=old,cutoff=cutoff)
    execute=recover.native_wait if native is None else native
    pid,code,reason=execute(argv,OUTER/f"{phase}_scheduler.log",max(1,cutoff-time.monotonic()))
    returned=OUTER/f"{phase}_returned.json"
    ref=read(returned)[0] if returned.is_file() else None
    recover.save(OUTER/f"{phase}_native_terminal.json",pid=pid,native_exit=code,wait_stop=reason,returned=ref,
         intent=intent,source="OWN_SUBPROCESS_WAIT")
    need(type(code) is int and code==0 and reason is None and ref is not None,
         f"PHASE_{phase}_NATIVE_TERMINAL_REJECTED")


def watch(ctx,stop_after,*,watch_old=wait_old9,run_phase=dispatch_phase,clock=time.monotonic):
    deadline=clock()+7*3600
    try:
        old=watch_old(ctx,deadline)
        run_phase(13,old,deadline)
        if stop_after==19:
            run_phase(19,old,deadline)
        recover.save(OUTER/"completed.json",last_successful_stage=stop_after,automatic_retries=0)
    except BaseException as exc:
        recover.save(OUTER/"halted.json",reason=f"{type(exc).__name__}:{exc}",automatic_retries=0)
        raise
    return 0


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("plan","dispatch","_watch","_execute13","_execute19","run19","resume19"))
    parser.add_argument("--through",choices=(13,19),type=int,default=19)
    parser.add_argument("--intent-sha256")
    args=parser.parse_args()
    pins=verify_sources()
    if args.command=="plan":
        print(json.dumps(dict(status="SOURCE_PIN_PLAN_ONLY",sources=pins,
           next="one detached watch for new old9 native terminal, original finite13, then adopted batch19",
           timeout_hours=7,operates_live_state=False,real_runs=0,effects=False),ensure_ascii=False))
        return 0
    ctx=recover.context()
    if args.command=="dispatch":
        started,sp=doc(OLD/"real_once/supervisor_started.json",cap=MIB)
        need(started["code"]==ctx["code"] and started["bundle"]==ctx["bundle"] and
             not (OLD/"real_once/halted.json").exists(),"EXACT_INSTALLED_RECOVERY_SUPERVISOR")
        OUTER.mkdir()
        pin=recover.save(OUTER/"intent.json",old_supervisor=sp,sources=pins,stop_after=args.through,
                         self=read(HERE/"bridge.py")[0])
        argv=[str(recover.PYTHON),"-B","-u",str(HERE/"bridge.py"),"_watch","--intent-sha256",pin["sha256"]]
        with (OUTER/"supervisor.log").open("xb") as log:
            p=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        recover.save(OUTER/"launched.json",pid=p.pid,argv=argv)
        print(json.dumps(dict(pid=p.pid,detached=True,effects=False)))
        return 0
    if args.command=="_watch":
        intent,_=doc(OUTER/"intent.json",args.intent_sha256,cap=MIB)
        need(intent["sources"]==pins and intent["self"]==read(HERE/"bridge.py")[0] and
             read(OLD/"real_once/supervisor_started.json")[0]==intent["old_supervisor"],
             "EXACT_DETACHED_SUCCESSOR_ADOPTION")
        def cancelled(signum,_frame):
            raise InterruptedError(f"signal {signum}")
        for sig in (signal.SIGHUP,signal.SIGTERM,signal.SIGINT):
            signal.signal(sig,cancelled)
        return watch(ctx,intent["stop_after"])
    old=bridge_old9(OLD/"real_once",ctx)
    if args.command in ("_execute13","_execute19"):
        phase=13 if args.command=="_execute13" else 19
        intent,_=doc(OUTER/f"{phase}_launch_intent.json",cap=MIB)
        need(intent["old"]==old and intent["argv"]==phase_argv(phase) and time.monotonic()<intent["cutoff"],
             "EXACT_LOCAL_SUCCESSOR_CHILD_INTENT")
        if phase==13:
            def cancelled(signum,_frame):
                raise InterruptedError(f"signal {signum}")
            for sig in (signal.SIGHUP,signal.SIGTERM,signal.SIGINT):
                signal.signal(sig,cancelled)
            result=run13(old,intent["cutoff"])
            recover.save(OUTER/"13_returned.json",pid=os.getpid(),status="FINITE13_RETURNED",
                 result=result,final=read(JOURNAL/"010_recovery_verified.json")[0])
            return 0
        code=run19(old,"run")
        recover.save(OUTER/"19_returned.json",pid=os.getpid(),status="STAGE19_RETURNED",exit=code)
        return code
    return run19(old,"resume" if args.command=="resume19" else "run")


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc),file=sys.stderr)
        raise SystemExit(2)
