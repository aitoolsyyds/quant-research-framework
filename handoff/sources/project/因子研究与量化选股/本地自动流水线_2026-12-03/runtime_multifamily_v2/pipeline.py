"""Adopt the one v2 scheduler ledger only after the old queue has naturally settled."""
import argparse
import json
from pathlib import Path
import sys

from upstream import HERE,STATE,V1,bundle_tools,module,need
from scheduling import enable,launch

BINDING_SHA="6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"


def binding(tools):
    active,pin=tools.pin_document(HERE/"binding.json",BINDING_SHA)
    need(active["status"]=="V2_CANDIDATE_NOT_ACTIVATED" and active["active_state_dir"]==str(STATE)
         and active["formal_definitions"]==527,"EXACT_MULTI_FAMILY_ADOPTION_SCOPE")
    return active,pin


def first_takeover(status,old_digest,own_digest):
    observed=status["versions"].get("config_sha256")
    if observed==own_digest:
        return "already_adopted"
    need(observed==old_digest,"LIVE_LEDGER_NOT_AT_RECOGNIZED_HANDOFF_VERSION")
    counts=status["counts"]
    need(status["active_tasks"]==[] and status["pending_queue_total"]==0
         and counts["passed"]+counts["reused"]==counts["total"]==9,
         "WAIT_FOR_OLD_QUEUE_NATURAL_COMPLETION_WITH_NO_FRESH_COMPUTE")
    return "settled_previous"


def plan(core,config,registry,active):
    root,limits,items,versions=core.load_plan(Path(config["path"]),Path(registry["path"]),verify_inputs=False)
    need(root==STATE,"SINGLE_LEDGER_PLAN")
    evidence=[]
    for pin in active["deferred_inputs"]:
        path=Path(pin["path"])
        present=path.is_file()
        verified=False
        if present:
            try:
                tools=bundle_tools()
                tools.checked(pin)
                verified=True
            except (OSError,ValueError,KeyError):
                pass
        evidence.append({"path":str(path),"present":present,"exact_pin":verified})
    print(json.dumps(dict(stage="calculation_correctness_only",dry_run=True,real_runs_started=False,
         release_verified=all(p["exact_pin"] for p in evidence),input_release_status=evidence,versions=versions,
         resource_limits=limits,tasks=[dict(id=k,identity=v["identity"],phase_policy=v["task"]["resume_policy"],
          family=v["task"]["family"],dependencies=v["task"]["dependencies"]) for k,v in items.items()]),
         ensure_ascii=False))
    return 0


def serve(active,port):
    ui=module("multifamily_v1_progress_pinned",V1/"progress.py",V1)
    inherited=ui.checked
    def checked(pin):
        doc=inherited(pin)
        if pin==active["identity_diff"]:
            return doc|{"ordered_tasks":doc["planned_iteration"]}
        return doc
    ui.checked=checked
    ui.FAMILIES=(("FISCAL162","财报 162",10,"原九对与一对恢复代表"),("MONTHLY_MOM2","MomRev / MomVol",1,"201001 恢复版"))
    return ui.serve(active|{"control_diff":active["identity_diff"]},port)


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action",choices=["plan","status","serve","run","resume","pause","recover"])
    cli.add_argument("--adopt-bundle-sha256")
    cli.add_argument("--port",type=int,default=8765)
    a=cli.parse_args()
    tools=bundle_tools()
    active,pin=binding(tools)
    config=active["config"]; registry=active["registry"]
    cfg=tools.checked(config); reg=tools.checked(registry)
    need(reg["state_dir"]==str(STATE) and len(cfg["tasks"])==13,"EXACT_13_TASK_SINGLE_LEDGER")
    if a.action=="serve":
        return serve(active,a.port)
    core=enable(tools.load_core(active["upstream"]))
    if a.action=="plan":
        return plan(core,config,registry,active)
    if a.action!="status":
        need(a.adopt_bundle_sha256==pin["sha256"],"SELECT_EXACT_ADOPTION_BUNDLE")
        old=tools.checked(active["prior_native_queue"])
        ledger,_=tools.document(STATE/"status.json")
        readiness=first_takeover(ledger,old["profiles"]["queue"]["config"]["sha256"],config["sha256"])
        if readiness=="settled_previous":
            need(a.action in {"run","resume"},"DO_NOT_MODIFY_PREVIOUS_OWNER")
            need(a.action==("resume" if ledger["paused"] else "run"),"SELECT_RUN_OR_RESUME_BY_ACTUAL_PAUSE_STATE")
        if a.action in {"run","resume"}:
            for release in active["deferred_inputs"]:
                tools.checked(release)
    return launch(core,Path(config["path"]),Path(registry["path"]),a.action)


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except (KeyError,TypeError,ValueError,OSError,RuntimeError) as error:
        print(json.dumps({"status":"REJECTED","reason":str(error)},ensure_ascii=False),file=sys.stderr)
        raise SystemExit(2)
