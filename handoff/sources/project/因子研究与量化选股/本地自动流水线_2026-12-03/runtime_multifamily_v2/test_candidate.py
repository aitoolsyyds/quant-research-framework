"""Verify check-first and dual-slot admission against an isolated actual scheduler run."""
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import re
from socketserver import TCPServer
import subprocess
import sys
import tempfile
from threading import Thread
from types import SimpleNamespace
from urllib.request import urlopen

from pipeline import binding,first_takeover
from scheduling import GIB,admit,check_first,enable,launch
from upstream import HERE,STATE,V1,bundle_tools,module

IDS=("a_heavy","b_heavy","y_light","z_light")


def fake_resources():
    prod4=dict(lane="production",rss_bytes=4*GIB,output_bytes=1<<20,threads=2)
    prod1=prod4|{"rss_bytes":1*GIB}
    check2=prod4|{"lane":"comparison","rss_bytes":2*GIB}
    limits=dict(production_slots=2,comparison_slots=1,memory_budget_bytes=9*GIB,min_free_disk_bytes=8*GIB,
                classes={"heavy":prod4,"light":prod1,"comparison":check2})
    return limits,prod4,prod1,check2


def fixtures(path,tools):
    out=path/"outputs"
    out.mkdir()
    limits,_,_,_=fake_resources()
    worker=HERE/"fixture_worker.py"
    python=Path(sys.executable)
    exe={"path":str(python),"sha256":sha256(python.read_bytes()).hexdigest()}
    script=tools.control_bytes(worker)[1]
    head=[str(python),"-B","-u",str(worker)]
    tasks=[]
    entries=[]
    for key in IDS:
        kind=key.split("_",1)[1]
        scope=str(out/(key+".json"))
        args={}
        for role in ("compute","check"):
            tail=[role,scope,kind]
            args[role]=head+tail
            caps=limits["classes"][kind if role=="compute" else "comparison"].copy()
            del caps["lane"]
            entries.append(dict(role=role,argv_prefix=head,pins=[exe,script],tail_regex=[re.escape(x) for x in tail],
                         checkpoint_safe=False,cwd=str(HERE),limits=caps|{"timeout_seconds":20},
                         output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1"))
        tasks.append(dict(id=key,family="FISCAL162" if kind=="heavy" else "MONTHLY_MOM2",dependencies=[],
            command=args["compute"],check_command=args["check"],cwd=str(HERE),inputs=[],outputs=[scope],
            resume_policy="fresh_only",resource_class=kind,timeout_seconds=20,max_attempts=1))
    config=path/"config.json"; policy=path/"registry.json"
    tools.write(config,tools.HEADER|dict(resource_limits=limits,tasks=tasks))
    tools.write(policy,tools.HEADER|dict(state_dir=str(path/"state"),output_roots=[str(out)],entries=entries))
    return config,policy


def takeover_examples():
    base={"versions":{"config_sha256":"old"},"active_tasks":[],"pending_queue_total":0,
          "counts":{"passed":9,"reused":0,"total":9},"paused":False}
    assert first_takeover(base,"old","new")=="settled_previous"
    blocked=[
        base|{"active_tasks":[{"phase":"compute","fresh":True}]},
        base|{"active_tasks":[{"phase":"compute","fresh":True},{"phase":"check"}]},
        base|{"pending_queue_total":1},
        base|{"counts":{"passed":8,"reused":0,"total":9}},
    ]
    for case in blocked:
        try:
            first_takeover(case,"old","new")
        except ValueError as e:
            assert "WAIT_FOR_OLD_QUEUE_NATURAL_COMPLETION" in str(e)
        else:
            raise AssertionError("old owner not fully settled")


def readiness_ui(tools,active,path):
    first=dict(schema_version=1,stage="calculation_correctness_only",paused=False,updated_at="2026-12-03T00:00:00Z",
        counts={k:(9 if k=="total" else 0) for k in
                ("pending","running","checking","passed","failed","blocked","paused","interrupted","reused","calculated","check_passed","total")},
        families={},active_tasks=[],issues=[],pending_queue=[],pending_queue_total=0,
        versions={"config_sha256":active["config"]["sha256"]},resources={})
    tools.write(path/"status.json",first)
    mod=module("_v2_fixture_presentation",V1/"progress.py",V1)
    inherited=mod.checked
    def checked(pin):
        raw=inherited(pin)
        return raw|{"ordered_tasks":raw["planned_iteration"]} if pin==active["identity_diff"] else raw
    mod.checked=checked
    mod.FAMILIES=(("FISCAL162","财报 162",10,"原九对与一对恢复代表"),("MONTHLY_MOM2","MomRev/MomVol",1,"恢复版"))
    ui=mod.renderer(active|{"control_diff":active["identity_diff"]})
    with ui.ThreadingHTTPServer(("127.0.0.1",0),ui.handler_for(path/"status.json")) as server:
        t=Thread(target=server.serve_forever,daemon=True)
        t.start()
        try:
            response=urlopen(f"http://127.0.0.1:{server.server_port}/",timeout=4).read().decode()
            assert all(x in response for x in ("527","1,928","财报 GC 程序验收","PRICE265 程序验收","恢复版"))
        finally:
            server.shutdown()
            t.join(5)


def main():
    tools=bundle_tools()
    active,_=binding(tools)
    limits,heavy,light,comparison=fake_resources()
    stub=lambda *unused:None
    assert admit(stub,{"a":SimpleNamespace(resource=heavy)},heavy,limits,[])=="COMPARISON_MEMORY_RESERVED"
    assert admit(stub,{"a":SimpleNamespace(resource=heavy)},light,limits,[]) is None
    assert admit(stub,{"a":SimpleNamespace(resource=heavy),"c":SimpleNamespace(resource=comparison)},light,limits,[]) is None
    assert [t[0] for t in check_first({"cmd":0,"validator":1},{"cmd":{"phase":"compute"},"validator":{"phase":"check"}})]==[
        "validator","cmd"]
    takeover_examples()

    with tempfile.TemporaryDirectory(prefix="synthetic_",dir=HERE) as local:
        path=Path(local)
        cfg,reg=fixtures(path,tools)
        resource_samples=[]
        tick_examples=[]
        core=tools.load_core(active["upstream"])
        snapshot=core.resource_snapshot
        def observe(active_workers,root,policy):
            data=snapshot(active_workers,root,policy)
            resource_samples.append({k:data[k] for k in ("production_active","comparison_active","reserved_rss_bytes")})
            return data
        core.resource_snapshot=observe
        def priority(plan,rows):
            ordered=check_first(plan,rows)
            pending=[k for k,_ in ordered if rows[k]["state"]=="pending"]
            phases=[rows[k]["phase"] for k in pending]
            if "compute" in phases and "check" in phases:
                assert phases==sorted(phases),"CHECK_FIRST_DURING_REAL_SCHEDULER_TICK"
                tick_examples.append(pending)
            return ordered
        enable(core,order_func=lambda plan:plan,priority=priority)
        result=StringIO()
        with redirect_stdout(result):
            exit=launch(core,cfg,reg,"run")
        work=json.loads(result.getvalue())
        assert exit==0 and work["counts"]["passed"]==4 and work["counts"]["check_passed"]==4
        assert any(x["production_active"]==2 for x in resource_samples) and tick_examples
        assert any(x["production_active"]==2 and x["comparison_active"]==1 for x in resource_samples)
        assert all(x["reserved_rss_bytes"]<=9*GIB and x["production_active"]<=2 and x["comparison_active"]<=1 for x in resource_samples)
        native=[]
        for task in IDS:
            baseline=[]
            for phase in ["compute","check"]:
                stamp,_=tools.document(path/"state"/"attempts"/task/f"{phase}-001"/"exit.json")
                assert stamp["native_exit"]==0 and stamp["adapter_pid"]==stamp["pid"]!=stamp["supervisor_pid"]
                baseline.append(stamp["pid"])
            native.append({"task":task,"actual_compute_pid":baseline[0],"actual_check_pid":baseline[1]})
        ui=path/"ui";ui.mkdir()
        readiness_ui(tools,active,ui)
    proof=tools.write(HERE/"synthetic_resource_verification.json",dict(
        fixture_pid=os.getpid(),actual_scheduler_exit=exit, all_passed=4, native_processes=native,
        actual_attempted_production_parallelism=2,actual_attempted_comparison_parallelism=1,
        max_observed_reserved_rss_bytes=max(x["reserved_rss_bytes"] for x in resource_samples),
        production4_plus4_denied_by_comparison_reservation=True,production4_plus1_with_check2_supported=True,
        resource_snapshots=resource_samples,mixed_pending_ticks_check_first=tick_examples,
        observed_native_check_and_compute_overlap=True,
        unsafe_old_cutover_cases_rejected=4,local_http_scope_verified=True,real_sqlite_open=False,numeric_body_open=0,
        real_production_started=False))
    print(json.dumps(proof,ensure_ascii=False))


if __name__=="__main__":
    main()
