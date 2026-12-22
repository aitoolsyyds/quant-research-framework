"""Isolated v2 handoff, production order, PID binding and status presentation."""
from contextlib import redirect_stdout
from copy import deepcopy
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
from urllib.request import urlopen

from bundle import HERE, MOM, OWNER, checked, document, load_core, write, HEADER
from pipeline import binding, call_scheduler
from progress import make_server

MIB=1<<20


def fixture(path, jobs, bad=False):
    _, ref = document(path/"literal.json")
    python=Path(sys.executable)
    code=HERE/"synthetic_worker.py"
    executable={"path":str(python),"sha256":sha256(python.read_bytes()).hexdigest()}
    _,worker=document(path/"worker_pin.json")
    code_pin=json.loads((path/"worker_pin.json").read_bytes())
    settings={"rss_bytes":128*MIB,"threads":1,"output_bytes":MIB}
    prefixes = [str(python),"-B","-u",str(code)]
    tasks=[];entries=[]
    for key in jobs:
        output=str(path/"outputs"/(key+".json"))
        variant="wrong_pid" if bad and key.startswith("mom2") else "native"
        comp=prefixes+["compute",output,str(path/"literal.json"),variant]
        check=prefixes+["check",output,str(path/"literal.json"),variant]
        for role,argv in (("compute",comp),("check",check)):
            entries.append(dict(role=role,argv_prefix=prefixes,pins=[code_pin,executable],
                                tail_regex=[re.escape(x) for x in argv[4:]],cwd=str(HERE),checkpoint_safe=False,
                                output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1",
                                limits=dict(settings,timeout_seconds=20)))
        tasks.append(dict(id=key,family="FISCAL162" if key.startswith("fiscal") else "MONTHLY_MOM2",
                          cwd=str(HERE),dependencies=[],inputs=[ref],command=comp,check_command=check,outputs=[output],
                          resume_policy="fresh_only",resource_class="production",timeout_seconds=20,max_attempts=1))
    candidate=dict(HEADER,tasks=tasks,scope={"fixture":"isolated-two-family"},
                   resource_limits=dict(production_slots=1,comparison_slots=1,memory_budget_bytes=9<<30,
                        min_free_disk_bytes=8<<30,classes={key:dict(settings,lane=key) for key in ("production","comparison")}))
    tag=str(len(jobs))
    config=path/f"config{tag}.json"
    policy=path/f"policy{tag}.json"
    write(config,candidate)
    write(policy,dict(HEADER,state_dir=str(path/"state"),output_roots=[str(path/"outputs")],entries=entries))
    return config,policy


def prepare_fixture(path):
    path.mkdir()
    (path/"outputs").mkdir()
    write(path/"literal.json",{"origin":"ARTIFICIAL","literal":7})
    write(path/"worker_pin.json",{"path":str(HERE/"synthetic_worker.py"),
         "sha256":sha256((HERE/"synthetic_worker.py").read_bytes()).hexdigest()})


def invoke(core,cfg,reg,use_order):
    capture=StringIO()
    if use_order:
        with redirect_stdout(capture):
            code=call_scheduler(core,cfg,reg,"run",after="fiscal.b",inserted="mom2.fixture")
    else:
        old=sys.argv
        sys.argv=[core.__file__,"--config",str(cfg),"--policy",str(reg),"run"]
        try:
            with redirect_stdout(capture):
                code=core.main()
        finally:
            sys.argv=old
    return code,json.loads(capture.getvalue())


def records(path):
    require=(path/"state").is_dir() and path!=OWNER
    assert require
    with sqlite3.connect((path/"state/pipeline.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
        return {k:(r,a,b,s) for k,r,a,b,s in db.execute(
            "SELECT id,identity,compute_attempts,check_attempts,state FROM tasks")}


def age_unrelated_check(b, demo):
    view=deepcopy(b)
    expected_cfg=b["config"]["sha256"]
    # The server reads the fixture's atomic scheduler snapshot on each request.
    view["active_state_dir"]=str(demo/"state")
    diff=checked(b["control_diff"])
    diff["ordered_tasks"]=["fiscal.a","fiscal.b","mom2.fixture","fiscal.c"]
    view["control_diff"]=write(demo/"ui_diff.json",diff)
    status,_=document(demo/"state/status.json")
    status["versions"]["config_sha256"]=expected_cfg
    data=(json.dumps(status,ensure_ascii=False)+"\n").encode()
    (demo/"state/status.json").write_bytes(data)
    with make_server(view,0) as server:
        thread=Thread(target=server.serve_forever,daemon=True)
        thread.start()
        url=f"http://127.0.0.1:{server.server_port}/"
        try:
            with urlopen(url,timeout=4) as resp:
                page=resp.read().decode()
            assert all(t in page for t in ["527","1,928","MomRev / MomVol","5,190","当前状态来自联合配置"])
            status["versions"]["config_sha256"]="synthetic_previous_configuration"
            (demo/"state/status.json").write_text(json.dumps(status,ensure_ascii=False))
            with urlopen(url,timeout=4) as resp:
                assert "当前状态来自既有配置" in resp.read().decode()
        finally:
            server.shutdown()
            thread.join(5)


def main():
    b=binding()
    core=load_core(b["upstream"])
    with tempfile.TemporaryDirectory(dir=HERE) as root:
        path=Path(root)
        demo=path/"positive"
        prepare_fixture(demo)
        cfg,reg=fixture(demo,["fiscal.a"])
        code,first=invoke(core,cfg,reg,use_order=False)
        assert code==0 and first["counts"]["passed"]==1
        old=records(demo)["fiscal.a"]
        original_hash=sha256((demo/"outputs/fiscal.a.json").read_bytes()).hexdigest()

        cfg,reg=fixture(demo,["fiscal.a","fiscal.b","fiscal.c","mom2.fixture"])
        code,after=invoke(core,cfg,reg,use_order=True)
        now=records(demo)
        assert code==0 and after["counts"]["passed"]==4 and now["fiscal.a"]==old
        assert sha256((demo/"outputs/fiscal.a.json").read_bytes()).hexdigest()==original_hash
        timeline=[document(demo/"outputs"/(name+".json"))[0]["start_ns"]
                  for name in ["fiscal.a","fiscal.b","mom2.fixture","fiscal.c"]]
        assert timeline==sorted(set(timeline))
        valid_mom,_=document(demo/"state/attempts/mom2.fixture/compute-001/exit.json")
        valid_check,_=document(demo/"state/attempts/mom2.fixture/check-001/exit.json")
        assert valid_mom["native_exit"]==valid_check["native_exit"]==0
        assert valid_mom["pid"]==valid_mom["adapter_pid"]!=valid_mom["supervisor_pid"]
        assert (demo/"state/attempts/mom2.fixture/check-001/receipt.json").is_file()
        age_unrelated_check(b,demo)

        bad=path/"wrong_pid"
        prepare_fixture(bad)
        cfg,reg=fixture(bad,["fiscal.b","fiscal.c","mom2.fixture"],bad=True)
        code,report=invoke(core,cfg,reg,use_order=True)
        assert code==1 and records(bad)["mom2.fixture"][-1]=="failed" and report["counts"]["check_passed"]==2
        assert not (bad/"state/attempts/mom2.fixture/check-001/receipt.json").exists()
        f,_=document(bad/"state/attempts/mom2.fixture/check-001/exit.json")
        assert f["native_exit"]!=0

    wrong=subprocess.run([sys.executable,"-B","-u",str(HERE/"pipeline.py"),"run"],capture_output=True,text=True)
    assert wrong.returncode==2 and "SELECT_EXACT_MULTIFAMILY_BUNDLE_BEFORE_ACTIVATION" in wrong.stderr
    evidence={"tests":["first existing artificial task persisted on same fixture state",
                       "addition kept identity, output and attempt counters",
                       "native compute order fiscal.a fiscal.b mom2 fiscal.c with one production slot",
                       "verified actual Mom2 fixture adapter and checker PID/exit",
                       "misbound PID failed and other fiscal tasks continued",
                       "localhost progress updates from original status rather than a second publisher",
                       "real wrapper no-activation rejects before any state access"],
              "own_test_pid":os.getpid(),"mom_fixture_compute_pid":valid_mom["pid"],"mom_fixture_check_pid":valid_check["pid"],
              "positive_native_exit":0,"negative_native_exit":f["native_exit"],"actual_outputs_started":0,
              "whole_scope_definitions":527,"real_state_access":"none"}
    print(json.dumps(write(HERE/"synthetic_acceptance.json",evidence),ensure_ascii=False))


if __name__=="__main__":
    main()
