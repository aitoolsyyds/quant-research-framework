"""Exercise real scheduler v2 children with public synthetic MONTH61 checkpoint parts."""
import json
import os
import re
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from annual import actual_completion, attempt_stamp, committed_set, current_attempt, owned_control
from archive import archive_controls, archived_ticket
from controls import HERE, MIB, PIPE, bound, doc, module, need, publish, read, sha, wire
from plan import BINDING, INVENTORY, PARENT, code_refs, new_task, oracle_scope


SCOPE="month61.14.2010"
CORE=PIPE/"scheduler_v2/pipeline.py"
PIECES={"H1_01":[-0.0,None],"H2_01":[12.125]}
ART_ROOT=HERE/"fixture_runs"
STAGE="calculation_correctness_only"


def fixture_plan():
    phases={}
    for tag,values in PIECES.items():
        phases[tag.split("_")[0]]={"microbatches":[dict(sequence=1,keys=len(values),
                                                       expected_canonical_key_sha256=sha(wire(values)))]}
    return dict(exact_scope=dict(keys=3,canonical_keys_sha256=sha(wire(PIECES))),phase_keys=phases)


def fixture_worker(role, root):
    env=current_attempt(SCOPE,role,state=root/"state")
    out=root/"products/case"
    fixture_ref=read(root/"fixture.json")[0]
    prepared=fixture_ref
    chosen={"expected_ready":fixture_ref}
    policy=code_refs()
    cp=module("_fixture_ck",PIPE/"runtime_multifamily_v1/checkpoint_v1/checkpoint.py",policy["checkpoint"])
    plan=fixture_plan()
    if role=="compute":
        identity=dict(task_id=SCOPE,task_identity=env["identity"],adoption=fixture_ref,axis=plan["exact_scope"]["canonical_keys_sha256"],
                      expectation=fixture_ref,prepared=prepared,version=1,effects=False)
        attempt,stamp=attempt_stamp(cp,out,env,identity)
        plan_ref=owned_control(out/"plan.json",plan)
        scope_ref=owned_control(out/"compute_binding.json",dict(adoption=fixture_ref,plan=plan_ref,
                 expected_ready=fixture_ref,prepared_manifest=prepared,effects=False))
        base=out/"baseline"
        base.mkdir(exist_ok=True)
        counts={"new_keys":0,"skipped_existing_keys":0}
        for tag,values in PIECES.items():
            part=base/tag
            expected={"identity":env["identity"],"part":tag,"keys":len(values),"key_sha256":sha(wire(values))}
            if part.exists():
                need(doc(part/"commit.json")[0]==expected and
                     wire(doc(part/"synthetic.json")[0])==wire(values),"FIXTURE_EXISTING_COMMIT_DRIFT")
                counts["skipped_existing_keys"]+=len(values)
            else:
                work=out/f"{tag}_pending_{env['index']}"
                work.mkdir()
                publish(work/"synthetic.json",values)
                if tag=="H2_01" and root.name.startswith("pause-") and env["index"] == 1:
                    publish(root/"before_pause.json",{"pid":os.getpid(),"attempt":env["index"],"pgid":os.getpgrp()})
                    time.sleep(180)
                publish(work/"commit.json",expected)
                work.rename(part)
                counts["new_keys"]+=len(values)
        note=dict(origin="ARTIFICIAL",phase="baseline",pid=os.getpid(),bucket=14,year=2010,
                  scope_key_sha256=plan["exact_scope"]["canonical_keys_sha256"],identity=env["identity"],
                  original_quote_opens=0,emitted_intermediate_gzip=0,counts=counts)
        publish(out/f'invocation_baseline_{note["pid"]}.json',note)
        commits=committed_set(out,plan,env["identity"])
        publish(attempt/"RESULT_READY.json",dict(status="PRODUCED_AWAITING_INDEPENDENT_CHECK",schema_version=1,
                scope=SCOPE,stage=STAGE,effects=False,task_identity=env["identity"],key_count=3,
                attempt=stamp,plan=plan_ref,compute_binding=scope_ref,commits=commits,input_io=note))
        return
    ready,note,pins=actual_completion(out,env,fixture_ref,SCOPE,plan,prepared,chosen,cp,origin="ARTIFICIAL")
    found={tag:doc(out/"baseline"/tag/"synthetic.json")[0] for tag in ("H1_01","H2_01")}
    need(found["H1_01"][0].hex()=="-0x0.0p+0" and found["H1_01"][1] is None and
         found["H2_01"][0].as_integer_ratio()==(97,8) and
         wire(found)==wire(PIECES) and ready["key_count"] == 3, "FIXTURE_LITERAL_INDEPENDENT_DIFF")
    coverage={"structure":dict(mode="full",checked=3,expected=3,differences=0),
              "numeric":dict(mode="prespecified_sample",checked=3,expected=3,differences=0)}
    artifacts=[pins[0],*ready["commits"]]
    publish(env["receipt"],dict(schema_version=1,task_id=SCOPE,task_identity=env["identity"],status="passed",
            complete=True,scope=dict(stage=STAGE,efficacy_authorized=False,family="MONTH61"),
            observed=dict(counts=coverage,versions={"fixture":1},pins=[*pins,*ready["commits"]]),
            comparison={"mode":"exact","passed":True},limitations=["Three synthetic values only"],
            artifacts=artifacts))


def fixtures_config(root, source):
    config_header=dict(schema_version=1,stage=STAGE,efficacy_authorized=False)
    pc=dict(lane="production",rss_bytes=256*MIB,threads=1,output_bytes=MIB)
    cc=pc|{"lane":"comparison"}
    classes={"month":pc,"comparison":cc}
    (root/"products").mkdir()
    prefix=[sys.executable,"-B","-u",str(Path(__file__).resolve())]
    tails={role:["worker",role,str(root),str(root/"products/case")] for role in ("compute","check")}
    policy=config_header|dict(state_dir=str(root/"state"),output_roots=[str(root/"products")],entries=[
        dict(role=role,argv_prefix=prefix,cwd=str(HERE),
             pins=[source["python"],source["fixture"],source["annual"],source["controls"],source["checkpoint"]],
             tail_regex=[re.escape(x) for x in tail],checkpoint_safe=role=="compute",
             limits=dict(rss_bytes=256*MIB,threads=1,output_bytes=MIB,timeout_seconds=240),
             output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        for role,tail in tails.items()])
    task=dict(id=SCOPE,family="MONTH61",cwd=str(HERE),dependencies=[],command=prefix+tails["compute"],
              check_command=prefix+tails["check"],resource_class="month",resume_policy="checkpoint",
              inputs=[publish(root/"fixture.json",{"origin":"ARTIFICIAL","result":PIECES})],
              outputs=[str(root/"products/case")],timeout_seconds=240,max_attempts=1)
    config=config_header|dict(scope={"origin":"ARTIFICIAL"},resource_limits=dict(production_slots=1,
           comparison_slots=1,min_free_disk_bytes=8*2**30,memory_budget_bytes=512*MIB,classes=classes),tasks=[task])
    publish(root/"config.json",config)
    publish(root/"registry.json",policy)
    return [sys.executable,"-B","-u",str(CORE),"--config",str(root/"config.json"),"--policy",str(root/"registry.json")]


def invoke(args, mode, code=0):
    child=subprocess.run([*args,mode],capture_output=True,text=True,timeout=30)
    need(child.returncode == code, f"FIXTURE_{mode}_EXIT:{child.returncode}:{child.stdout[-2200:]}:{child.stderr[-1000:]}")
    return json.loads(child.stdout)


def wait_for(path, process):
    end=time.monotonic()+15
    while not path.exists():
        need(process.poll() is None and time.monotonic()<end,"FIXTURE_GATE_TIMEOUT")
        time.sleep(.02)


def test_scheduler(root, source):
    a=fixtures_config(root,source)
    invoke(a,"plan")
    with subprocess.Popen([*a,"run"],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as process:
        marker=root/"before_pause.json"
        try:
            wait_for(marker,process)
            before=read(root/"products/case/baseline/H1_01/commit.json")[0]
            pause=invoke(a,"pause")
            stdout,err=process.communicate(timeout=15)
            need(pause["pause_requested"] is True and process.returncode == 3,
                 f"FIXTURE_PAUSE_SETTLE:{process.returncode}:{stdout[-1000:]}:{err[-1000:]}")
        finally:
            if process.poll() is None:
                process.terminate()
    stopped,_=doc(root/"state/attempts"/SCOPE/"compute-001/exit.json")
    resume=invoke(a,"resume")
    last,_=doc(root/"products/case/producer_attempts/002/RESULT_READY.json")
    checked,_=doc(root/"state/attempts"/SCOPE/"check-001/receipt.json")
    native,_=doc(root/"state/attempts"/SCOPE/"compute-002/exit.json")
    need(stopped["native_exit"] not in (None,0) and native["native_exit"] == 0 and
         read(root/"products/case/baseline/H1_01/commit.json")[0] == before and
         last["input_io"]["counts"] == {"new_keys":1,"skipped_existing_keys":2} and
         (root/"products/case/H2_01_pending_1/synthetic.json").is_file() and
         checked["observed"]["counts"]["numeric"]["checked"]==3 and
         resume["counts"]["passed"]==1,"FIXTURE_REUSED_PREFIX_OR_NATIVE_BINDING")
    rerun=invoke(a,"run")
    need(rerun["counts"]["passed"]==1 and not (root/"state/attempts"/SCOPE/"compute-003").exists(),
         "FIXTURE_NO_DUPLICATE_COMPUTE")
    return dict(stopped_pid=stopped["pid"],stopped_exit=stopped["native_exit"],resume_pid=native["pid"],
                resume_exit=native["native_exit"],reused=2,new=1,registered_limit=1,comparison_keys=3,
                first_commit_unchanged=True,retained_partial=True,three_synthetic_values_only=True)


def test_registration(root, inventory, plan, source):
    parent,_=doc(PARENT/"binding.json",BINDING)
    config,policy=map(bound,(parent["config"],parent["registry"]))
    cp=module("_fixture_core_contracts",PIPE/"scheduler_v2/contracts.py",read(PIPE/"scheduler_v2/contracts.py")[0])
    _,old_resource,old,_=cp.load_plan(Path(parent["config"]["path"]),Path(parent["registry"]["path"]))
    staged=publish(root/"UNADOPTED_COMPILE_ONLY.json",{"status":"FIXTURE_ONLY"})
    archives=plan["adoption_template"]["archives"]
    proof=dict(selected={k:staged for k in ("expected_ready","input_acceptance","oracle_scope")},
               source_readset=plan["first_representative"]["source_readset"],
               prepared=plan["first_representative"]["prepared_manifest"])
    # Pin paths need to be distinct. These are metadata only and the fixture cannot pass adoption.
    proof["selected"]={k:publish(root/f"{k}.json",{"status":"FIXTURE_ONLY"}) for k in proof["selected"]}
    for task_id, lane, item in [(SCOPE,"annual",proof),*((scope,"archive",x) for scope,x in archives.items())]:
        row,entries=new_task(task_id,lane,staged,source,old_resource["classes"],item)
        config["tasks"].append(row)
        policy["entries"].extend(entries)
        roots=policy["output_roots"] if lane == "annual" else policy["reuse_roots"]
        roots.append(str(Path(row["outputs"][0]).parent))
    pp = publish(root/"policy.json",policy)
    pc = publish(root/"config.json",config)
    state,_,all_tasks,_=cp.load_plan(Path(pc["path"]),Path(pp["path"]))
    need(str(state)==plan["adoption_template"]["state_dir"] and len(all_tasks)==len(old)+6 and
         all(all_tasks[x]["identity"]==v["identity"] for x,v in old.items()) and
         all(all_tasks[x]["task"]["command"]==[] for x in archives) and
         all_tasks[SCOPE]["task"]["resume_policy"]=="checkpoint","FIXTURE_ADDITIVE_REGISTRATION")
    config["tasks"][-1]["outputs"]=config["tasks"][-2]["outputs"]
    bad=publish(root/"overlap.json",config)
    try:
        cp.load_plan(Path(bad["path"]),Path(pp["path"]))
    except cp.ContractError as error:
        need("OUTPUT_OWNERSHIP_OVERLAP" in str(error),"UNEXPECTED_OVERLAP_ERROR")
    else:
        raise AssertionError("OVERLAPPING_ARCHIVE_OUTPUT_ACCEPTED")
    return dict(existing_task_identities_preserved=len(old),annual_checkpoint_tasks=1,reuse_only_tasks=5,
                duplicate_output_rejected=True,actual_state_db_opened=False)


def public_suite():
    opens=[]
    def audit(event,args):
        if event=="open" and isinstance(args[0],(str,bytes,os.PathLike)):
            name=Path(os.fsdecode(args[0]))
            if "dependency_windows" in str(name) or name.suffix in {".parquet",".gz",".npz",".arrow",".pkl"}:
                opens.append(str(name))
                raise AssertionError("NUMERIC_BODY_NOT_IN_PUBLIC_SUITE:"+str(name))
    sys.addaudithook(audit)
    inventory,_=doc(INVENTORY)
    plan,_=doc(HERE/"PUBLIC_PLAN_READY.json")
    code=code_refs()
    archive_pass=[]
    for row in inventory["rows"]:
        if not row["unbooked_producer"]:
            continue
        info=archive_controls(row,inventory["legacy_paused_release_index"])
        *_,job,ticket,_,_=archived_ticket(inventory["legacy_paused_release_index"],row["unbooked_producer"],
                                          (row["bucket"],row["year"]),code["check"])
        need(job["expected_keys"]==info["keys"] and ticket["efficacy"] is False,"ARCHIVE_FROZEN_B121_PRECHECK")
        archive_pass.append(info)
    exact,exact_pin=doc(HERE/"FIRST_ORACLE_SCOPE_METADATA.json")
    need(exact==oracle_scope(14,[2010]) and exact["independent_samples"]==1464,
         "EXACT_FIRST_INDEPENDENT_SCOPE")
    stress=oracle_scope(21,[2013])
    need(stress["independent_samples"]==1525,"PRESERVE_A97_EXTRA_STRESS_CASE")
    for bucket in (27,30):
        ordinary=oracle_scope(bucket,[2010,2023])
        need(ordinary["independent_samples"]==2928 and ordinary["pending_overlay_years"]==[2024,2025],
             "ORDINARY_PREFIX_OF_OVERLAY_BUCKET")
        try:
            oracle_scope(bucket,[2024])
        except ValueError as error:
            need(str(error)=="ONLY_PENDING_ORDINARY_BUCKET_YEARS","WRONG_OVERLAY_REJECTION")
        else:
            raise AssertionError("UNSUPPORTED_OVERLAY_YEAR_ADMITTED")
    code["fixture"]=read(Path(__file__).resolve())[0]
    ART_ROOT.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="registry-",dir=ART_ROOT) as registered, TemporaryDirectory(prefix="pause-",dir=ART_ROOT) as trial:
        report=dict(live_archive_B121_input_preflights=archive_pass,numeric_body_opens=opens,
                    additive_native_registry=test_registration(Path(registered),inventory,plan,code),
                    synthetic_scheduler_checkpoint=test_scheduler(Path(trial),code),
                    first_oracle_scope=exact_pin,first_oracle_frames=exact["expected_frame_count"],
                    first_oracle_prepared_bytes=exact["expected_read_bytes"],
                    stress_bucket21_2013_samples=stress["independent_samples"],
                    ordinary_overlay_bucket_years_preserved=True,unsupported_overlay_years_rejected=True,
                    run_pid=os.getpid(),effect_tests_started=0)
    print(json.dumps(report,sort_keys=True))


if __name__=="__main__":
    if len(sys.argv)>1:
        _,command,role,dirname,out=sys.argv
        need(command=="worker" and Path(dirname).parent==ART_ROOT and Path(out)==Path(dirname)/"products/case",
             "ARTIFICIAL_WORKER_ONLY")
        fixture_worker(role,Path(dirname))
    else:
        public_suite()
