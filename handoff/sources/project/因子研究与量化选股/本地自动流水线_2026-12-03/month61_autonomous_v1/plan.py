"""Publish read-only MONTH61 coverage and an additive scheduler-v2 registration."""
import argparse
from pathlib import Path
import re
import sys

from annual import ADOPTION, STAGE, approval, binding
from archive import archive_controls
from controls import A92, B101, B108, HERE, MIB, NUM, PIPE, STATE, WAVE
from controls import bound, doc, module, need, publish, read
import json


PARENT = PIPE/"runtime_multifamily_v2"
PROJECT = PIPE.parent.parent
PYTHON = PROJECT/".venv-qlib/bin/python"
INVENTORY = HERE/"inventory_v2.json"
BINDING = "6333e6e22a67ad7b05886d8fd141e1fc7a7320385583ba7f0cac169be9a5b7c4"
PRODUCTION_CLASS = "month"
COMPARISON_CLASS = "month61_comparison"


def entry_pin(path):
    import hashlib
    # Registered Python has an executable alias. Keep that exact argv identity.
    if path == PYTHON:
        with path.open("rb") as f:
            raw=f.read(64*MIB+1)
        need(len(raw) <= 64*MIB, "PYTHON_ENTRY_SIZE")
        return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    return read(path)[0]


def code_refs():
    return {name:entry_pin(path) for name,path in {
        "wave":WAVE/"wave_run.py",
        "launcher":A92/"thinrunner.py",
        "axis":A92/"batch_axis.py",
        "runtime":A92/"runtime_config.json",
        "guard":A92/"commit_guard.py",
        "check":PIPE/"validation/month61_generic/check.py",
        "checkpoint":PIPE/"runtime_multifamily_v1/checkpoint_v1/checkpoint.py",
        "validation":PIPE/"validation/validate.py",
        "b108":B108/"compare.py",
        "b121":NUM/"B_MONTH61后续波通用票据与05_06准备_v121/wave_handoff.py",
        "b118":NUM/"B_MONTH61波内年度票据自动独验接入_v118/handoff.py",
        "oracle":B101/"adapter.py",
        "annual":HERE/"annual.py",
        "archive":HERE/"archive.py",
        "controls":HERE/"controls.py",
        "python":PYTHON}.items()}


def candidate(destination):
    inventory,pin = doc(INVENTORY)
    need(len(inventory["rows"]) == 1024, "FORMAL_BUCKET_YEAR_COUNT")
    representative, = (r for r in inventory["rows"] if (r["bucket"],r["year"]) == (14,2010))
    file = bound(representative["source_readset"])
    year, = (r for r in file["years"] if r["year"] == 2010)
    need((year["full_keys"],year["full_key_sha256"],year["sample_keys"]) ==
         (representative["keys"],representative["full_key_sha256"],1464), "FIRST_FULL_AND_SAMPLE_AXIS")
    same, = (b for b in bound(inventory["a97_schedule"])["buckets"] if b["bucket"] == 14)
    official, = (p for p in same["year_jobs"] if p["year"] == 2010)
    home=B101/"wave_b14_2010/bucket_14"
    scope_metadata,scope_meta_pin=doc(HERE/"FIRST_ORACLE_SCOPE_METADATA.json")
    need(scope_metadata["bucket"]==14 and
         scope_metadata["independent_samples"]==year["sample_keys"] and
         scope_metadata["years"]["2010"]["sample_key_sha256"]==year["sample_keys_sha256"],
         "FIRST_PUBLIC_ORACLE_SCOPE_PIN")
    code=code_refs()
    need(code["launcher"]["sha256"]=="4e39198506adacf66ea945973693a0ad55b7d73d42b116a669a4ce835169e0d5" and
         code["b108"]["sha256"]=="e1e98bb07f0bc649b18e52d3f1bae63185e59a2d8fe157f4475fa6eb8247ff26",
         "FROZEN_BASELINE_AND_CHECKER")
    pending = {f'month61.{r["bucket"]:02}.{r["year"]}':r for r in inventory["rows"]
               if r["route"] == "UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE"}
    reviews = [archive_controls(r,inventory["legacy_paused_release_index"]) for r in pending.values()]
    wave=module("_month61_public_role_contract",WAVE/"wave_run.py",code["wave"])
    roles=wave.source_contract()
    need(set(roles)==set(inventory["formal_source_ids"]),"EXACT_61_SCOPE_ROLE_CONTRACT")
    existing_oracle_buckets=sorted({int(p.parent.name.removeprefix("bucket_"))
                        for p in B101.glob("*/bucket_*/EXPECTED_READY.json")})
    pending_base=[r for r in inventory["rows"] if r["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION"]
    need(not {r["bucket"] for r in pending_base}&set(existing_oracle_buckets) and
         all(0 < r["prepared_bound_upper"] <= 256*MIB for r in pending_base),
         "PENDING_SCOPE_ORACLE_OR_INPUT_BUDGET_CHANGED")
    no_history = sum(r["missing_history_keys"] or 0 for r in inventory["rows"]
                     if r["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION")
    adoption = dict(status="METADATA_TEMPLATE_UNADOPTED",stage=STAGE,effects=False,state_dir=str(STATE),
                    inventory=pin,code=code,annual={"month61.14.2010":None},
                    archives={key:r["unbooked_producer"] for key,r in pending.items()})
    planned = dict(id="month61.14.2010",full_keys=year["full_keys"],full_key_sha256=year["full_key_sha256"],
                   sample_keys=year["sample_keys"],sample_key_sha256=year["sample_keys_sha256"],
                   independent_scope_metadata=scope_meta_pin,
                   oracle_prepared_bytes=scope_metadata["expected_read_bytes"],
                   oracle_prepared_frames=scope_metadata["expected_frame_count"],
                   oracle_reference_bytes=sum(p["bytes"] for p in scope_metadata["public_reference_pins"].values()),
                   source_readset=representative["source_readset"],prepared_manifest=file["base_input_manifest"],
                   input_content_evidence_scope=file["input_acceptance_scope"],existing_metadata_receipt=file["input_acceptance"],
                   independent_proof_expected_ready=str(home/"EXPECTED_READY.json"),
                   ready_candidates_found=[str(p) for p in sorted(B101.glob("*/bucket_14/EXPECTED_READY.json"))],
                   oracle_input_receipt=str(home/"verified_input_v1/input_receipt.json"),
                   oracle_scope_pin="exact B101 approval JSON and SHA after independent preparation",
                   output=str(HERE/"runs/month61.14.2010"),stage=STAGE,
                   base_encoded_plus_decoded_upper_bytes=official["base_encoded_plus_decoded_upper_bytes"],
                   phase_read_and_key_budget=official["phases"],
                   production=dict(full_annual_process_rss=2048*MIB,threads=2,annual_output=64*MIB,
                     max_native_sessions=7400,max_microbatch_keys=2048,disk_reserve=8192*MIB),
                   comparison=dict(encoded=32*MIB,arrow=256*MIB,control=64*MIB,rss=1024*MIB,
                     output=64*MIB,threads=2),no_history_keys=representative["missing_history_keys"],
                   history_notes="A92 keeps month-specific cutoff, explicit missing values and frozen unit; no price or output payload open")
    return publish(destination,dict(status="MONTH61_PUBLIC_PLAN",scope="MONTH61 64 buckets x 2010–2025",
             formal_axis=inventory["formal_axis"],inventory=pin,code=code,old_acceptance_unchanged=True,
             new_real_tasks_registered=0,real_body_opens=0,efficacy_authorized=False,
             route_bucket_years=inventory["route_bucket_years"],route_keys=inventory["route_keys"],
             retained_no_history_keys_in_ordinary_pending=no_history,
             existing_oracle_buckets=existing_oracle_buckets, per_source_contracts=roles,
             planned_base_sample_count=sum(r["source_expectation_keys"] for r in pending_base),
             base_ordinary_years_for_overlay_buckets=[r["year"] for r in pending_base if r["bucket"]==27],
             unresolved_overlay_scope=[{k:r[k] for k in ("bucket","year","keys","overlay_keys","full_key_sha256","source_readset")}
                                       for r in inventory["rows"] if r["overlay_keys"]],
             widest_base_input_upper_bytes=max(r["prepared_bound_upper"] for r in pending_base),
             first_representative=planned,archive_metadata_review=reviews,adoption_template=adoption))


def oracle_scope(bucket, years, output=None):
    """Produce the exact B101 pre-data metadata, using JSON and pinned cache indexes only."""
    inventory,_=doc(INVENTORY)
    years=sorted(years)
    wanted=set(years)
    scoped=[r for r in inventory["rows"] if r["bucket"]==bucket and r["year"] in wanted]
    need(len(wanted)==len(years)==len(scoped)>0 and
         all(r["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION" for r in scoped),
         "ONLY_PENDING_ORDINARY_BUCKET_YEARS")
    schedule=bound(inventory["a97_schedule"])
    row, = (b for b in schedule["buckets"] if b["bucket"]==bucket)
    readset=bound(row["readset"])
    native=bound(readset["input_index"])
    accepted=bound(readset["input_acceptance"])
    need(readset["input_acceptance_scope"]=="SOURCE_AND_CACHE_METADATA_ONLY"
         and accepted["status"]=="PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY"
         and any(x["bucket"]==bucket and x["cache_manifest"]==readset["base_input_manifest"]
                 for x in accepted["per_bucket"]), "EXACT_PREPARED_SCOPE_METADATA")
    program=B101/"adapter.py"
    oracle=module("_month61_b101_scope",program,read(program)[0])
    def key_wire(values):
        return json.dumps(values,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    value=oracle.project_bucket(readset,bucket,years,row,schedule["source_ids"],native,key_wire)
    for annual in scoped:
        registered=value["years"][str(annual["year"])]
        need((registered["full_keys"],registered["full_key_sha256"],registered["sample_keys"],
              registered["sample_key_sha256"]) ==
             (annual["keys"],annual["full_key_sha256"],annual["source_expectation_keys"],
              annual["source_expectation_keys_sha256"]), "EXACT_INDEPENDENT_SAMPLE_AND_ANNUAL_AXIS")
    value.update(input_acceptance_scope=readset["input_acceptance_scope"],
                 input_acceptance=readset["input_acceptance"],base_input_manifest=readset["base_input_manifest"])
    return value if output is None else publish(output,value)


def registered(phase, task_id, output, adoption, code, resource):
    filename = "archive" if phase=="archive" else "annual"
    role = "compute" if phase=="compute" else "check"
    prefix = [str(PYTHON),"-B","-u",code[filename]["path"]]
    tail = [task_id,adoption["path"],adoption["sha256"],str(output)]
    if filename == "annual":
        tail.insert(0,phase)
    pins = [code[k] for k in ("python",filename,"controls","annual","archive","wave","launcher","axis",
                              "runtime","guard","check","checkpoint","validation","b108","b121","b118","oracle")]
    pins = list({p["path"]:p for p in pins}.values())
    entry=dict(role=role,argv_prefix=prefix,tail_regex=[re.escape(v) for v in tail],cwd=str(HERE),pins=pins,
               checkpoint_safe=role=="compute",limits={k:resource[k] for k in ("rss_bytes","threads","output_bytes")}
               | {"timeout_seconds":3600},output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
    if role=="compute":
        entry["output_args"]=[len(tail)-1]
    return prefix+tail,entry


def new_task(scope,route,adoption,code,classes,proof):
    archive = route == "archive"
    out = Path(proof["ready"]["path"]) if archive else HERE/"runs"/scope
    checker,check_entry = registered(route if archive else "check",scope,out,adoption,code,classes[COMPARISON_CLASS])
    compute,entries = [],[check_entry]
    inputs = [adoption]
    if archive:
        inputs.extend([proof["ticket"],proof["producer_summary"],proof["compute_exit"]])
    else:
        compute,prod_entry = registered("compute",scope,out,adoption,code,classes[PRODUCTION_CLASS])
        entries.append(prod_entry)
        inputs.extend([proof["selected"][k] for k in ("expected_ready","input_acceptance","oracle_scope")])
        inputs.extend([proof["source_readset"],proof["prepared"]])
    task=dict(id=scope,family="MONTH61",cwd=str(HERE),dependencies=[],command=compute,check_command=checker,
              resume_policy="reuse_only" if archive else "checkpoint",
              resource_class=PRODUCTION_CLASS,check_resource_class=COMPARISON_CLASS,max_attempts=2,
              timeout_seconds=3600,inputs=inputs,outputs=[str(out)])
    return task,entries


def existing_bundle(previous=None, previous_sha=None):
    base,base_pin = doc(PARENT/"binding.json",BINDING)
    if previous is None:
        need(previous_sha is None,"PARENT_PLAN_SHA_WITHOUT_PATH")
        return base,base_pin
    need(previous.parent.parent==HERE and previous.name=="ADDITIVE_PLAN_READY.json"
         and previous_sha is not None,"EXACT_PREVIOUS_ADDITIVE_PLAN")
    manifest,pin=doc(previous,previous_sha)
    need(manifest["status"]=="MONTH61_ADDITIVE_PLAN_READY" and manifest["state"]==str(STATE)
         and manifest["effects"] is False and manifest["base_runtime_binding"]==base_pin
         and Path(manifest["config"]["path"])==previous.parent/"config.json"
         and Path(manifest["registry"]["path"])==previous.parent/"registry.json",
         "FROZEN_PREVIOUS_RUNTIME_CHAIN")
    return manifest,pin


def merge(path,digest,destination,previous=None,previous_sha=None):
    policy,_ = doc(path,digest)
    actual = code_refs()
    need(policy["status"] == ADOPTION and policy["stage"] == STAGE and policy["effects"] is False
         and policy["state_dir"] == str(STATE) and policy["code"] == actual,"ADOPTED_CODE_AND_SINGLE_LEDGER")
    inventory,current = doc(INVENTORY,policy["inventory"])
    need(set(policy["archives"]).isdisjoint(policy["annual"]) and
         0 < len(policy["archives"])+len(policy["annual"]) <= 1024,"EXACT_ADOPTION_SLOTS")
    parent,parent_pin = existing_bundle(previous,previous_sha)
    _,base_runtime_binding = existing_bundle()
    config,registry = map(bound,(parent["config"],parent["registry"]))
    compiler_pin = read(PIPE/"scheduler_v2/contracts.py")[0]
    core = module("_month61_scheduler_contracts",Path(compiler_pin["path"]),compiler_pin)
    _,resources,prior,_ = core.load_plan(Path(parent["config"]["path"]),Path(parent["registry"]["path"]))
    classes = resources["classes"]
    need(classes[PRODUCTION_CLASS] == dict(lane="production",rss_bytes=2048*MIB,threads=2,output_bytes=64*MIB)
         and classes[COMPARISON_CLASS] == dict(lane="comparison",rss_bytes=1024*MIB,threads=2,output_bytes=64*MIB),
         "UNCHANGED_MONTH61_RESOURCE_CLASSES")
    adopted, tasks, entries, reviews = None,[],[],[]
    for lane in ("archives","annual"):
        for scope in sorted(policy[lane]):
            adoption,pinned,iv,row = approval(path,digest,scope,lane)
            need(iv == inventory and pinned == policy,"ONE_SCOPE_ADOPTION")
            adopted = adoption
            if lane=="archives":
                reviews.append(archive_controls(row,inventory["legacy_paused_release_index"]))
                proof=policy[lane][scope]
            else:
                _,plan,prepared,_,_ = binding(scope,adoption,policy,inventory,row)
                proof=dict(selected=policy[lane][scope],source_readset=row["source_readset"],prepared=prepared)
                reviews.append(dict(scope=scope,full_keys=plan["exact_scope"]["keys"],numerical_run=False))
            task,add = new_task(scope,"archive" if lane=="archives" else "annual",adoption,actual,classes,proof)
            tasks.append(task)
            entries.extend(add)
    need(not set(prior)&{t["id"] for t in tasks},"ADDITIVE_MONTH61_TASKS_ONLY")
    # Scope is part of every v2 task identity. Keep it byte-semantically identical.
    config["tasks"].extend(tasks)
    registry["entries"].extend(entries)
    registry["output_roots"] = sorted(set(registry["output_roots"])|{str(HERE/"runs")})
    registry["reuse_roots"] = sorted(set(registry["reuse_roots"])|
                           {str(Path(t["outputs"][0]).parent) for t in tasks if t["resume_policy"]=="reuse_only"})
    config_pin = publish(destination/"config.json",config)
    registry_pin = publish(destination/"registry.json",registry)
    state,_,after,_ = core.load_plan(Path(config_pin["path"]),Path(registry_pin["path"]))
    need(state == STATE and all(after[k]["identity"] == v["identity"] for k,v in prior.items()),
         "EXISTING_RUNTIME_TASK_IDENTITY_DRIFT")
    return publish(destination/"ADDITIVE_PLAN_READY.json",dict(status="MONTH61_ADDITIVE_PLAN_READY",
           activation_started=False,effects=False,state=str(STATE),formal_scope=current,adoption=adopted,
           config=config_pin,registry=registry_pin,unchanged_existing_tasks=len(prior),
           previous_bundle=parent_pin,base_runtime_binding=base_runtime_binding,
           added=[dict(task=t["id"],identity=after[t["id"]]["identity"],mode=t["resume_policy"]) for t in tasks],
           reviews=reviews))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action",required=True)
    public = sub.add_parser("public-plan")
    public.add_argument("out",type=Path)
    oracle = sub.add_parser("oracle-scope")
    oracle.add_argument("out",type=Path)
    oracle.add_argument("--bucket",type=int,required=True)
    oracle.add_argument("--year",type=int,action="append",required=True)
    append = sub.add_parser("compile")
    append.add_argument("adoption",type=Path)
    append.add_argument("sha256")
    append.add_argument("out",type=Path)
    append.add_argument("--parent-plan",type=Path)
    append.add_argument("--parent-sha256")
    args = parser.parse_args()
    need(args.out.parent==HERE and args.out.resolve()==args.out and not args.out.exists(),"NEW_OWNED_PLAN_TARGET")
    if args.action=="public-plan":
        print(candidate(args.out))
    elif args.action=="oracle-scope":
        print(oracle_scope(args.bucket,args.year,args.out))
    else:
        args.out.mkdir(exist_ok=False)
        print(merge(args.adoption,args.sha256,args.out,args.parent_plan,args.parent_sha256))


if __name__=="__main__":
    main()
