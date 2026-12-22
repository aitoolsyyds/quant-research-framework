"""Native allowlisted entry for one isolated real slice and a distinct read-only preflight."""
from datetime import datetime
import math
import os
from pathlib import Path
from struct import pack, unpack
import sys

from common import *

ORIGINAL_COMPACT=PIPE/"technical_adapter/price265_full_native_adapter_v1"
WIRE=PIPE/"tech265_capacity_checkpoint_wire_v2"
FIXTURE=OUTPUTS/"shadow_check_fixture"
LIVE=OUTPUTS/"native_slice"
TEST_STATE=HERE/"test_state"
FIXTURE_MANIFEST=HERE/"SHADOW_CHECK_MANIFEST.json"
SLICE_EXPECTED=HERE/"SLICE_EXPECTED.json"
CHECK_TASK=TASK+"_check_only"


def request(path,sha,native,out):
    need(path==REQUEST and path.resolve()==path,"REQUEST_PATH_OUTSIDE_RELEASE")
    need(pin(path)["sha256"]==sha,"EXACT_REQUEST_HASH")
    r=read(path)
    need(native==str(NATIVE) and r["native"]==NATIVE and r["task_id"]==TASK and r["bucket"]==3 and r["year"]=="2010",
         "EXACT_NATIVE_YEAR_BUCKET")
    need(out==LIVE and out.resolve()==out and r["output"]==str(out),"OUTPUT_PATH_OUTSIDE_RELEASE")
    release=read(match(r["release"]))
    need(release["version"]==VERSION and Path(r["release"]["path"])==RELEASE,"RELEASE_VERSION")
    frozen=release["machine_scope"]
    need(frozen==dict(native=NATIVE,scope="tech265.03.2010",days=DATES,keys=len(DATES)*316),"FROZEN_SLICE_SCOPE")
    need(r["target_sha256"]==digest({str(NATIVE):DATES}) and r["component_keys"]==len(DATES)*316,
         "TARGET_DATE_OR_GRID_DRIFT")
    need(r["stage"]=="calculation_correctness_only" and not r["efficacy_authorized"] and r["mode"]=="prepared_real"
         and r["chunk_days"]==r["endpoint_block"]==4 and r["threads"]==2 and r["rss_cap"]==1<<30 and r["output_cap"]==256<<20
         and r["original_tolerance"]==dict(abs=1e-12,rel=1e-12),"FROZEN_METHOD_OR_RESOURCES")
    for ref in release["code"]+release["original_controls"]+[release["original_failure"]]:
        match(ref)
    columns=read(OLD/"SCOPE_READY.json")
    expect=read(OLD/"EXPECTED_READY.json")
    complete,=(x for x in columns["input_controls"] if Path(x["path"]).name=="INPUT_COMPLETE.json")
    need(r["parts"]==columns["parts"] and r["calendar"]==columns["calendar"] and r["native_index"]==columns["native_index"]
         and r["input_complete"]==complete and r["component_catalog"]==release["models"]["readset"]
         and r["code"]["batch"]==release["models"]["batch"] and r["original_tolerance"]==expect["tolerance"],
         "FROZEN_DATA_OR_CODE_BINDING")
    for part in r["parts"]:
        part_path=Path(part["path"])
        need(part_path.resolve(strict=True)==part_path and part_path.stat().st_size==part["bytes"],"PREPARED_INPUT_STAT")
    for ref in (r["native_index"],r["input_complete"],expect["ordered_dependencies"]):
        match(ref)
    return r,release


def audit(r,role,receipt=None):
    body={".parquet",".npz",".npy",".zip",".gz",".zst"}
    permit={Path(r["calendar"]["path"])} if role=="compute" else set()
    if role=="compute":
        permit.update(Path(ref["path"]) for ref in r["parts"])
    output=FIXTURE if role=="check-shadow" else LIVE
    def guard(event,args):
        need(event!="fcntl.flock","WORKER_CANNOT_ACQUIRE_LOCK")
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need((role=="compute" and path.is_relative_to(LIVE)) or path==receipt,
                 "WRITE_OUTSIDE_AUTHORIZED_WORKER_OUTPUT "+str(path))
        if path.suffix in body and (path.is_relative_to(FACTOR) or path.is_relative_to(PARALLEL)):
            need(path in permit or (role in {"compute","check","check-shadow"} and path.is_relative_to(output)),
                 "BODY_OUTSIDE_EXACT_LANE "+str(path))
    sys.addaudithook(guard)


def engines():
    sys.path[:0]=[str(ENGINE),str(WIRE),str(ORIGINAL_COMPACT)]
    import carrier
    import annual_lane
    import checker
    return carrier,annual_lane,checker


def lease_from_marker(marker,expected_path,fd_override=None):
    section=marker.get("production_lease")
    need(isinstance(section,dict),"PRODUCTION_LEASE_INHERITANCE_REQUIRED")
    fd=section.get("fd") if fd_override is None else fd_override
    try:
        actual=os.fstat(fd)
    except (OSError,TypeError):
        raise ValueError("PRODUCTION_LEASE_DESCRIPTOR_INVALID") from None
    expected=expected_path.stat()
    need((actual.st_dev,actual.st_ino)==(expected.st_dev,expected.st_ino)==(section["device"],section["inode"]),
         "PRODUCTION_LEASE_OBJECT_MISMATCH")
    return fd


def authorization(sha,r):
    need(SLOT.is_file() and SLOT.resolve()==SLOT and pin(SLOT)["sha256"]==sha,"COORDINATOR_SLOT_NOT_ISSUED_OR_HASH")
    slot=read(SLOT)
    need(slot["issuer_chat"]==MODERATOR and slot["decision"]=="RUN_PRICE265_STD5_V2_NATIVE_SLICE"
         and slot["version"]==VERSION and slot["task"]==TASK and slot["request"]==pin(REQUEST)
         and slot["release"]==r["release"] and slot["output"]==r["output"] and slot["target_sha256"]==r["target_sha256"]
         and slot["expected"]==pin(SLICE_EXPECTED),
         "EXACT_SCOPE_SLOT_BINDING")
    now=datetime.now().astimezone()
    opens,closes=(datetime.fromisoformat(slot[key]) for key in ("start_at","end_at"))
    need(opens.tzinfo is not None and closes.tzinfo is not None and opens<=now<closes,"NOT_IN_COORDINATOR_TIME_SLOT")
    need(isinstance(slot["predecessor_release"],dict),"CONTROLLER_PREDECESSOR_RELEASE")
    match(slot["predecessor_release"])
    lock=GLOBAL_LOCK.stat()
    need(slot["lock"]==dict(path=str(GLOBAL_LOCK),device=lock.st_dev,inode=lock.st_ino),"EXACT_SHARED_LOCK_OBJECT")
    return slot


def schedule():
    days=read(OLD/"TARGETS.json")
    appointments={r["observation_session"]:r for r in days["appointments"]}
    need(DATES==sorted(set(DATES)) and set(DATES)<=set(days["targets"][str(NATIVE)]),"SLICE_IN_ORIGINAL_ELIGIBLE_DATES")
    return [appointments[d] for d in DATES],{NATIVE:DATES}


def cold_check(base,checker,r,output,targets):
    from importlib.util import module_from_spec,spec_from_file_location
    spec=read(OLD/"PRESPECIFIED_READY.json")
    oracle=read(OLD/"EXPECTED_READY.json")
    path=PIPE/"validation/price265_2010_44/stc_supplement/stc_reference.py"
    spec_stc=spec_from_file_location("_std5v2_original_stc_checker",path)
    stc=module_from_spec(spec_stc)
    spec_stc.loader.exec_module(stc)
    return checker.check_product(base,r,spec,oracle,oracle["stc_expected_rows"],stc,targets,output)


def preflight(role,r,release):
    receipt=None
    if role=="check-shadow" and os.environ.get("PIPELINE_TASK_ID")==CHECK_TASK:
        receipt=Path(os.environ["PIPELINE_RECEIPT"])
        need(receipt.is_relative_to(TEST_STATE/"attempts"/CHECK_TASK) and receipt.resolve()==receipt
             and receipt.name=="receipt.json","CHECK_ONLY_RECEIPT_PATH")
    audit(r,role,receipt)
    base,_,checker=engines()
    if role=="baseline":
        # The original frozen runner remains addressable and receives its own registered code.
        sys.path.insert(0,str(ORIGINAL_COMPACT))
        import adopted_original_bridge
        info=adopted_original_bridge.original_model()
        need(info["component"]==release["models"]["source_owners"][0],"BASELINE_MODEL_PIN")
        return dict(status="BASELINE_ORIGINAL_MODEL_LOADED",model=info,factor_math_invoked=False)
    b,_,rt,_=base.runtime(r)
    loaded=Path(rt[2].engine.finite.__file__)
    need(loaded==Path(release["models"]["c39"]["path"]) and pin(loaded)==release["models"]["c39"]
         and Path(b.__file__)==Path(release["models"]["batch"]["path"]),"NEW_MODEL_DID_NOT_LOAD")
    if role=="check-shadow":
        fixed=read(FIXTURE_MANIFEST)
        need(fixed["status"]=="CHECK_ONLY_SEALED_SHADOW" and fixed["keys"]==79632,"SHADOW_FIXTURE_SCOPE")
        for member in fixed["controls"]:
            match(member)
        req=r|dict(component_keys=79632, input_manifest_sha256=fixed["binding"]["input"],
                   target_sha256=fixed["binding"]["schedule"])
        full=read(OLD/"TARGETS.json")["targets"][str(NATIVE)]
        counts=cold_check(base,checker,req,FIXTURE,{NATIVE:full})
        need(counts["structure"]==dict(mode="full",checked=79632,expected=79632,differences=0),"ORIGINAL_CHECK_COUNT")
        if receipt is not None:
            write_checker_receipt(receipt,CHECK_TASK,FIXTURE,counts,fixture=True)
        return dict(status="ORIGINAL_COLD_CHECK_COMPLETED_ON_SEALED_V1_SHADOW",counts=counts,
                    loaded_component=release["models"]["c39"],new_production_output=False)
    return dict(status="CANDIDATE_MODEL_PREFLIGHT_PASSED",loaded_component=release["models"]["c39"],
                exact_dates=DATES,expected_keys=316*len(DATES),factor_math_invoked=False)


def candidate_sample(r,output):
    from pyarrow.parquet import ParquetFile
    planned=read(SLICE_EXPECTED)
    need(planned["target_sha256"]==r["target_sha256"] and planned["tolerance"]==r["original_tolerance"]
         and planned["request"]==pin(REQUEST),"CANDIDATE_SAMPLE_PROSPECTIVE_SCOPE")
    expected={tuple(row["key"]):row["value"] for row in planned["rows"]}
    need(set(expected)=={(date,f"SHARADAR:{NATIVE}","QLIB::STD","QLIB::STD") for date in DATES},"CANDIDATE_SAMPLE_GRID")
    folder=output/str(NATIVE)
    found=set()
    margins=dict(abs_tol=planned["tolerance"]["abs"],rel_tol=planned["tolerance"]["rel"])
    for pinref in read(folder/"READY.json")["blocks"]:
        commit=read(match(pinref))
        table=match(commit["tables"]["facts"])
        need(table.is_relative_to(folder),"CANDIDATE_FACTS_OUTSIDE_OUTPUT")
        cols=("period_id","security_id","source_id","component_id")
        for row in ParquetFile(table).read(columns=[*cols,"raw_tag","raw_bits","status"]).to_pylist():
            key=tuple(row[name] for name in cols)
            if key not in expected:
                continue
            need(key not in found and row["status"]=="FINITE" and row["raw_tag"]==2,"CANDIDATE_STD_NUMERICAL_KEY")
            actual,=unpack(">d",pack(">Q",row["raw_bits"]))
            need(math.isclose(actual,expected[key],**margins),"CANDIDATE_STD_FIXED_SAMPLE_DIFFERENCE "+repr(key))
            found.add(key)
    need(found==expected.keys(),"MISSING_CANDIDATE_STD_SAMPLE")
    return dict(mode="prespecified_sample",checked=len(found),expected=len(expected),differences=0)


def write_checker_receipt(path,task,output,counts,*,fixture=False):
    ready=pin(output/"READY.json")
    declared_scope=dict(stage="calculation_correctness_only",efficacy_authorized=False,family="PRICE265",version=VERSION,native=NATIVE)
    if fixture:
        declared_scope["kind"]="fixed_reference"
    else:
        declared_scope["days"]=DATES
    comparison=dict(mode="tolerance",passed=True,abs=1e-12,rel=1e-12)
    if fixture:
        comparison["kind"]="artifact identity, scope and accepted comparison evidence"
    observed=dict(versions={"release":pin(RELEASE)["sha256"],"candidate":VERSION},pins=[ready],
                  counts=dict(structure=counts["structure"]["checked"],original_numeric=counts["numeric"]["checked"]) if fixture else counts)
    write(path,dict(schema_version=1,task_id=task,task_identity=os.environ["PIPELINE_TASK_IDENTITY"],
         status="passed",complete=True,scope=declared_scope,observed=observed,comparison=comparison,
         limitations=["The original 2010/03 frozen numerical subset for 192707 was empty.",
             "Fresh candidate slice comparisons cover only four preregistered STD values." if not fixture else
             "This checks the existing V1 shadow only. It does not claim a V2 calculation."],artifacts=[ready]))


def native(role,r,sha):
    authorization(sha,r)
    need(os.environ.get("PIPELINE_TASK_ID")==TASK and os.environ.get("PIPELINE_RUN_MODE")=="fresh",
         "ORIGINAL_SCHEDULER_TASK_OR_MODE")
    receipt=Path(os.environ.get("PIPELINE_RECEIPT",""))
    need(receipt.is_absolute() and receipt.resolve()==receipt and receipt.is_relative_to(STATE/"attempts"/TASK)
         and receipt.name=="receipt.json","ORIGINAL_WORKER_RECEIPT_PATH")
    marker=read(receipt.with_name("worker_launched.json"))
    from scheduler_import import process_identity
    group,_=process_identity(os.getpid())
    need(marker["pid"]==os.getppid()==group,"ORIGINAL_SUPERVISOR_IDENTITY")
    lease_from_marker(marker,GLOBAL_LOCK)
    audit(r,role,receipt)
    base,annual,checker=engines()
    appointments,targets=schedule()
    if role=="compute":
        result=annual.run(r,LIVE,appointments=appointments,targets=targets,stop_after=1 if len(DATES)>4 else None)
        need(result["complete"] and result["keys"]==316*len(DATES),"EXACT_COMPLETE_NATIVE_SLICE")
        print(result)
        return
    counts=cold_check(base,checker,r,LIVE,targets)
    need(counts["numeric"]==dict(mode="prespecified_sample",checked=0,expected=0,differences=0),"ORIGINAL_SAMPLE_AXIS")
    counts["numeric"]=candidate_sample(r,LIVE)
    write_checker_receipt(receipt,TASK,LIVE,counts)
    print(counts)


def main():
    role,path,sha,native_id,out,*extra=sys.argv[1:]
    r,release=request(Path(path),sha,native_id,Path(out))
    if role in ("preflight","baseline","check-shadow"):
        need(not extra,"NO_LIVE_AUTHORITY_FOR_PREFLIGHT")
        print(raw_bytes(preflight(role,r,release)).decode())
    elif role in ("compute","check"):
        need(len(extra)==1,"COORDINATOR_SLOT_SHA_REQUIRED")
        native(role,r,extra[0])
    else:
        raise ValueError("UNKNOWN_WORKER_ROLE")


if __name__=="__main__":
    try:
        main()
    except (ValueError,OSError,KeyError) as error:
        print("REJECTED",str(error),file=sys.stderr,flush=True)
        sys.exit(2)
