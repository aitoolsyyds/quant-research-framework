"""Reproduce the old receipt-format failure and replay only the original readback."""
from collections import Counter
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
W17=MONTHLY/"wave17"
ORIGINAL=W17/"month_worker.py"
ROOT=HERE.parents[4]
PIPE=ROOT/"因子研究与量化选股/本地自动流水线_2026-12-03"
ANNUAL=PIPE/"month61_autonomous_v1/annual.py"
VALIDATE=PIPE/"validation/validate.py"
THIN=ROOT/("因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/"
           "A_MONTH61通用富缓存与空历史修复_v92/thinrunner.py")
SCOPE="month61.33.2013"
OWNER=MONTHLY/"wave16"/SCOPE
OUT=OWNER/"runs"/SCOPE
ATTEMPTS=OWNER/"native_state/attempts"/SCOPE
CONTROLLER=W17/"controller_runs/controller_20261208_1316"
PAYLOAD_SUFFIXES={".csv",".parquet",".zip",".gz",".arrow",".feather",".sqlite",".sqlite3",".db",".zst",".npz"}

sys.path.insert(0,str(W17))
from pair_parent import PY, REAL_LOCK, checked, need, pin, read, seal


def module(label,path):
    spec=importlib.util.spec_from_file_location(label,path)
    content=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(content)
    return content


def timestamp(stamp):
    return datetime.fromtimestamp(stamp,ZoneInfo("Australia/Melbourne")).isoformat(timespec="microseconds")


def chronology(path):
    st=path.stat()
    return {"ref":pin(path),"inode":st.st_ino,"mtime_ns":st.st_mtime_ns,
            "modified":timestamp(st.st_mtime),"created":timestamp(st.st_birthtime),
            "metadata_change":timestamp(st.st_ctime)}


def installs_boundary(exact_payloads):
    def audit(event,args):
        if event!="open" or isinstance(args[0],int):
            return
        name,mode,flags=args
        p=Path(os.fsdecode(name)).resolve()
        if flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
            need(p.is_relative_to(HERE) or p==Path("/dev/null"),"READBACK_WRITE_OUTSIDE_WAVE18 "+str(p))
        need(p!=REAL_LOCK,"READBACK_PRODUCTION_LOCK_FORBIDDEN")
        if p.suffix.lower() in PAYLOAD_SUFFIXES and p.is_relative_to(ROOT):
            need(p in exact_payloads or p.is_relative_to(OUT),"READBACK_OUTSIDE_EXACT_PAYLOAD_SCOPE "+str(p))
    sys.addaudithook(audit)


def rejection(call,expected):
    try:
        call()
    except ValueError as error:
        need(expected in str(error),f"WRONG_REFUSAL_KIND {error}")
        return str(error)
    raise RuntimeError("Expected fail-closed rejection for "+expected)


def same_shape(original, candidate):
    common=module("_fixed_native_receipt_helper",VALIDATE)
    home=HERE/"shape_fixture"
    home.mkdir()
    file=home/"RESULT_READY.json"
    seal(file,{"status":"SYNTHETIC_EXACT_SHAPE_ONLY","committed":True})
    stable=pin(file)
    artifact=common.artifact(stable)
    need(set(stable)=={"path","sha256","bytes"} and set(artifact)=={"path","sha256"},
         "ORIGINAL_WIRE_SHAPES_CHANGED")
    prior=rejection(lambda: original.checked(artifact),"PIN_DRIFT")
    need(candidate.checked_artifact(artifact)==candidate.checked_artifact(stable)==original.checked(stable)==file,
         "VALID_ARTIFACT_FORMS_MUST_AGREE")
    bad_sha=rejection(lambda:candidate.checked_artifact(artifact|{"sha256":"0"*64}),"MONTHLY_ARTIFACT_SHA256_DRIFT")
    bad_size=rejection(lambda:candidate.checked_artifact(stable|{"bytes":stable["bytes"]+1}),"MONTHLY_ARTIFACT_SIZE_DRIFT")
    raw_pin_still_strict=rejection(lambda:candidate.checked(artifact),"PIN_DRIFT")
    shape=rejection(lambda:candidate.checked_artifact({"path":str(file)}),"MONTHLY_ARTIFACT_REF_SHAPE")
    alias=home/"alias.json"
    alias.symlink_to(file)
    path_guard=rejection(lambda:candidate.checked_artifact(artifact|{"path":str(alias)}),"UNBOUND_PATH")
    return seal(HERE/"SAME_SHAPE_REGRESSION.json",{
        "status":"PASS_NARROW_NATIVE_RECEIPT_ADAPTER","fixture":stable,"original_artifact":artifact,
        "original_refusal":prior,"full_and_short_forms_accepted":True,
        "sha_mismatch_refused":bad_sha,"supplied_length_mismatch_refused":bad_size,
        "truncated_reference_refused":shape,"noncanonical_alias_refused":path_guard,
        "observed_pins_unchanged_strict":raw_pin_still_strict,"production_started":False})


def verify_dependencies(control, node, readset):
    seen={}
    code=node["code_pins"]
    groups={"prepared_cache":readset["prepared_payloads"],"original_B":readset["B_payloads"],
            "public_reference":readset["public_references"],"task_inputs":node["task"]["inputs"],
            "original_formula_or_validator":code,
            "isolated_binding":[x for x in node["isolated_binding"].values() if isinstance(x,dict) and "path" in x],
            "control":[control["node"],control["year_readset"],readset["frozen_B_expected"],
                       readset["A97_scope"],readset["prepared_input_manifest"]]}
    for group,refs in groups.items():
        for ref in refs:
            path=Path(ref["path"])
            if path in seen:
                need(seen[path]==ref,"CONFLICTING_FROZEN_REFERENCE "+str(path))
            else:
                if path==PY:
                    need(pin(path,executable=True)==ref,"FROZEN_PYTHON_PIN_DRIFT")
                else:
                    checked(ref)
                seen[path]=ref
    return {"group_counts":{n:len(r) for n,r in groups.items()},"unique_file_count":len(seen),
            "actual_sha256_verified":[seen[p] for p in sorted(seen)],"raw_market_archive_opened":False,
            "prepared_cache_decoded_or_recalculated":False,"prepared_frame_count":len(readset["prepared_frames"])}


def replay(worker, source, node_ref, readset_ref, save_path, failure=False):
    sys.path.insert(0,str(MONTHLY/"wave2"))
    from finalize import exit_readback

    def save(path,body):
        need(path==save_path,"READBACK_DESTINATION_CHANGED")
        need(not failure,"OLD_VERIFIER_MUST_NOT_REACH_SAVE")
        seal(path,body)

    env={"doc":read,"pin":pin,"checked":checked,"need":need,"save":save,"note":lambda *args,**kwargs:None,
         "exit_readback":exit_readback,"RUN":save_path.parent,"OUT":OUT,"NODE":Path(node_ref["path"]),
         "READSET":Path(readset_ref["path"]),"ATTEMPTS":ATTEMPTS,"SCOPE":SCOPE,"YEAR":2013,"BUCKET":33}
    worker.retained_verifier(source,env)["verify"]()


def pin_parts(verified, readset, ready):
    seen={}
    evidence={}
    keys=0
    by_table=Counter()
    names={"atoms","derived","dictionaries","facts","graphs","paths","states"}
    for part,ref in verified["parts"].items():
        path=checked(ref)
        item=read(path)
        expected=readset["expected_parts"][part]
        need(path.is_relative_to(OUT) and item["part"]==part and item["keys"]==expected["keys"]
             and item["key_sha256"]==expected["sha256"] and item["complete_wire_match"]
             and set(item["files"])==names,"MONTHLY_COMMITTED_PART_SHAPE")
        keys+=item["keys"]
        by_table.update(item["files"].keys())
        for file in (*item["files"].values(),*item["coordinate_pins"]):
            f=Path(file["path"])
            need(f.is_relative_to(OUT),"MONTHLY_OUTPUT_PIN_OUTSIDE_OWNER")
            if f in seen:
                need(seen[f]==file,"MONTHLY_OUTPUT_PIN_CONFLICT")
            else:
                checked(file)
                seen[f]=file
        evidence[part]=ref
    need(len(evidence)==18 and set(evidence)==set(readset["expected_parts"])
         and set(p["path"] for p in ready["commits"])==set(p["path"] for p in evidence.values()) and keys==31598
         and sum(by_table.values())==126,"MONTHLY_FULL_STRUCTURE_READBACK")
    return {"part_commits":evidence,"structure_keys":keys,"partition_count":len(evidence),"by_table":dict(by_table),
            "verified_part_tables":sum(by_table.values()),"unique_produced_body_refs":len(seen),
            "coordinate_payload_refs":len(seen)-sum(by_table.values())}


def main():
    meta=read(MONTHLY/"wave16/MONTHLY_CONTROL.json")
    need(meta["scope"]==SCOPE and Path(meta["owner"])==OWNER,"EXACT_2013_OWNER_REQUIRED")
    node=read(checked(meta["node"]))
    readset=read(checked(meta["year_readset"]))
    installs_boundary({Path(r["path"]) for r in readset["prepared_payloads"]+readset["B_payloads"]+readset["public_references"]})
    release=read(W17/"RELEASE.json")
    need(checked(release["source"]["month_worker"])==ORIGINAL,"ORIGINAL_WORKER_DRIFT")
    verifier=checked(release["source"]["frozen_month_verify"])
    old=module("_original_month_wrapper",ORIGINAL)
    candidate=module("_isolated_month_wrapper",HERE/"candidate/month_worker.py")
    evidence_root=HERE/"recovery"
    evidence_root.mkdir()
    failed_dir=HERE/"negative_real_replay"
    failed_dir.mkdir()
    product=OUT/"producer_attempts/001/RESULT_READY.json"
    A=ATTEMPTS/"compute-001/exit.json"
    B=ATTEMPTS/"check-001/exit.json"
    receipt=ATTEMPTS/"check-001/receipt.json"
    observation=ATTEMPTS/"check-001/independent_comparison/result.json"
    outer=CONTROLLER/"month.exit.json"
    originals=[product,A,B,receipt,observation,outer,CONTROLLER/"month.stderr",CONTROLLER/"RESULT.json",
               checked(meta["node"]),checked(meta["year_readset"])]
    stamps={str(p):chronology(p) for p in originals}

    b=read(receipt)
    product_ref=pin(product)
    ready=read(product)
    p=read(A)
    q=read(B)
    outer_exit=read(outer)
    b_result=read(observation)
    need(p["native_exit"]==p["supervisor_exit"]==q["native_exit"]==q["supervisor_exit"]==0
         and p["adapter_pid"]==ready["input_io"]["pid"] and b_result["pid"]==q["adapter_pid"]
         and b["task_identity"]==node["identity"]==ready["task_identity"]==meta["native_task_identity"]
         and outer_exit["native_exit"]==1 and outer_exit["source"]=="OWN_SUBPROCESS_WAIT",
         "EXPECTED_REAL_EXIT_AND_WRITER_LINEAGE")
    canonical,=[item for item in b["observed"]["pins"] if item["path"]==str(product)]
    short,=[item for item in b["artifacts"] if item["path"]==str(product)]
    need(canonical==product_ref and short=={k:v for k,v in product_ref.items() if k!="bytes"}
         and b_result["raw_market_opens"]==b_result["A73_quote_payload_opens"]==b_result["not_released_results_opened"]==0,
         "REAL_RECEIPT_OR_BODY_SCOPE_CHANGED")
    failed=rejection(lambda:replay(old,verifier,meta["node"],meta["year_readset"],failed_dir/"VERIFIED.json",True),
                     "PIN_DRIFT "+str(product))
    need(not (failed_dir/"VERIFIED.json").exists(),"OLD_REAL_REPLAY_UNEXPECTED_WRITE")
    test=same_shape(old,candidate)
    refs=verify_dependencies(meta,node,readset)
    fixed_path=evidence_root/"VERIFIED.json"
    replay(candidate,verifier,meta["node"],meta["year_readset"],fixed_path)
    # Rerunning reads the already isolated evidence and does not overwrite it.
    first=pin(fixed_path)
    replay(candidate,verifier,meta["node"],meta["year_readset"],fixed_path)
    need(pin(fixed_path)==first,"RECOVERY_EVIDENCE_CHANGED_DURING_REPLAY")
    verified=read(fixed_path)
    structural=pin_parts(verified,readset,ready)
    check_summary=verified["B_summary"]
    need(check_summary==b_result["years"]["2013"] and check_summary["sample_keys"]==1464
         and check_summary["sample_states"]=={"FINITE":1093,"HELD":24,"SOURCE_NULL":347}
         and check_summary["differences"]=={"structure":0,"sample":0},"EXACT_MONTHLY_B_RESULT")
    record={"scope":SCOPE,"formal_keys":structural["structure_keys"],"independent_samples":check_summary["sample_keys"],
            "acceptance":verified["B_receipt"],"inventory":read(checked(node["execution_scope"]))["inventory"],
            "receipt":verified["B_receipt"],"native":{
                 stage:{"exit":verified[key]["receipt"],"pid":verified[key]["adapter_pid"],
                        "wall_seconds":verified[key]["seconds"]}
                 for stage,key in (("compute","native_compute"),("check","native_B"))},
            "full_key_sha256":verified["full_key_sha256"],"sample_key_sha256":verified["sample_key_sha256"],
            "all_keys_independent_arithmetic":False,"effects":False}
    checked(record["inventory"])
    candidate_ref=seal(evidence_root/"CANDIDATE_B_RECORD.json",record)
    need({str(p):chronology(p) for p in originals}==stamps,"ORIGINAL_EVIDENCE_MOVED_DURING_READBACK")
    report=seal(HERE/"READBACK_EVIDENCE.json",{
        "status":"PASS_NATIVE_ARTIFACT_READBACK_ONLY","scope":SCOPE,"timestamp_zone":"Australia/Melbourne",
        "diagnosis":{"actual_ready":product_ref,"B_observed_pin":canonical,"B_artifact_without_size":short,
                     "content_hashes_equal":True,"file_length_equal_when_supplied":True,"old_wrapper_reproduced_error":failed,
                     "B_observed_pin_count":len(b["observed"]["pins"]),"B_artifact_count":len(b["artifacts"]),
                     "B_artifacts_without_length":sum("bytes" not in item for item in b["artifacts"]),
                     "producer_pid":p["adapter_pid"],"B_reader_pid":q["adapter_pid"],
                     "producer_completion":stamps[str(A)],"B_receipt_publication":stamps[str(receipt)],
                     "ready_publication":stamps[str(product)],"outer_failure":stamps[str(outer)],
                     "source":{"producer":pin(ANNUAL),"non_replacing_publisher":pin(THIN),
                               "original_artifact_serializer":pin(VALIDATE)},
                     "first_observed_bytes_changed":False},
        "first_and_second_recovery_readbacks_match":True,"original_evidence_unchanged":True,
        "original_outer_exit":outer_exit["native_exit"],"compute_native_exit":p["native_exit"],"B_native_exit":q["native_exit"],
        "frozen_bindings":refs,"structural_output":structural,"B_summary":check_summary,
        "recovered_verification":first,"B_candidate_record_pending_central_acceptance":candidate_ref,
        "same_shape_regression":test,"shared_recompute_lock_opened":False,"compute_or_B_rerun":False,
        "formal_write":False,"original_files_written":False,
    })
    print(json.dumps(report,ensure_ascii=False))


if __name__=="__main__":
    main()
