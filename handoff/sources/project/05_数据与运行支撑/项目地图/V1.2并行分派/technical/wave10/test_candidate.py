"""Exercise the real transaction and reporting renderer on a cloned private workspace."""
import copy
from pathlib import Path
import shutil
import sys

from acceptance import *
from transaction import EVENT,L,WORK,changes,plan_record,post,source
from rollup import REPORT_JSON,TODO,clone_render,make_patch,overlay

FIX=HERE/"fixtures/v1_shadow_with_mocked_controller_v2"
RUNTIME=FIX/"runtime"
MOD=FIX/"coordinator"


def copy_file(src,dest):
    with src.open("rb") as i,dest.open("xb") as o:
        shutil.copyfileobj(i,o)
    return pin(dest)


def clone_output(meta):
    original_shadow=WAVE9/"std5_versioned_candidate_v1/compact_shadow"
    root=read(original_shadow/"READY.json")
    owner=read(match(root["natives"][0]))
    folder=RUNTIME/"outputs/native_year/192707"
    folder.mkdir(parents=True)
    binding=meta["release"]["original_binding"] | dict(input=meta["request"]["input_manifest_sha256"])
    coordinate=copy_file(original_shadow/"192707/coordinate_window.parquet",folder/"coordinate_window.parquet")
    commits=[]
    for ref in owner["blocks"]:
        path=match(ref)
        directory=folder/path.parent.name
        directory.mkdir()
        before=read(path)
        tables={name:copy_file(match(value),directory/(name+".parquet")) for name,value in before["tables"].items()}
        commits.append(write(directory/"COMMIT.json",before|dict(window=coordinate,binding=binding,tables=tables)))
    frame=folder/"source_frame"
    frame.mkdir()
    source_frame=meta["release"]["frozen_frame"]
    copy_file(match(source_frame["data"]),frame/"window.parquet")
    copy_file(match(source_frame["boundary"]),frame/"BOUNDARY.json")
    write(frame/"window_manifest.json",read(match(source_frame["manifest"]))|
          {"binding":binding | dict(native=ID,end=meta["days"][-1])})
    native=write(folder/"READY.json",owner|dict(binding=binding,blocks=commits))
    write(folder.parent/"SCOPE.json",binding)
    return write(folder.parent/"READY.json",root|dict(binding=binding,natives=[native]))


def fixture_phases(lock):
    args=read(V3/"CONFIG.json")["tasks"][0]
    exits=[]
    for i,kind in enumerate(("compute","check")):
        path=RUNTIME/"state/attempts"/TASK/(kind+"-001")
        path.mkdir(parents=True)
        argv=args["command" if kind=="compute" else "check_command"]
        pid=100001+2*i
        token="REDACTED"+kind
        launch=dict(claim_token=token,pid=pid,pgid=pid,start_identity=token+"-start",
                    argv_sha256=sha256(encode(argv)+b"\n").hexdigest(),
                    production_lease=dict(fd=3,device=lock["device"],inode=lock["inode"]))
        child=launch|dict(adapter_pid=pid+1,adapter_start_identity=token+"-adapter")
        end=launch|dict(native_exit=0,adapter_pid=pid+1)
        proofs={name:write(path/(name+".json"),row) for name,row in
                zip(("worker_launched","adapter_launched","worker_completed"),(launch,child,end),strict=True)}
        exits.append(write(path/"exit.json",dict(phase=kind,mode="fresh",native_exit=0,supervisor_exit=0,reason=None,
                     reconciled_orphan=False,proofs=proofs,pid=pid+1,adapter_pid=pid+1,supervisor_pid=pid,supervisor_pgid=pid,
                     supervisor_start_identity=launch["start_identity"],claim_token=token,
                     adapter_start_identity=child["adapter_start_identity"])))
    return exits


def clone_bundle():
    MOD.mkdir(parents=True)
    meta=frozen()
    lock=LOCK.stat()
    identity=dict(path=str(LOCK),device=lock.st_dev,inode=lock.st_ino)
    ready=clone_output(meta)
    compute,check=fixture_phases(identity)
    receipt_dir=Path(check["path"]).parent
    # The earlier cold-check read back the same actual V1 shadow, but these lifecycle/lease markers are synthetic.
    test_check=read(match(read(V3/"preflight/CHECKER_RESULT.json")["receipt"]))
    test_check["task_id"]=TASK
    test_check["task_identity"]=read(V3/"preflight/original_plan/stdout")["tasks"][0]["identity"]
    test_check["artifacts"]=[ready]
    test_check["observed"]["pins"]=[ready]
    receipt=write(receipt_dir/"receipt.json",test_check)
    now="2026-12-08T06:00:00+00:00"
    slots=RUNTIME/"slots"
    slots.mkdir()
    authority=dict(issuer_chat=MOD_CHAT,task=TASK,version=CADENCE,lock=identity,
                   request=meta["refs"]["request"],expected=meta["refs"]["oracle"],release=meta["refs"]["release"],
                   scheduler_controls=[pin(V3/"CONFIG.json"),pin(V3/"POLICY.json")],
                   decision="RUN_PRICE265_STD5_V3_NATIVE_YEAR",package=pin(V3/"PACKAGE.json"),
                   output=str(V3/"outputs/native_year"),target_sha256=meta["request"]["target_sha256"])
    content=encode(authority)+b"\n"
    slot=write(slots/(sha256(content).hexdigest()+".json"),authority)
    launch=write(MOD/"LAUNCH.json",dict(pid=100000,coordinator_pid=99999,lock=identity,slot=slot,
                                   argv=[str(PY),"-B","-u",str(V3/"operate.py"),"run-authorized",slot["sha256"],"3"]))
    parent=write(MOD/"PARENT_WAIT.json",dict(pid=100000,exit_code=0,source="OWN_SUBPROCESS_WAIT",launch=launch,exited_at=now))
    release=write(MOD/"LOCK_RELEASE.json",identity|dict(native_parent_wait=parent,
                  method="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",acquired=True,closed=True,acquired_at=now,closed_at=now))
    invocation=RUNTIME/"invocations"/("a"*32)
    invocation.mkdir(parents=True)
    (invocation/"native.stdout").write_text("Synthetic original native supervisor lifecycle.\n")
    status=write(RUNTIME/"state/status.json",dict(counts=dict(total=1,passed=1),active_tasks=[]))
    write(invocation/"LAUNCH.json",dict(scheduler=99998,launcher=100000,slot=slot,lock=identity))
    wrapper=write(invocation/"WAIT.json",dict(pid=99998,exit=0,at=now,scheduler_state=status,output=pin(invocation/"native.stdout")))
    bundle=dict(issuer_chat=MOD_CHAT,security_year=SECKEY,version=CADENCE,evidence_kind="CLONED_TEST_ONLY",
                launch=launch,parent_wait=parent,lock_release=release,wrapper_wait=wrapper,
                compute_exit=compute,check_exit=check,check_receipt=receipt,ready=ready)
    return bundle,write(FIX/"INTAKE.json",bundle)


def testcase():
    bundle,ref=clone_bundle()
    def verify_file(reference):
        return verify(Path(reference["path"]),reference["sha256"],fixture=FIX)
    record=verify_file(ref)
    need(record["verified_output"]["keys"]==KEYS and record["direct_std_samples"]==252,"CLONED_REAL_ARITHMETIC_READBACK")
    verdicts=[]
    def reject(name, msg, test):
        try:
            test()
        except (ValueError,OSError) as e:
            need(msg in str(e),"WRONG_REFUSAL "+str(e))
            verdicts.append(dict(case=name,expected="refused",actual_exception=type(e).__name__,reason=str(e)))
        else:
            raise ValueError("EXPECTED_REFUSAL "+name)
    bad=FIX/"refusals"
    bad.mkdir()
    # Keep coordinator proofs in the same permitted path class, with exact changed SHAs.
    wait=read(match(bundle["parent_wait"]))
    bad_wait=write(MOD/"BAD_PARENT_WAIT.json",wait | dict(exit_code=2))
    v=write(bad/"NONZERO_PARENT.json",bundle|dict(parent_wait=bad_wait))
    reject("native_parent_nonzero","ORIGINAL_PARENT_WAIT_REQUIRED",lambda:verify_file(v))
    held=write(MOD/"STILL_HELD.json",read(match(bundle["lock_release"]))|dict(closed=False))
    v=write(bad/"NOT_RELEASED.json",bundle|dict(lock_release=held))
    reject("no_lock_release","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",lambda:verify_file(v))
    wrong_lock=write(MOD/"OTHER_INODE.json",read(match(bundle["lock_release"]))|
                     {"inode":read(match(bundle["lock_release"]))["inode"]+1})
    v=write(bad/"WRONG_LOCK.json",bundle|dict(lock_release=wrong_lock))
    reject("different_lock_inode","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",lambda:verify_file(v))
    nope=write(bad/"SHADOW_IS_NOT_LIVE.json",bundle|dict(ready=pin(WAVE9/"std5_versioned_candidate_v1/compact_shadow/READY.json")))
    reject("wrong_output_path","ORIGINAL_COMPARISON_RECEIPT_MISMATCH",lambda:verify_file(nope))
    reject("test_proof_never_live","LIVE_POSTRUN_INTAKE_REQUIRED",
           lambda:verify(Path(ref["path"]),ref["sha256"]))
    ready_path=Path(bundle["ready"]["path"])
    inner_path=Path(read(ready_path)["natives"][0]["path"])
    preserved=inner_path.read_bytes()
    original_ready=ready_path.read_bytes()
    report_path=Path(bundle["check_receipt"]["path"])
    original_report=report_path.read_bytes()
    thin=read(inner_path)
    inner_path.write_bytes(encode(thin | dict(blocks=thin["blocks"][:-1]))+b"\n")
    top=read(ready_path)
    ready_path.write_bytes(encode(top | dict(natives=[pin(inner_path)]))+b"\n")
    receipt=read(report_path)
    receipt["artifacts"]=receipt["observed"]["pins"]=[pin(ready_path)]
    report_path.write_bytes(encode(receipt)+b"\n")
    v=write(bad/"ONLY_62_COMMITS.json",bundle|dict(ready=pin(ready_path),check_receipt=pin(report_path)))
    reject("only_62_commits","FULL_63_ORDERED_BLOCKS",lambda:verify_file(v))
    inner_path.write_bytes(preserved)
    ready_path.write_bytes(original_ready)
    receipt=read(report_path)
    receipt["artifacts"]=receipt["observed"]["pins"]=[pin(ready_path)]
    receipt["observed"]["counts"]["numeric"]["checked"]=251
    report_path.write_bytes(encode(receipt)+b"\n")
    v=write(bad/"ONLY_251_STD.json",bundle|dict(check_receipt=pin(report_path)))
    reject("only_251_fixed_samples","ORIGINAL_FULL_YEAR_CHECK_AND_EXACT_CHANGES",lambda:verify_file(v))
    report_path.write_bytes(original_report)
    need(pin(ready_path)==bundle["ready"] and pin(report_path)==bundle["check_receipt"],"FIXTURE_PINS_RESTORED")
    original_snapshot=source.shared.snapshot(FORMAL)
    formal_files={n:pin(FORMAL/n) for n in L.NAMES}
    ctl=FIX/"formal_clone"; ctl.mkdir()
    for n in L.NAMES:
        with (ctl/n).open("xb") as out:
            out.write(original_snapshot["raw"][n])
    work=FIX/"private_journal"
    before=source.shared.snapshot(ctl)
    initial=plan_record(ctl,record)
    # Crash after the original events append and before progress replacement.
    def stop(name):
        if name==L.PROGRESS:
            raise ValueError("INJECTED_PRIVATE_WRITE_INTERRUPTION")
    reject("private_partial_journal","INJECTED_PRIVATE_WRITE_INTERRUPTION",
           lambda:post(ctl,work,record,before_replace=stop))
    need((work/"active.json").is_file(),"REAL_INTERRUPTED_JOURNAL")
    fixed=post(ctl,work,record)
    replay=post(ctl,work,record)
    need(initial["planned"]==fixed["recovered"]==[SECKEY] and fixed["added"]==replay["added"]==[],
         "ORIGINAL_CRASH_RECOVERY_AND_DUPLICATE_NOOP")
    after=source.shared.snapshot(ctl)
    events=[json.loads(line) for line in after["raw"][L.EVENTS].splitlines()]
    need(len([e for e in events if e.get("event")==EVENT and e["security_year"]==SECKEY])==1
         and before["raw"][L.INDEX]==after["raw"][L.INDEX] and initial["original_axis_unchanged"],
         "ORIGINAL_BUCKET_AXIS_AND_FISCAL_INDEX")
    reject("same_key_conflicting_evidence","CONFLICTING_NATIVE_YEAR_EDITION",
           lambda:post(ctl,work,record|dict(active_ready=record["legacy_ready"])))
    reject("duplicate_input","DUPLICATE_NATIVE_YEAR_INPUT",
           lambda:changes(ctl,after,[record,record]))
    reject("private_record_cannot_post_to_official","OFFICIAL_AND_TEST_IDENTITIES_MUST_NOT_MIX",
           lambda:post(FORMAL,WORK,record))
    before_rollup=read(REPORT_JSON)
    current=overlay(before_rollup,fixed["axis"])
    for k in ("calculation_complete","acceptance_passed","structure_and_contract_check_passed",
              "acceptance_with_numeric_samples","numeric_sample_total","structure_only_zero_numeric_samples"):
        need(current[k]==before_rollup[k],"LEGACY_STATS_CHANGED "+k)
    need(current["current_edition_structure_only"]["keys"]==before_rollup["structure_only_zero_numeric_samples"]["keys"]-KEYS
         and current["current_edition_with_passed_numeric_coverage"]["keys"]==before_rollup["acceptance_with_numeric_samples"]["keys"]+KEYS
         and overlay(current,fixed["axis"])==current,"EXACT_NATIVE_UPGRADE_OR_REPLAY")
    report=FIX/"report_clone"; report.mkdir()
    reports=clone_render(current,report)
    todo_before=TODO.read_text()
    todo_after=(report/TODO.name).read_text()
    def unaffected(text):
        pre,rest=text.split("<!-- TECH265_PROGRESS_BEGIN -->",1)
        post=rest.split("<!-- TECH265_PROGRESS_END -->",1)[1]
        return re.sub(r"^\| 技术265 \|[^\n]*","",pre,flags=re.M),post
    need(unaffected(todo_before)==unaffected(todo_after) and "新增独立 STD5 样本 252" in todo_after
         and "原版的三项 STD5 数值失败" in todo_after,"OTHER_TODO_AND_HISTORICAL_TRACE_PRESERVED")
    # Compare original source files byte-for-byte if the global moderator did not write in this interval.
    now={n:pin(FORMAL/n) for n in L.NAMES}
    return dict(status="CLONED_ACCEPTANCE_TX_AND_ORIGINAL_RENDERER_PASSED",actual_fixture=pin(FIX/"INTAKE.json"),
                verified=dict(keys=KEYS,commits=record["verified_output"]["blocks"],
                    std=record["direct_std_samples"],changes=record["raw_differences"],max_decimal_error=record["verified_output"]["max_decimal_error"]),
                refusal_cases=verdicts,ledger_private=dict(recovered=fixed["recovered"],replay_added=replay["added"],
                    structure_keys_delta=0,complete_bucket_year_keys_delta=0,fiscal_index_same=True,
                    original_events_suffix_count=1,files=[pin(ctl/n) for n in L.NAMES]),
                report=dict(outputs=reports,old=pin(REPORT_JSON),original_total_stays=current["acceptance_passed"],
                    effective_numeric=current["current_edition_with_passed_numeric_coverage"],
                    old_original_numeric=current["acceptance_with_numeric_samples"],
                    previous_zero=current["structure_only_zero_numeric_samples"],effective_zero=current["current_edition_structure_only"]),
                read_only_shared_ledger_observed_before=formal_files,read_only_shared_ledger_observed_after=now,
                fixture_controller_process_and_lease_fabricated=True,actual_v3_runtime_touched=False,
                original_reporter_patch=dict(upstream=pin(REPORTER),patch=pin(HERE/"TECH265_REPORTER_INTEGRATION.patch"),
                    transformed_sha256=sha256(__import__("rollup").reporter_revision(REPORTER.read_text()).encode()).hexdigest()))


if __name__=="__main__":
    print(encode(write(HERE/"TEST_RESULT_V2.json",testcase())).decode())
