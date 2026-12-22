"""Post-run PRICE265 evidence reader. No state changes or shared-lock operations."""
from datetime import datetime
from decimal import Decimal, localcontext
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
from struct import pack, unpack

HERE=Path(__file__).resolve().parent
TECH=HERE.parent
ROOT=TECH.parents[3]
FACTOR=ROOT/"因子研究与量化选股"
WAVE9=TECH/"wave9"
V3=WAVE9/"std5_full_year_candidate_v3"
OLD=WAVE9/"2010_03_192707"
LEGACY=OLD/"runs/192707"
FORMAL=FACTOR/"中控/新中控接手_2026-12-01"
REPORTER=FACTOR/"技术265进度统计/统计技术265进度.py"
LOCK=TECH.parent/"v12-heavy.lock"
PY=ROOT/".venv-qlib/bin/python"
MOD_CHAT="REF_REDACTED"
SCOPE="tech265.03.2010"
SECKEY="SHARADAR:192707/2010"
ID=192707
TASK="price265_std5_v3_2010_03_192707"
CADENCE="PRICE265_STD5_CONSTANT_WINDOW_NATIVE_YEAR_CANDIDATE_V3"
KEYS=79632
AXIS="PRICE265_security_year_acceptance_v1"
BUCKET_AXIS="PRICE265_formal_axis_current"
ORACLE=V3/"STD_EXPECTED.json"
OLD_ISSUE=WAVE9/"independent_receipt/RESULT.json"
TOL=dict(abs=1e-12,rel=1e-12)
COLS=("period_id","security_id","source_id","component_id")
TABLES={"clock","contract","envelope","evidence_refs","facts","path_refs","shared"}


def need(ok, label):
    if not ok:
        raise ValueError(label)


def encode(data):
    return json.dumps(data,ensure_ascii=False,separators=(",",":"),sort_keys=True,allow_nan=False).encode()


def digest(data):
    return sha256(encode(data)).hexdigest()


def pin(path):
    with path.open("rb") as f:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(f,"sha256").hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def match(ref, path=None):
    claimed=Path(ref["path"])
    need((path is None or claimed==path) and claimed.resolve(strict=True)==claimed
         and pin(claimed)==ref,"EXACT_PIN_OR_PATH "+str(claimed))
    return claimed


def write(path,data):
    with path.open("xb") as f:
        f.write(encode(data)+b"\n")
    return pin(path)


def t(value):
    date=datetime.fromisoformat(value)
    need(date.tzinfo is not None,"TIMEZONE_REQUIRED")
    return date


def frozen():
    target=OLD/"TARGETS.json"
    year=FACTOR/"Goal接手推进_2026-12-03/technical_full_history_scope_v1/2010.json"
    full_scope=year.with_name("BUCKET_YEAR_SCOPE.json")
    job,=(r for r in read(year)["jobs"] if r["native"]==ID)
    department,=(r for r in read(full_scope)["rows"] if r["scope_id"]==SCOPE)
    days=read(target)["targets"][str(ID)]
    req=read(V3/"REQUEST.json")
    rel=read(match(req["release"],V3/"RELEASE.json"))
    expectation=read(ORACLE)
    baseline=rel["original_ready"]
    expected={tuple(row["key"]):Decimal(row["decimal"]) for row in expectation["rows"]}
    need(len(days)==252 and days==sorted(set(days)) and ID%64==3 and job["observations"]==252
         and job["component_keys"]==KEYS and digest(days)==job["observation_dates_sha256"]
         and req["target_sha256"]==digest({str(ID):days}) and expectation["request"]==pin(V3/"REQUEST.json")
         and req["component_keys"]==KEYS and req["original_tolerance"]==expectation["tolerance"]==TOL
         and expected.keys()=={(d,"SHARADAR:192707","QLIB::STD","QLIB::STD") for d in days}
         and rel["version"]==CADENCE and rel["keys"]==KEYS and rel["blocks"]==63,"FROZEN_CANONICAL_SECURITY_YEAR")
    old_issue=read(OLD_ISSUE)
    diagnostics=read(match(rel["original_failure"],WAVE9/"independent_receipt/arithmetic/ROLLING_VERIFICATION.json"))
    need(old_issue["status"]=="ISSUES" and old_issue["native"]==ID and old_issue["scope_id"]==SCOPE and
         diagnostics["mismatch_count"]==len(rel["expected_numeric_changes"])==3,"RETAIN_ORIGINAL_STD_FAILURE")
    return dict(job=job,days=days,request=req,release=rel,baseline=baseline,expected=expected,
                refs=dict(year=pin(year),targets=pin(target),full_scope=pin(full_scope),request=pin(V3/"REQUEST.json"),
                          release=req["release"],oracle=pin(ORACLE),historical_issue=pin(OLD_ISSUE),
                          historical_arithmetic=rel["original_failure"]),bucket=department)


def exit_proof(ref, phase, runtime, lock, task):
    path=Path(ref["path"])
    base=runtime/"state/attempts"/TASK
    need(path.parent.parent==base and re.fullmatch(phase+r"-[0-9]{3,}",path.parent.name) and path.name=="exit.json",
         "EXACT_ATTEMPT_PATH")
    row=read(match(ref,path))
    need(row["phase"]==phase and row["mode"] in ("fresh","checkpoint") and row["native_exit"]==row["supervisor_exit"]==0
         and row["reason"] is None and row["reconciled_orphan"] is False,"ORIGINAL_PHASE_NOT_PASSED "+phase)
    names=("worker_launched","adapter_launched","worker_completed")
    proof={k:read(match(row["proofs"][k],path.with_name(k+".json"))) for k in names}
    start=proof["worker_launched"]
    argv=task["command" if phase=="compute" else "check_command"]
    need(start["argv_sha256"]==sha256(encode(argv)+b"\n").hexdigest(),"REGISTERED_PHASE_ARGV "+phase)
    child=proof["adapter_launched"]
    end=proof["worker_completed"]
    need(child["adapter_pid"]==end["adapter_pid"]==row["pid"]==row["adapter_pid"]
         and row["supervisor_pid"]==row["supervisor_pgid"]==start["pid"]==start["pgid"]
         and child["adapter_start_identity"]==row["adapter_start_identity"]
         and start["start_identity"]==row["supervisor_start_identity"]
         and start["claim_token"]==row["claim_token"] and end["native_exit"]==0
         and all(proof[k][field]==start[field] for k in names[1:] for field in start)
         and {k:start["production_lease"][k] for k in ("device","inode")}=={k:lock[k] for k in ("device","inode")},
         "ORIGINAL_PHASE_IDENTITY_OR_LEASE "+phase)
    return path,row


def controller_wait(bundle, moderator, launch, lock):
    wait_ref = bundle["parent_wait"]
    release_ref = bundle["lock_release"]
    parent = read(match(wait_ref))
    released = read(match(release_ref))
    need(type(parent["pid"]) is int and parent["pid"] > 1 and parent["pid"] == launch["pid"],
         "ORIGINAL_PARENT_WAIT_PID")
    if parent["source"] == "ACTUAL_PARENT_WAIT":
        need(Path(bundle["launch"]["path"]) == moderator / "LAUNCH.json"
             and Path(wait_ref["path"]) == moderator / "WAIT.json"
             and Path(release_ref["path"]) == moderator / "RELEASE.json",
             "ACTUAL_WATCHER_RECEIPT_PATHS")
        need(type(parent["native_exit"]) is int and parent["native_exit"] == 0,
             "ORIGINAL_PARENT_WAIT_REQUIRED")
        departed = t(parent["at"])
        need(released["native_wait"] == wait_ref and released["lock"] == lock
             and released["same_inode_reacquired_and_closed"] is True
             and departed <= t(released["at"]), "ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED")
        log = match(parent["log"], moderator / "native.stdout")
        lines = log.read_bytes().splitlines()
        need(bool(lines) and json.loads(lines[-1]) == bundle["wrapper_wait"], "WRAPPER_WAIT_NOT_ATTESTED_BY_PARENT_LOG")
        return departed

    need(parent["source"] == "OWN_SUBPROCESS_WAIT" and type(parent["exit_code"]) is int
         and parent["exit_code"] == 0 and parent["launch"] == bundle["launch"], "ORIGINAL_PARENT_WAIT_REQUIRED")
    departed = t(parent["exited_at"])
    need(all(released[k] == v for k, v in lock.items()) and released["native_parent_wait"] == wait_ref
         and released["method"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and released["acquired"] is True and released["closed"] is True
         and departed <= t(released["acquired_at"]) <= t(released["closed_at"]),
         "ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED")
    return departed


def custody(bundle,runtime,moderator,meta):
    for k in ("launch","parent_wait","lock_release"):
        path=Path(bundle[k]["path"])
        need(path.parent==moderator and path.suffix==".json","EXACT_COORDINATOR_EVIDENCE_DIRECTORY")
    launch=read(match(bundle["launch"]))
    lock=launch["lock"]
    need(launch["pid"]!=launch["coordinator_pid"],"NATIVE_AND_CONTROLLER_PID_MUST_DIFFER")
    live_lock=LOCK.stat()
    need(lock==dict(path=str(LOCK),device=live_lock.st_dev,inode=live_lock.st_ino),"EXACT_PRODUCTION_LOCK_OBJECT")
    slot=Path(launch["slot"]["path"])
    need(slot.parent==runtime/"slots" and slot.name==launch["slot"]["sha256"]+".json","EXACT_FROZEN_SLOT_PATH")
    authority=read(match(launch["slot"]))
    config=pin(V3/"CONFIG.json"); policy=pin(V3/"POLICY.json")
    task,=read(match(config))["tasks"]
    pre=V3/"preflight/original_plan/RESULT.json"
    prior_plan=read(pre)
    frozen_plan,=read(match(prior_plan["stdout"],pre.with_name("stdout")))["tasks"]
    need(prior_plan["exit"]==0 and frozen_plan["id"]==TASK and frozen_plan["resume_policy"]=="checkpoint",
         "ORIGINAL_REGISTERED_PLAN_IDENTITY")
    need(authority["scheduler_controls"]==[config,policy] and authority["expected"]==meta["refs"]["oracle"]
         and authority["release"]==meta["refs"]["release"],"EXACT_SCHEDULER_RELEASE_CONTROLS")
    need(authority["issuer_chat"]==MOD_CHAT and authority["task"]==TASK and authority["version"]==CADENCE
         and authority["decision"]=="RUN_PRICE265_STD5_V3_NATIVE_YEAR"
         and authority["package"]==pin(V3/"PACKAGE.json") and authority["output"]==str(V3/"outputs/native_year")
         and authority["target_sha256"]==meta["request"]["target_sha256"]
         and authority["lock"]==lock and authority["request"]==meta["refs"]["request"]
         and launch["argv"][-3:-1]==["run-authorized",launch["slot"]["sha256"]],"ORIGINAL_LAUNCH_AND_SLOT")
    parent_exit=controller_wait(bundle,moderator,launch,lock)
    path=Path(bundle["wrapper_wait"]["path"])
    need(path.parent.parent==runtime/"invocations" and re.fullmatch(r"[a-f0-9]{32}",path.parent.name)
         and path.name=="WAIT.json","EXACT_NATIVE_WRAPPER_WAIT")
    waited=read(match(bundle["wrapper_wait"]))
    launched=read(path.with_name("LAUNCH.json"))
    need(launch["argv"][:4]==[str(PY),"-B","-u",str(V3/"operate.py")],"ORIGINAL_OUTER_LAUNCH_ARGV")
    need(type(waited["exit"]) is int and waited["exit"]==0 and t(waited["at"])<=parent_exit and waited["pid"]==launched["scheduler"]
         and launched["launcher"]==launch["pid"] and launched["lock"]==lock and launched["slot"]==launch["slot"],
         "NATIVE_WRAPPER_WAIT_DRIFT")
    match(waited["output"],path.with_name("native.stdout"))
    status=read(match(waited["scheduler_state"],runtime/"state/status.json"))
    need(status["counts"]["total"]==status["counts"]["passed"]==1 and not status["active_tasks"],
         "ORIGINAL_SCHEDULER_NOT_SETTLED")
    _,compute=exit_proof(bundle["compute_exit"],"compute",runtime,lock,task)
    check_path,checked=exit_proof(bundle["check_exit"],"check",runtime,lock,task)
    need(compute["adapter_pid"]!=checked["adapter_pid"],"COMPUTE_AND_CHECK_SAME_PID")
    receipt=read(match(bundle["check_receipt"],check_path.with_name("receipt.json")))
    scope=receipt["scope"]
    need(receipt["task_id"]==TASK and receipt["task_identity"]==frozen_plan["identity"] and receipt["status"]=="passed" and receipt["complete"] is True
         and scope["native"]==ID and scope["version"]==CADENCE and scope["efficacy_authorized"] is False
         and receipt["comparison"]==dict(mode="tolerance",passed=True,**TOL)
         and receipt["observed"]["versions"]["release"]==meta["refs"]["release"]["sha256"]
         and receipt["artifacts"]==[bundle["ready"]] and receipt["observed"]["pins"]==[bundle["ready"]],
         "ORIGINAL_COMPARISON_RECEIPT_MISMATCH")
    expect_counts=dict(structure=dict(mode="full",checked=KEYS,expected=KEYS,differences=0),
                       numeric=dict(mode="prespecified_sample",checked=252,expected=252,differences=0))
    need(receipt["observed"]["counts"]==expect_counts
         and receipt["observed"]["decoded_business_comparison"]["non_raw_fields_equal"]==KEYS
         and receipt["observed"]["decoded_business_comparison"]["exact_raw_changes"]==meta["release"]["expected_numeric_changes"],
         "ORIGINAL_FULL_YEAR_CHECK_AND_EXACT_CHANGES")
    return dict(scheduler=waited["pid"],parent=launch["pid"],adapters=[compute["adapter_pid"],checked["adapter_pid"]],
                lock=lock,lock_release=bundle["lock_release"],counts=expect_counts)


def facts(path):
    from pyarrow.parquet import ParquetFile
    values={}
    fields=[*COLS,"status","raw_tag","raw_bits","raw_integer"]
    for row in ParquetFile(path).read(columns=fields,use_threads=False).to_pylist():
        key=tuple(row[name] for name in COLS)
        need(key not in values,"DUPLICATE_FACT_KEY")
        values[key]=tuple(row[name] for name in fields[4:])
    return values


def output_proof(ready, output, meta):
    req,rel,days,expected=(meta[k] for k in ("request","release","days","expected"))
    binding=rel["original_binding"] | dict(input=req["input_manifest_sha256"])
    root=read(match(ready,output/"READY.json"))
    sub=output/"192707"
    need(root["binding"]==read(output/"SCOPE.json")==binding and root["keys"]==KEYS and root["effects"] is False
         and len(root["natives"])==1,"FULL_YEAR_NATIVE_READY")
    inner=read(match(root["natives"][0],sub/"READY.json"))
    old=read(match(rel["original_native_ready"],LEGACY/"192707/READY.json"))
    need(len(inner["blocks"])==len(old["blocks"])==63 and {p.name for p in sub.glob("block_*")}
         =={f"block_{i:03}" for i in range(0,252,4)} and inner["keys"]==KEYS and inner["binding"]==binding
         and root["states"]==inner["states"]==old["states"],"FULL_63_ORDERED_BLOCKS")
    frame=sub/"source_frame"
    sealed=rel["frozen_frame"]
    need(pin(frame/"window.parquet")==sealed["data"]|dict(path=str(frame/"window.parquet"))
         and read(frame/"BOUNDARY.json")==read(match(sealed["boundary"])),"UNCHANGED_APPROVED_SOURCE_FRAME")
    source=read(frame/"window_manifest.json")
    need(source==read(match(sealed["manifest"]))|dict(binding=binding|dict(native=ID,end=days[-1])),
         "ADOPTED_WINDOW_MANIFEST")
    coords=pin(sub/"coordinate_window.parquet")
    need(coords["sha256"]==pin(LEGACY/"192707/coordinate_window.parquet")["sha256"],"UNCHANGED_SOURCE_LOCATORS")
    all_keys,checked,deltas=set(),set(),{}
    max_error=Decimal(0)
    with localcontext() as context:
        context.prec=70
        tolerance=Decimal("1e-12")
        for offset,new,previous in zip(range(248,-1,-4),inner["blocks"],old["blocks"],strict=True):
            name=f"block_{offset:03}"
            block=sub/name
            current=read(match(new,block/"COMMIT.json"))
            legacy_dir=LEGACY/"192707"/name
            prior=read(match(previous,legacy_dir/"COMMIT.json"))
            need(current["binding"]==binding and current["native"]==ID and current["keys"]==1264
                 and current["dates"]==days[offset:offset+4] and current["window"]==coords
                 and current["states"]==prior["states"] and set(current["tables"])==TABLES,"EXACT_COMPACT_COMMIT")
            paths={k:match(ref,block/(k+".parquet")) for k,ref in current["tables"].items()}
            old_facts=match(prior["tables"]["facts"],legacy_dir/"facts.parquet")
            values=facts(paths["facts"])
            original=facts(old_facts)
            need(values.keys()==original.keys() and all_keys.isdisjoint(values) and len(values)==1264
                 and {k[0] for k in values}==set(current["dates"]) and all(k[1]=="SHARADAR:192707" for k in values),
                 "FULL_DISJOINT_FACT_KEY_RANGE")
            all_keys.update(values)
            for key,value in values.items():
                previous_value=original[key]
                need(value[:2]==previous_value[:2],"STATE_OR_RAW_TYPE_DRIFT")
                if key in expected:
                    need(value[0]=="FINITE" and value[1]==2,"STD_SAMPLE_MUST_BE_FINITE")
                    actual=Decimal.from_float(unpack(">d",pack(">Q",value[2]))[0])
                    error=abs(actual-expected[key])
                    need(error<=tolerance+tolerance*abs(expected[key]),"STD_SAMPLE_OUTSIDE_TOLERANCE")
                    max_error=max(max_error,error)
                    checked.add(key)
                if value!=previous_value:
                    need(key in expected and key[0] in rel["expected_numeric_changes"],"UNAPPROVED_RAW_CHANGE")
                    deltas[key[0]]=dict(old=unpack(">d",pack(">Q",previous_value[2]))[0],
                                        new=unpack(">d",pack(">Q",value[2]))[0])
    need(len(all_keys)==KEYS and len(checked)==252 and deltas==rel["expected_numeric_changes"],
         "EXACT_FRESH_KEYS_DIRECT_STD_AND_THREE_DELTAS")
    return dict(keys=len(all_keys),blocks=len(inner["blocks"]),matched_parquet_members=63*7+1,
                verified_std=len(checked),max_decimal_error=str(max_error),changes=deltas,
                source_frame=[pin(frame/k) for k in ("BOUNDARY.json","window_manifest.json","window.parquet")],
                coordinate=coords,commits=inner["blocks"],states=root["states"])


def verify(bundle_path, bundle_sha, *, fixture=None):
    need(bundle_path.resolve()==bundle_path and pin(bundle_path)["sha256"]==bundle_sha,"EXACT_INTAKE_BUNDLE_HASH")
    bundle=read(bundle_path)
    need(bundle["issuer_chat"]==MOD_CHAT and bundle["security_year"]==SECKEY and bundle["version"]==CADENCE,
         "EXACT_INTAKE_IDENTITY")
    if fixture is None:
        need(bundle["evidence_kind"]=="LIVE_COORDINATOR_POSTRUN" and bundle_path.is_relative_to(HERE),
             "LIVE_POSTRUN_INTAKE_REQUIRED")
        moderator=Path(bundle["launch"]["path"]).parent
        need(moderator.parent==V3 and moderator.name.startswith("moderator_"),"LIVE_MODERATOR_DIRECTORY")
        runtime=V3
    else:
        need(fixture.is_relative_to(HERE/"fixtures") and bundle_path.is_relative_to(fixture)
             and bundle["evidence_kind"]=="CLONED_TEST_ONLY","EXACT_CLONED_SCOPE")
        runtime=fixture/"runtime"
        moderator=fixture/"coordinator"
    meta=frozen()
    terminal=custody(bundle,runtime,moderator,meta)
    b=output_proof(bundle["ready"],runtime/"outputs/native_year",meta)
    return dict(schema_version=1,security_year=SECKEY,scope_id=SCOPE,native=ID,year="2010",bucket=3,
                evidence_kind=bundle["evidence_kind"],version=CADENCE,keys=KEYS,
                dates_sha256=meta["job"]["observation_dates_sha256"],kind="STRUCTURE_WITH_SCOPED_STD5_NUMERIC",
                original_fixed_numeric=0,direct_std_samples=252,raw_differences=b["changes"],
                legacy_ready=meta["baseline"],active_ready=bundle["ready"],intake=pin(bundle_path),
                original_source=meta["refs"],terminal=terminal,verified_output=b,
                bucket_year_keys_added=0,all_keys_independent_arithmetic=False,efficacy_authorized=False)
