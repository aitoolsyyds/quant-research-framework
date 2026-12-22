"""Finalize only the existing financial commits and check them as a new archival task."""
import argparse
import json
import os
from pathlib import Path
import resource
import shutil
import stat
import sys
from time import monotonic

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
sys.path.insert(0,str(PIPE/"month61_autonomous_v1"))
from controls import MIB,NUM,doc,module,need,read,sha
sys.path.insert(0,str(PIPE/"finite_fiscal_recovery_v1"))
import recovery as recovery
sys.path.pop(0)

ORIGINAL="fiscal162.201202.201203"
TASK="fiscal162_archive.201202.201203"
PERIODS=("201202","201203")
AXIS={"201202":381024,"201203":380052}
INVENTORY=PIPE/"finite_fiscal_broken_pipe_v1/commit_inventory.json"
INV_SHA="0eeca346e8b11325a961c93250dac7c8fd71655fe58db76eaf9ac5d9eb3d12a1"
CHECKER=PIPE/"adapters/check_fiscal.py"
CHECKER_SHA="1067561868aae3355ae716634d96567c99ac279431e732098dd1deb8de580645"
ORIGINAL_OUTPUT=PIPE/"adapters/runs"/ORIGINAL
OUTPUT=HERE/"run_201202_201203"
NUMERIC_CAP=128*MIB
MAX_OWN=8*MIB
RSS=2*1024*MIB
STAGE="calculation_correctness_only"
ELIGIBILITY=NUM/"A_正式月度61网格与列式原型_v66/eligibility_axes.npz"
ELIGIBILITY_SHA="560038328d109fcfe489b55ec818b357917af1ea8d6e4c7f09a4f2a3518ac9f0"
DISK_FLOOR=8*1024*MIB


def read_scope():
    d,p=doc(INVENTORY,INV_SHA,cap=MIB)
    need(d["actual_native"]["path"]==str(recovery.STATE/"attempts"/ORIGINAL/"compute-001/worker_completed.json") and
         d["native_adapter_exit"]==1 and d["dead_original_scheduler_wait"] is d["orphan_wrapper_wait"] is None and
         d["complete_program_receipt"] is d["independent_value_check"] is d["effects"] is False and
         set(d["months"])==set(PERIODS) and d["full_keys"]==sum(AXIS.values()) and
         d["prespecified_numeric_cases"]==5832 and d["undecoded_payload_files"]==896
         and d["undecoded_payload_bytes"]==86468044,"ADOPT_ONLY_THE_EXACT_FAILED_BATCH_COMMITS")
    # Same original fixture, task and formula scope. No live database access.
    ctx=recovery.context()
    cp=ctx["plan"][ORIGINAL]["task"]
    need(cp["outputs"]==[str(ORIGINAL_OUTPUT)] and cp["resume_policy"]=="fresh_only","EXACT_ORIGINAL_FISCAL_PAIR")
    return d,p,ctx["queue"]["adoption"]


def validate_controls(source):
    for ref in source["control_members"]:
        path=Path(ref["path"])
        need(path==path.resolve() and (path.is_relative_to(ORIGINAL_OUTPUT) or path.parent==
              recovery.STATE/"attempts"/ORIGINAL/"compute-001" or path==recovery.RUN/"halted.json"),
             "EXACT_RECOVERY_CONTROL_PATH")
        if path.suffix==".json":
            doc(path,ref,cap=MIB)
        else:
            need(path==ORIGINAL_OUTPUT/"ledger.jsonl","ONLY_KNOWN_EXACT_D111_LEDGER")
            with path.open("rb") as stream:
                bytes_body=stream.read(2*MIB+1)
            need(len(bytes_body)==ref["bytes"] and sha(bytes_body)==ref["sha256"],"ENTIRE_D111_LEDGER_DRIFT")
    need(not (ORIGINAL_OUTPUT/"result.json").exists() and not (ORIGINAL_OUTPUT/"RESULT_READY.json").exists(),
         "NO_CONFLICTING_ORIGINAL_AGGREGATION")
    return len(source["control_members"])


def result(source,inv,policy):
    result={}
    for period in PERIODS:
        old=source["months"][period]
        need(old["keys"]==AXIS[period] and old["samples"]==2916 and len(old["bucket_commits"])==64 and
             sum(old["states"].values())==old["keys"],"ARCHIVE_COMPLETE_PERIOD")
        by_bucket={}
        for b,p in enumerate(old["bucket_commits"]):
            need(p["path"]==str(ORIGINAL_OUTPUT/f"period={period}"/f"bucket={b:02}"/"commit.json"),
                 "ARCHIVE_BUCKET_PATH_AND_ORDER")
            by_bucket[str(b)]=p
        result[period]=dict(commit=old["commit"],buckets=by_bucket,keys=old["keys"],samples=old["samples"],states=old["states"])
    return dict(status="ARCHIVE_FINALIZATION_PENDING_INDEPENDENT_COMPARISON",task=TASK,original_task=ORIGINAL,
        inventory=inv,original_policy=policy,origin_attempt=source["attempt"],original_worker_completion=source["actual_native"],
        original_adapter_exit=1,original_scheduler_wait=None,original_wrapper_wait=None,periods=result,
        actual_formula_calls=0,payload_opens=0,original_input_opens=0,keys=sum(AXIS.values()),effects=False)


class Meter:
    """Use the frozen comparison buffer for both its SHA check and independent decode."""
    def __init__(self,physical_by_period,oracle):
        self.physical={p["path"]:p for p in physical_by_period}
        self.oracle={p["path"]:p for p in oracle}
        self.all=self.physical|self.oracle
        need(len(self.all)==len(physical_by_period)+len(oracle) and sum(p["bytes"] for p in self.all.values())<=NUMERIC_CAP,
             "EXACT_NUMERICAL_FILE_SET_AND_CAP")
        self.seen={}
        self.total=0
        self.real_body=0

    def checked(self,expected):
        path=Path(expected["path"])
        key=str(path)
        need(self.all.get(key)==expected and key not in self.seen and path.resolve()==path,
             "PREDICTOR_OR_ORACLE_INSIDE_EXACT_ONCE_SET")
        need(self.total+expected["bytes"]<=NUMERIC_CAP and 0<expected["bytes"]<=32*MIB,
             "PHYSICAL_COMPARISON_CAP")
        with path.open("rb") as stream:
            first=os.fstat(stream.fileno())
            need(stat.S_ISREG(first.st_mode) and first.st_size==expected["bytes"],"PHYSICAL_PIN_SIZE")
            raw=stream.read(expected["bytes"]+1)
            last=os.fstat(stream.fileno())
        identities=lambda x:(x.st_dev,x.st_ino,x.st_size,x.st_mtime_ns,x.st_ctime_ns)
        need(identities(first)==identities(last)==identities(path.stat()) and len(raw)==expected["bytes"]
             and sha(raw)==expected["sha256"],"PHYSICAL_PIN_HASH_OR_STAT_DRIFT")
        self.seen[key]=expected
        self.total+=len(raw)
        if key in self.physical:
            self.real_body+=len(raw)
        return raw

    def complete(self):
        need(self.seen==self.all,"INDEPENDENT_KERNEL_MUST_CONSUME_EVERY_DECLARED_FILE")
        return dict(outputs=len(self.physical),output_bytes=self.real_body,oracle_files=len(self.oracle),
                    oracle_bytes=self.total-self.real_body,total_bytes=self.total)


def scope_and_checker():
    source,ip,policy_pin=read_scope()
    own=module("_restored_fiscal_independent",CHECKER,CHECKER_SHA,include=PIPE/"adapters")
    policy=own.config(Path(policy_pin["path"]),policy_pin["sha256"])[1]
    _,_,_,_,_,frozen=own.fiscal_context(policy,list(PERIODS))
    plans=frozen["calculation_plan"]["months"]
    need(set(plans)==set(PERIODS) and {m:plans[m]["total_keys"] for m in PERIODS}==AXIS and
         frozen["calculation_plan"]["month_keys"]==sum(AXIS.values()),"UNCHANGED_INDEPENDENT_PAIR_AXES")
    oracle=[]
    for m in PERIODS:
        ready=own.read_ref(frozen["independent_ready"][m])
        row=ready["months"][m]
        need(row["keys"]==2916 and plans[m]["sample_keys"]==2916 and
             row["expected_key_sha256"]==plans[m]["sample_key_sha256"],"PREEXISTING_INDEPENDENT_SAMPLE_IDENTITY")
        oracle.append(row["expected_rows"])
    meter=Meter(source["payload_members"],oracle)
    return source,ip,policy_pin,own,policy,frozen,meter


def perform_checks(own,policy,frozen,archive,meter):
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    kernel=own.comparator(policy)
    outputs=[]
    previous=own.checked
    try:
        own.checked=meter.checked
        for period in PERIODS:
            case=archive["periods"][period]
            output=own.compare_month(kernel,period,ORIGINAL_OUTPUT/f"period={period}",
                            frozen["calculation_plan"]["months"][period],frozen["independent_ready"][period],
                            {int(b):ref for b,ref in case["buckets"].items()})
            need(output["keys"]==case["keys"] and output["independent_cases"]==case["samples"] and
                 dict(output["states"])==case["states"] and output["difference_count"]==0 and
                 output["all_keys_independent_arithmetic"] is output["effects"] is False,
                 "CALCULATION_OR_CLOCK_DIFFERENCES")
            outputs.append(output)
        reading=meter.complete()
    finally:
        own.checked=previous
    return outputs,reading


def scheduler_entry(expected_mode):
    env=os.environ
    if "PIPELINE_TASK_ID" not in env:
        return None
    identity=env["PIPELINE_TASK_IDENTITY"]
    attempt=env["PIPELINE_ATTEMPT"]
    target=Path(env["PIPELINE_RECEIPT"])
    need(env["PIPELINE_TASK_ID"]==TASK and len(identity)==64 and all(c in "0123456789abcdef" for c in identity)
         and attempt.isdecimal() and int(attempt)>=1 and env["PIPELINE_RUN_MODE"]==expected_mode and
         target.parent.parent.name==TASK and target.name=="receipt.json","ARCHIVE_REGISTRY_TASK_IDENTITY")
    return identity,target


def finalize(path):
    need(path==OUTPUT and path.resolve()==path and not path.exists(),"ONE_NEW_READ_ONLY_ADOPTION_OUTPUT")
    scheduler_entry("fresh")
    source,inv,policy=read_scope()
    validate_controls(source)
    archive=result(source,inv,policy)
    need(shutil.disk_usage(path.parent).free>=DISK_FLOOR+MAX_OWN,"RECOVERY_DISK_RESERVE")
    path.mkdir()
    recovery.save(path/"ARCHIVE_FINALIZED.json",**{k:v for k,v in archive.items() if k!="effects"})
    print(json.dumps(dict(status=archive["status"],path=str(path),effects=False)))


def check(path):
    start=monotonic()
    need(path==OUTPUT and path.resolve()==path and path.is_dir(),"EXACT_OWN_ARCHIVE_OUTPUT")
    binding=scheduler_entry("fresh")
    need(shutil.disk_usage(path).free>=DISK_FLOOR+MAX_OWN,"RECOVERY_DISK_RESERVE")
    target=path/"INDEPENDENT_ARCHIVE_CHECK.json" if binding is None else binding[1]
    need(not target.exists(),"INDEPENDENT_ARCHIVE_CHECK_ALREADY_RECORDED")
    source,ip,policy,own,config,frozen,meter=scope_and_checker()
    validate_controls(source)
    archive,p=doc(path/"ARCHIVE_FINALIZED.json",cap=MIB)
    need({k:v for k,v in archive.items() if k!="at"}==result(source,ip,policy),"INDEPENDENT_CHECK_ON_REBUILT_ARCHIVE")
    checked,reads=perform_checks(own,config,frozen,archive,meter)
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=="darwin" else 1024)
    need(rss<=RSS,"INDEPENDENT_ARCHIVE_RSS_CAP")
    structure=dict(mode="full",checked=sum(x["keys"] for x in checked),expected=sum(AXIS.values()),differences=0)
    numeric=dict(mode="prespecified_sample",checked=sum(x["independent_cases"] for x in checked),expected=5832,differences=0)
    payload=dict(original_adapter_exit=1,original_scheduler_wait=None,original_wrapper_wait=None,
       structure=structure,numeric=numeric,flow="archive_original_commits",io=reads,elapsed_seconds=monotonic()-start,
       peak_rss_bytes=rss,actual_formula_calls=0,original_input_reopens=0)
    if binding is not None:
        identity,target=binding
        pins=[p,ip,policy,source["actual_native"],config["adapter_controls"]["fiscal_comparator"],
              *{v["path"]:v for v in frozen["independent_ready"].values()}.values()]
        own.publish(target,dict(schema_version=1,task_id=TASK,task_identity=identity,status="passed",complete=True,
          scope=dict(stage=STAGE,family="FISCAL162",scope=TASK,periods=list(PERIODS),efficacy_authorized=False),
          observed=dict(counts=dict(structure=structure,numeric=numeric),metrics=payload,pins=pins,
          versions={"archive_adapter":read(HERE/"adopt.py")[0]["sha256"],"original_compute_status":"NATIVE_EXIT_1"}),
          comparison=dict(mode="tolerance",passed=True,abs=1e-12,rel=1e-12),
          limitations=["A separate archived-result check, original attempt remains native exit 1",
                       "Independent arithmetic only for prespecified samples"],
          artifacts=[{"path":p["path"],"sha256":p["sha256"]}]))
    else:
        recovery.save(path/"INDEPENDENT_ARCHIVE_CHECK.json",status="INDEPENDENT_CHECKS_PASS",**payload)
    print(json.dumps(payload,ensure_ascii=False))


def plan():
    # The existing selector reads one exact STOCK-ID eligibility bitset.
    # Quotation, facts and independent answer bodies are outside this plan.
    eligibility_stats=ELIGIBILITY.stat()
    need(eligibility_stats.st_size==118206 and ELIGIBILITY.resolve()==ELIGIBILITY,"FROZEN_ELIGIBILITY_STAT")
    axis_opens=0
    def fence(event,args):
        nonlocal axis_opens
        if event=="open" and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p==ELIGIBILITY:
                need(axis_opens==0,"ONE_ALLOWED_ELIGIBILITY_METADATA_OPEN")
                axis_opens+=1
                return
            need(not any("dependency_windows" in n for n in p.parts) and
                 p.suffix not in {".parquet",".gz",".arrow",".npz",".zip",".jsonl",".pkl",".zst"},
                 "NUMERICAL_BODY_NOT_ALLOWED_IN_PLAN:"+p.name)
    sys.addaudithook(fence)
    source,ip,policy,own,config,frozen,meter=scope_and_checker()
    d=dict(status="ARCHIVE_ADOPTION_CANDIDATE_ONLY",task=TASK,original_task=ORIGINAL,original_adapter_exit=1,
           periods=list(PERIODS),full_structure_keys=sum(AXIS.values()),prespecified_samples=5832,
           abs_tolerance=1e-12,rel_tolerance=1e-12,finalize_and_check={"output":str(OUTPUT),
             "payload_files":len(meter.physical),"physical_bytes":source["undecoded_payload_bytes"],
             "oracle_files":list(meter.oracle.values()),"total_declared_bytes":sum(p["bytes"] for p in meter.all.values()),
             "numeric_read_cap":NUMERIC_CAP,"rss":RSS,"owned_output_cap":MAX_OWN,"threads":2},
           original_inventory=ip,policy=policy,native_source=source["actual_native"],oracle_ready=frozen["independent_ready"],
           adapter=read(HERE/"adopt.py")[0],immutable_oracle_adapter=read(CHECKER)[0],
           eligibility_metadata=dict(path=str(ELIGIBILITY),bytes=eligibility_stats.st_size,sha256=ELIGIBILITY_SHA,opens=axis_opens),
           body_opens=0,effects=False)
    print(json.dumps(d,ensure_ascii=False,sort_keys=True))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=("plan","finalize","check"))
    p.add_argument("--output",type=Path)
    a=p.parse_args()
    need(sys.flags.optimize==0,"CHECKS_REQUIRE_ASSERTIONS")
    if a.command=="plan":
        plan()
    elif a.command=="finalize":
        finalize(a.output)
    else:
        check(a.output)


if __name__=="__main__":
    main()
