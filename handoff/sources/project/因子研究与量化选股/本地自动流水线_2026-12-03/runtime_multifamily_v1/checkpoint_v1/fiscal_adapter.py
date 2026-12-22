"""New-id fiscal checkpoint adapter. Formula, codec and independent oracle stay frozen."""
import argparse
from collections import defaultdict
import errno
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

import checkpoint as ck

HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1]
ADAPTER=BASE/"adapters"
STATE=BASE/"runtime/state"
OUT=HERE/"owned_runs"
sys.path.insert(0,str(ADAPTER))
from entry import config, fiscal_context
from check_fiscal import comparator, compare_month
sys.path.remove(str(ADAPTER))
import pyarrow as pa

TASK=r"fiscal162cp\.20[0-9]{4}\.20[0-9]{4}"
TRANSIENT={errno.EAGAIN,errno.EINTR,errno.EBUSY,errno.ETIMEDOUT}


def bind(policy,periods,env,expected):
    batch,old,runtime,plans,_,frozen=fiscal_context(policy,periods,execution=True)
    identity=dict(schema=ck.SCHEMA,scope_version="FISCAL_D117_BUCKET_RESUME_V1",task_id=env["task"],
        task_identity=env["identity"],policy=expected,frozen_factory_sha256=sha256(ck.wire(frozen)).hexdigest(),
        periods=periods,prepared=runtime.pins,
        bucket_keys={m:{str(b):runtime.provider.bucket.key_digest(runtime.provider.bucket.keys_for(p,ids))
                       for b,ids in runtime.provider.bucket.layout(p).items()} for m,p in plans.items()})
    return batch,old,runtime,plans,frozen,identity


def validation(batch,old,runtime,plans):
    def verify(m,n,p,read_payload,original_attempt=None):
        plan=plans[m]
        runtime.samples=runtime.sample_by_month[m]
        c,desc=ck.document(p/"commit.json")
        ck.need(c["bucket"]==n,"COMMIT_SLOT_DIFF")
        batch.verified_commit(old,runtime,desc,plan,"REAL",read_payload,expected_dir=p.parent)
        return desc
    return verify


def compute(out,env,batch,old,runtime,plans,frozen,identity):
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    verify=validation(batch,old,runtime,plans)
    events=lambda x:print(json.dumps(x,ensure_ascii=False),flush=True)
    oracle={Path(p["path"]).parent for p in frozen["independent_ready"].values()}
    # The actual compute does not open independent numeric expectations.
    def oracle_guard(event,args):
        if event=="open" and isinstance(args[0],(str,bytes)):
            import os
            p=Path(os.fsdecode(args[0])).absolute()
            if p.suffixes[-2:]==[".jsonl",".gz"] and any(p.is_relative_to(q) for q in oracle):
                raise ValueError("FISCAL_INDEPENDENT_BODY_PROHIBITED_IN_COMPUTE")
    sys.addaudithook(oracle_guard)
    def missing(slots,note):
        if not slots:
            events({"event":"COMPLETE_COMMIT_ADOPTION","prepared_objects":0,"prepared_bytes":0})
            return {}
        groups=defaultdict(set)
        for m,n in slots:
            groups[m].add(n)
        reader=runtime.provider.d92.PreparedReader(runtime.pins,events,old.CAPS["prepared_bytes"])
        shared=batch.prepare(old,runtime,plans,reader,"REAL")
        ck.need(len(reader.seen)==709 and reader.bytes==350760923,"ONE_EXISTING_PREPARED_PASS_PER_ATTEMPT")
        events(dict(event="PREPARED_INPUT_READ",prepared_objects=len(reader.seen),prepared_bytes=reader.bytes))
        out_commits={}
        for m,p in plans.items():
            if not groups[m]:
                continue
            runtime.samples=runtime.sample_by_month[m]
            active=p|{"targets":[n for n in p["targets"] if int(n.split(":")[1])%64 in groups[m]]}
            def bucket_event(row):
                if row["event"]=="BUCKET_STARTED":
                    note(m,row["bucket"])
                events(row|{"period":m})
            made=batch.write_month(old,runtime,active,shared,"REAL",out/f"period={m}",out,bucket_event,0)
            for pin in made["buckets"]:
                c,_=ck.document(Path(pin["path"]))
                out_commits[m,c["bucket"]]=pin
        return out_commits
    result=ck.produce(out,identity,env,verify,missing,bytes_cap=old.CAPS["output_bytes"],
                      reserve=old.CAPS["disk_reserve_bytes"])
    print(json.dumps(result,ensure_ascii=False),flush=True)


def check(out,env,policy,batch,old,runtime,plans,frozen,identity):
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    completed,artifact,proof=ck.complete_for_check(out,identity,env,validation(batch,old,runtime,plans))
    kernel=comparator(policy)
    totals={"structure":0,"numeric":0}
    for m in plans:
        actual=compare_month(kernel,m,out/f"period={m}",frozen["calculation_plan"]["months"][m],
                             frozen["independent_ready"][m],{int(b):p for b,p in completed["commits"][m].items()})
        totals["structure"]+=actual["keys"]
        totals["numeric"]+=actual["independent_cases"]
    require=ck.need
    require(totals=={"structure":frozen["calculation_plan"]["month_keys"],"numeric":5832},
            "FISCAL_EXACT_INDEPENDENT_COVERAGE")
    counts={k:dict(mode=mode,checked=totals[k],expected=totals[k],differences=0)
            for k,mode in [("structure","full"),("numeric","prespecified_sample")]}
    proof={x["path"]:x for x in [artifact,*proof,*frozen["independent_ready"].values()]}
    ck.final_write(env["receipt"],dict(schema_version=1,task_id=env["task"],task_identity=env["identity"],
        status="passed",complete=True,scope=dict(stage="calculation_correctness_only",family="FISCAL162",
        efficacy_authorized=False),observed=dict(counts=counts,versions={"checkpoint":identity["scope_version"]},
        pins=list(proof.values())),comparison=dict(mode="tolerance",passed=True,abs=1e-12,rel=1e-12),
        limitations=["Native checkpoint and independent arithmetic coverage; no efficacy"],artifacts=[artifact]))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase",choices=("compute","check"))
    p.add_argument("task")
    p.add_argument("policy",type=Path)
    p.add_argument("policy_sha256")
    p.add_argument("output",type=Path)
    a=p.parse_args()
    ck.need(re.fullmatch(TASK,a.task) and a.output==OUT/a.task and a.output.resolve()==a.output and
            sys.flags.optimize==0 and a.policy.resolve()==a.policy and
            a.policy.parent.parent==ADAPTER,"ONLY_FUTURE_REGISTERED_FISCAL_CHECKPOINT_TASK")
    env=ck.scheduler_env(a.phase,STATE,"fiscal162cp.")
    ck.need(env["task"]==a.task,"EXACT_FISCAL_CHECKPOINT_TASK_ID")
    ref,policy=config(a.policy,a.policy_sha256,execution=True)
    bound=bind(policy,a.task.split(".")[1:],env,ref)
    try:
        if a.phase=="compute":
            compute(a.output,env,*bound)
        else:
            try:
                check(a.output,env,policy,*bound)
            except OSError as e:
                if e.errno not in TRANSIENT:
                    raise
                check(a.output,env,policy,*bound)
    except OSError as e:
        if a.phase=="compute" and e.errno in TRANSIENT:
            print(f"TRANSIENT_FIXED_READ_OR_WRITE {e}",file=sys.stderr)
            return 75
        raise
    return 0


if __name__=="__main__":
    raise SystemExit(main())
