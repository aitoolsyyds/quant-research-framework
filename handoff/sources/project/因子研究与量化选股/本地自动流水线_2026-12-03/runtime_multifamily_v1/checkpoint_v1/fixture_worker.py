"""Actual synthetic adapter for scheduler checkpoint and independent check tests."""
from hashlib import sha256
import os
from pathlib import Path
import sys
import time

import checkpoint as ck


def main():
    phase,path,root,kind=sys.argv[1:]
    out=Path(path); root=Path(root)
    env=ck.scheduler_env(phase,root,"fixture.")
    cardinality=1 if kind=="atomic_complete" else 3
    periods={"201001":{str(x):sha256(str(x).encode()).hexdigest() for x in range(cardinality)}}
    identity=dict(schema=ck.SCHEMA,task_id=env["task"],task_identity=env["identity"],
                  policy="ARTIFICIAL_TEST_SCOPE",bucket_keys=periods)

    def validate(m,n,p,read_data,original_attempt=None):
        c,ref=ck.document(p/"commit.json")
        ck.need(c["period"]==m and c["bucket"]==n and c["key_sha256"]==periods[m][str(n)],"SYNTHETIC_KEY_DRIFT")
        if read_data:
            val,pin=ck.document(p/"payload.json")
            ck.need(pin==c["payload"] and val["literal"]==n+10,"SYNTHETIC_PAYLOAD_DRIFT")
        return ref

    if phase=="check":
        result,ref,pins=ck.complete_for_check(out,identity,env,validate)
        if kind=="slow_check" and env["index"]==1:
            ck.final_write(root/"in_check.json",{"pid":os.getpid()})
            time.sleep(60)
        # Independent literal comparison includes both retained and new buckets.
        for n,p in result["commits"]["201001"].items():
            ck.need(validate("201001",int(n),Path(p["path"]).parent,True)==p,"SYNTHETIC_LITERAL_CHECK")
        counts={k:dict(mode=mode,checked=cardinality,expected=cardinality,differences=0)
                 for k,mode in [("structure","full"),("numeric","prespecified_sample")]}
        ck.final_write(env["receipt"],dict(schema_version=1,task_id=env["task"],task_identity=env["identity"],
            status="passed",complete=True,scope=dict(stage="calculation_correctness_only",family="FISCAL162",
            efficacy_authorized=False),observed=dict(counts=counts,versions={"fixture":ck.SCHEMA},pins=[ref,*pins]),
            comparison=dict(mode="exact",passed=True),limitations=["synthetic"],artifacts=[ref]))
        return 0

    def write_missing(slots,note):
        values={}
        for m,n in slots:
            note(m,n)
            final=out/f"period={m}"/f"bucket={n:02}"
            pending=final.with_name(final.name+".pending")
            pending.mkdir()
            payload=ck.final_write(pending/"payload.json",{"literal":n+10,"actual_pid":os.getpid()})
            if kind=="pause_compute" and env["index"]==1 and n==1:
                ck.final_write(root/"partial_visible.json",{"pid":os.getpid(),"committed":0,"partial":1})
                time.sleep(60)
            payload["path"]=str(final/"payload.json")
            ck.final_write(pending/"commit.json",dict(period=m,bucket=n,key_sha256=periods[m][str(n)],payload=payload))
            pending.rename(final)
            values[m,n]=ck.document(final/"commit.json")[1]
            if kind=="atomic_complete" and env["index"]==1:
                ck.final_write(root/"part_commit_visible.json",{"pid":os.getpid(),"committed":n})
                time.sleep(60)
            if kind in {"transient","always_transient"} and (env["index"]==1 or kind=="always_transient"):
                raise OSError(11,"synthetic safe transient after one atomic commit")
        return values
    try:
        ck.produce(out,identity,env,validate,write_missing,bytes_cap=2*ck.MIB,reserve=8<<30)
    except OSError as e:
        if e.errno==11:
            return 75
        raise
    return 0


if __name__=="__main__":
    raise SystemExit(main())
