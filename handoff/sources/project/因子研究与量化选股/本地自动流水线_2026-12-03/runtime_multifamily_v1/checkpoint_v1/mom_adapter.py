"""Atomic-result recovery for the exact Mom2 packet, with the same independent checker."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys

import checkpoint as ck

HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1]
STATE=BASE/"runtime/state"
MOM=BASE/"monthly_other7/real_prepare_v2"
TASK="mom2cp_201001_real"
OUTPUT=HERE/"owned_runs"/TASK
EXPECTED="97614bd1226159d38dace2178eca445f572247e844583e92d7d0c021ced97579"
SOURCE_SHA="e281e2996c6e304273bc56031e939451d82cfbc6567d09f949e503ed228d4e8c"
sys.path.insert(0,str(MOM))
import real_candidate as frozen
sys.path.remove(str(MOM))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase",choices=["compute","check"])
    p.add_argument("output",type=Path)
    a=p.parse_args()
    ck.need(sys.flags.optimize==0 and a.output==OUTPUT and OUTPUT.resolve()==OUTPUT,"EXACT_MOM2_CHECKPOINT_PATH")
    env=ck.scheduler_env(a.phase,STATE,TASK)
    ck.need(env["task"]==TASK and sha256(Path(frozen.__file__).read_bytes()).hexdigest()==SOURCE_SHA,
            "EXACT_FROZEN_MOM2_ENTRY")
    ready_pin,ready=frozen.prepared()
    expected_ref,raw=frozen.pin_read(frozen.B_REF,ck.MIB,EXPECTED)
    expected=json.loads(raw)
    pre,prespec=ck.document(Path(expected["prespecified"]["path"]))
    ck.need(expected["sealed_ready"]==ready_pin and expected["real_source_packet"]==ready["source_packet"]
            and prespec==expected["prespecified"] and expected["samples"]==48 and expected["full_keys"]==5190,
            "EXACT_INDEPENDENT_MOM2_RESULT_BINDING")
    key=pre["full_output_key_sha256"]
    identity=dict(schema=ck.SCHEMA,scope_version="MOM2_SINGLE_ATOMIC_RESULT_RESUME_V1",
        task_id=env["task"],task_identity=env["identity"],first_result_key_count=5190,
        prepared=ready["source_packet"],expected=expected_ref,bucket_keys={"201001":{"0":key}})

    def validate(m,n,path,read_data,original_attempt=None):
        data,ref=ck.document(path/"commit.json")
        ck.need((m,n)==("201001",0) and data["key_sha256"]==key and data["packet"]==ready["source_packet"]
                and data["output"]["path"]==str(path/"values.json"),"EXACT_MOM2_ATOMIC_COMMIT")
        if read_data:
            parsed,seen=ck.document(path/"values.json",32*ck.MIB)
            ck.need(seen==data["output"] and parsed["invocation"]["task_identity"]==env["identity"] and
                    parsed["invocation"]["pid"]==original_attempt["pid"],
                    "MOM2_RETAINED_RESULT_HASH_AND_IDENTITY")
        return ref

    if a.phase=="compute":
        def missing(slots,note):
            if not slots:
                print("MOM2_RETAINED_COMPLETE_RESULT: no factor calls",flush=True)
                return {}
            ck.need(slots==[("201001",0)],"SOURCE_HAS_ONE_ATOMIC_RESULT")
            note("201001",0)
            final=OUTPUT/"period=201001/bucket=00"
            temporary=final.with_name(final.name+".pending")
            temporary.mkdir()
            frozen.OUTPUT=temporary/"values.json"
            frozen.TASK_ID=TASK
            produced=frozen.score(ready,env["identity"])
            produced["path"]=str(final/"values.json")
            ck.final_write(temporary/"commit.json",dict(key_sha256=key,packet=ready["source_packet"],output=produced))
            temporary.rename(final)
            return {("201001",0):validate("201001",0,final,False)}
        done=ck.produce(OUTPUT,identity,env,validate,missing,bytes_cap=32*ck.MIB,reserve=8<<30)
        print(json.dumps(done,ensure_ascii=False),flush=True)
        return
    result,artifact,proof=ck.complete_for_check(OUTPUT,identity,env,validate)
    bucket=Path(result["commits"]["201001"]["0"]["path"]).parent
    manifest,_=ck.document(bucket/"commit.json")
    data,output=ck.document(bucket/"values.json",32*ck.MIB)
    original,original_pin=ck.document(Path(result["bucket_producers"]["201001"]["0"]["path"]))
    ck.need(manifest["output"]==output and original_pin==result["bucket_producers"]["201001"]["0"] and
            data["invocation"]["pid"]==original["pid"] and data["invocation"]["task_identity"]==env["identity"],
            "FINAL_MOM2_RESULT_IDENTITY")
    n,s=frozen.verify(data,expected,ready,pre)
    def count(value,mode):
        return dict(mode=mode,checked=value,expected=value,differences=0)
    ck.final_write(env["receipt"],dict(schema_version=1,task_id=env["task"],task_identity=env["identity"],
        status="passed",complete=True,scope=dict(stage="calculation_correctness_only",family="MONTHLY_MOM2",
        efficacy_authorized=False),observed=dict(counts=dict(structure=count(n,"full"),numeric=count(s,"prespecified_sample")),
        versions={"checkpoint":identity["scope_version"]},pins=[artifact,ready_pin,expected_ref,prespec,output,*proof]),
        comparison=dict(mode="exact",passed=True),limitations=["Independent 201001 correctness only"],artifacts=[artifact]))


if __name__=="__main__":
    main()
