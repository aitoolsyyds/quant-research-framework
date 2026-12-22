"""Describe the real Month2 task or assemble its local scheduler configuration after B's freeze."""
from argparse import ArgumentParser
import json
from pathlib import Path
import re
import sys

from parquet_scope import HERE, PREVIOUS, MIB, doc, publish, read, require
from common import FAMILY, STAGE, sha
from real_candidate import B_REF, OUTPUT, READY_SHA, TASK_ID, prepared


def binding(expected_sha=None):
    ready_pin,ready=prepared()
    venv=Path(sys.executable)
    raw=venv.read_bytes()
    executable={"path":str(venv),"bytes":len(raw),"sha256":sha(raw)}
    policies=doc(PREVIOUS/"synthetic_policy.json")[1]
    reused=next(x["pins"] for x in policies["entries"] if x["role"]=="compute")
    code=[x for x in reused if x["path"]!=str(venv)]
    code.extend(read(p,MIB)[0] for p in (HERE/"real_candidate.py",HERE/"parquet_scope.py",PREVIOUS/"check.py"))
    code=list({x["path"]:x for x in code}.values())
    prefix=[str(venv),"-B","-u",str(HERE/"real_candidate.py")]
    limit={"rss_bytes":1024*MIB,"threads":2,"output_bytes":32*MIB,"timeout_seconds":180}
    control=dict(schema_version=1,stage=STAGE,efficacy_authorized=False)
    scope={"task":TASK_ID,"stage":STAGE,"first_result_key_count":5190,"prespecified_comparison_keys":48,
           "output":str(OUTPUT),"candidate_production_prefix":prefix,
           "commands":{role:prefix+[role,str(OUTPUT),"--expected-sha256",expected_sha or "<B_EXPECTED_READY_SHA256>"]
                       for role in ("compute","check")},
           "resource_class":limit,"prepared_ready":ready_pin,"prepared_payload":ready["source_packet"],
           "fixed_code_pins":[executable,*code],"execution_started":False,
           "independent_expectation":str(B_REF),"numeric_body_reads_during_registration":0}
    if expected_sha is None:
        print(json.dumps({**scope,"runnable_config":False},ensure_ascii=False),flush=True)
        return
    require(re.fullmatch(r"[0-9a-f]{64}",expected_sha),"EXPECTED_SHA256_SYNTAX")
    expected_pin,expected=doc(B_REF)
    require(expected_pin["sha256"]==expected_sha and expected["real_source_packet"]==ready["source_packet"] and
            expected["status"]=="FROZEN_REAL_MOM2_INDEPENDENT_EXPECTATIONS" and
            expected["full_keys"]==5190 and expected["samples"]==48,
            "FROZEN_INDEPENDENT_REFERENCE_MATCHING_SCOPE")
    expect_pin,prespec=doc(expected["prespecified"]["path"])
    require(expect_pin==expected["prespecified"] and prespec["full_output_keys"]==5190,
            "FROZEN_PRESPECIFIED_REFERENCE_MATCHING_SCOPE")
    policy={}
    for command,role in ((scope["commands"][r],r) for r in ("compute","check")):
        entry=dict(role=role,argv_prefix=prefix,pins=[executable,*code],tail_regex=[re.escape(x) for x in command[4:]],
                   cwd=str(HERE),checkpoint_safe=False,limits=limit,
                   output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            entry["output_args"]=[1]
        policy[role]=entry
    OUTPUT.parent.mkdir(exist_ok=True)
    entries=publish(HERE/"real_policy_candidate.json",dict(control, state_dir=str(HERE/"candidate_state"),
                          output_roots=[str(OUTPUT.parent)],entries=list(policy.values())))
    classes={role:dict(lane=role,**{k:v for k,v in limit.items() if k!="timeout_seconds"})
             for role in ("production","comparison")}
    job=dict(id=TASK_ID,family=FAMILY,cwd=str(HERE),dependencies=[],command=scope["commands"]["compute"],
             check_command=scope["commands"]["check"],inputs=[ready_pin,expected_pin,expect_pin],
             outputs=[str(OUTPUT)],resume_policy="fresh_only",resource_class="production",
             timeout_seconds=180,max_attempts=1)
    config=publish(HERE/"real_tasks_candidate.json",dict(control,resource_limits={
        "production_slots":1,"comparison_slots":1,"memory_budget_bytes":2*1024*MIB,
        "min_free_disk_bytes":8*1024*MIB,"classes":classes},tasks=[job]))
    print(json.dumps(dict(policy=entries,config=config,execution_started=False),ensure_ascii=False))


if __name__=="__main__":
    parser=ArgumentParser(description=__doc__)
    parser.add_argument("--expected-sha256",help="Assemble config only after independent EXPECTED_READY")
    binding(parser.parse_args().expected_sha256)
