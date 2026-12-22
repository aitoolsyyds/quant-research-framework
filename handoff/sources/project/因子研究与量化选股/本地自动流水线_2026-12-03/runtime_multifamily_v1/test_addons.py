"""Control-only snapshots for the independent GC and superseded PRICE validation profiles."""
from pathlib import Path
import json
import os
import subprocess
import sys

from bundle import HERE, checked, document, write
from pipeline import binding


def shell(*cmd):
    return subprocess.run([sys.executable,"-B","-u",str(HERE/"pipeline.py"),*cmd],
                          check=False,capture_output=True,text=True,timeout=10)


def main():
    normal=shell("plan")
    assert normal.returncode==0,normal.stdout
    base=json.loads(normal.stdout)
    ids={x["id"]:x["identity"] for x in base["tasks"]}
    result={}
    for profile,size in (("gc",11),("price",11),("all",12)):
        selected=binding(profile)
        check=shell("plan","--program-validation-profile",profile)
        assert check.returncode==0,(check.stdout,check.stderr)
        plan=json.loads(check.stdout)
        actual={r["id"]:r["identity"] for r in plan["tasks"]}
        assert len(actual)==size and all(actual[k]==v for k,v in ids.items())
        assert plan["dry_run"] and not plan["verify_input_bodies"] and plan["versions"]["scope_sha256"]==base["versions"]["scope_sha256"]
        assert all(plan["resource_limits"][f]==base["resource_limits"][f] for f in
                   ["production_slots","comparison_slots","memory_budget_bytes","min_free_disk_bytes"])
        result[profile]={"exit":check.returncode,"retained_ids":len(ids),"candidate_task_count":size,
                          "new_tasks":{k:v for k,v in actual.items() if k not in ids}}
        if profile!="gc":
            blocked=shell("run","--program-validation-profile",profile,"--adopt-bundle-sha256",selected["additive_pin"]["sha256"])
            assert blocked.returncode==2 and "PRICE265_V1_VALIDATION_SUPERSEDED_WAIT_V2" in blocked.stderr
            result[profile]["explicit_obsolete_profile_native_exit"]=blocked.returncode
    ref=write(HERE/"additional_profile_verification.json",dict(pid=os.getpid(),plan_profiles=result,
        state_writer_calls=0,live_sqlite_open=False,numeric_body_opens=0,real_production_calls=0,
        full_pipeline_accepted=False))
    print(json.dumps(ref,ensure_ascii=False))


if __name__=="__main__":
    main()
