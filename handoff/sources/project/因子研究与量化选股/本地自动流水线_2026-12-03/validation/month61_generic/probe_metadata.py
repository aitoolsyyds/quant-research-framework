"""Read only existing public/adopted controls for the documented D preflight scope."""
import json
import os
from pathlib import Path
import sys

import check
import registration

BINDING = "5e92bdb1b4e2647998e5813e1751915fbe1b4dbae6dd077b50318e9ba2449e69"
INDEX = check.CTL/"A116月度61桶10与11全16年实际演算放行索引_v1.json"
SCOPE = "month61.10.2010"


def main():
    policy=Path(sys.argv[1])
    digest=sys.argv[2]
    d_code=sys.argv[3]
    inv_code=sys.argv[4]
    events=[]
    cache_prefix=check.HERE/"unused_probe_bytecode_cache"
    assert not cache_prefix.exists() and sys.dont_write_bytecode
    sys.pycache_prefix=str(cache_prefix)
    def boundary(event,args):
        if event != "open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0])).absolute()
        if path.is_relative_to(cache_prefix):
            assert not path.exists() and not(args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT))
            return
        if not path.is_relative_to(check.PROJECT):
            return
        check.require(path.suffix in {".json",".py",".md"} and not(args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT))
                      and not any(x.startswith("dependency_windows") for x in path.parts),
                      f"PROBE_CONTROL_ONLY:{path}")
        events.append((str(path),path.stat().st_size))
    sys.addaudithook(boundary)
    c=check.Controls()
    cindex,cindex_pin=c.read(INDEX)
    assert cindex_pin["sha256"]==BINDING
    row,=(r for r in cindex["releases"] if (r["bucket"],r["year"])==check.slot_of(SCOPE))
    plan_ref=c.expected({k:row[k] for k in ("path","bytes","sha256")})["batch_plan"]
    plan=c.expected(plan_ref)
    producer=check.load_producer(d_code,inv_code)
    _, configuration=producer.config(policy,digest)
    assert configuration["execution_enabled"] is False
    _,_,authority,prepared,selection=producer.month_controls(configuration,10,2010)
    kernel=check.load_source("_public_probe_b108",check.B108,check.B108_SHA)
    ctx,clock_refs=check.expected_context(c,kernel,plan,authority,prepared,selection,preflight=True)
    receipt=registration.build(SCOPE,policy,digest,d_code,inv_code,preflight=True)
    assert receipt["formal_keys"]==ctx["summary"]["full_keys"]==33367
    assert ctx["summary"]["sample_keys"]==1464 and receipt["registry"]["limits"]["rss_bytes"]==2**30
    scheduler=check.PIPELINE/"scheduler/contracts.py"
    scheduler_bytes=scheduler.read_bytes()
    digest_scheduler=check.sha256(scheduler_bytes).hexdigest()
    contracts=check.load_source("_month61_probe_scheduler_contracts",scheduler,digest_scheduler)
    _,_,_,entries=contracts.compile_policy(dict(schema_version=1,stage=check.STAGE,efficacy_authorized=False,
             state_dir=str(check.HERE/"unused_preview_state"),output_roots=[str(check.ADAPTERS/"runs")],
             entries=[receipt["registry"]]))
    assert contracts.match_entry(entries,"check",receipt["check_command"],str(check.ADAPTERS),
                                 receipt["resource_class_spec"],7200)==receipt["registry"]
    assert not (check.HERE/"unused_preview_state").exists()
    print(json.dumps(dict(pid=os.getpid(),scope=SCOPE,actual_input_body_opens=0,production_started=False,
          controls_opened=len(events),control_bytes=sum(n for _,n in events),summary=ctx["summary"],
          scheduler_contract_sha256=digest_scheduler,clock_references=clock_refs,registration=receipt),
          ensure_ascii=False,sort_keys=True))


if __name__=="__main__":
    main()
