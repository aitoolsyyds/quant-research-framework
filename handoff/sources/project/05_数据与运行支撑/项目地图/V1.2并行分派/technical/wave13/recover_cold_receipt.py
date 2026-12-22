"""Re-read the cold block already committed before an isolated reporting failure."""
from shared import *
from native_trial import proof


def main():
    ctrl=read(HERE/"CONTROL.json")
    launch=HERE/"runs/cold_start-exit.json"
    actual=read(launch)
    stderr=match(actual["stderr"],HERE/"runs/cold_start-stderr")
    need(actual["exit"]==1 and actual["result"] is None and actual["limit"] is None
         and "'str' object has no attribute 'read_bytes'" in stderr.read_text(),"ORIGINAL_ACTUAL_REPORT_FAILURE")
    out=HERE/"products/common"
    journal,=sorted(out.glob("RUN_*.jsonl"))
    events=[json.loads(line) for line in journal.read_bytes().splitlines()]
    need(len(events)==3 and events[0]["event"]=="START" and events[0]["pid"]==actual["pid"]
         and events[1]==dict(event="BLOCK_COMMITTED",keys=1264,native=192707,offset=248)
         and events[2]==dict(event="SYNTHETIC_INTERRUPT_AFTER_COMMIT",native=192707,offset=248)
         and not (out/"READY.json").exists(),"ORIGINAL_COLD_COMMIT_ALREADY_DURABLE")
    product=proof(out,ctrl["official_3_block_commits"][0],248)
    live=HERE/"cache_new/MANIFEST.json"
    now=read(live)
    prior=read(match(ctrl["older_committed_cache"]))
    payload=now["payload"]
    match(payload,HERE/"cache_new/payload.json.gz")
    need(now["authority"]==prior["authority"] and payload["sha256"]==prior["payload"]["sha256"]
         and now["expanded_bytes"]==prior["expanded_bytes"],"NEW_DURABLE_CACHE_IDENTICAL_TO_PROVEN_V2")
    result=write(HERE/"COLD_START_RECOVERED_READBACK.json",dict(status="COMMITTED_COLD_BLOCK_AND_SIDECAR_READ_BACK",
           scope="Real private cold worker, no recalculation during its recovery",actual_outer_exit=actual["exit"],
           actual_wall_s=actual["wall_s"],actual_peak_rss=actual["peak_worker_rss"],pid=actual["pid"],
           original_launch=pin(launch),failure=pin(stderr),journal=pin(journal),proof=product,
           cache=dict(export_manifest=pin(live),payload=payload),
           new_cache_bytes=payload["bytes"]+pin(live)["bytes"],
           isolated_product=private_pins(out),
           report_limitation="Original private worker published native block and sidecar, then reporting used a str rather than a Path. Phase sub-timers were not saved; actual outer elapsed survives."))
    print(wire(result).decode())


if __name__=="__main__":
    main()
