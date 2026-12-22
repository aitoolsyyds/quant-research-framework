"""Normal original annual runner on 48 already-accepted blocks, then 12 new blocks."""
from resource import RUSAGE_SELF,getrusage
from time import perf_counter,process_time
from shared import *


def main():
    begin=perf_counter()
    req,rel,root,native=input_docs()
    approved={NATIVE/"coordinate_window.parquet"}
    for ref in native["blocks"][:PREFIX]:
        cm=read(match(ref))
        approved.update(Path(r["path"]) for r in cm["tables"].values())
    reads=audit(req["calendar"]["path"],extra_body=approved)
    base,_,_ = deps()
    annual,carrier,bound,_,targets,days,_ = base.engine("baseline")
    need(bound==req and pin(Path(annual.__file__))==rel["revised_lane"],"UNMODIFIED_BASELINE_ANNUAL_LANE")
    out=HERE/"native_baseline"
    copy_start=perf_counter()
    clone_prefix(out,PREFIX,root,native)
    baseline=tree_pins(out)
    copy_elapsed=perf_counter()-copy_start
    start=perf_counter()
    cpu=process_time()
    result=annual.run(req,out,appointments=targets["appointments"],targets={ID:days},stop_after=NEXT)
    phase=perf_counter()-start
    cpu=process_time()-cpu
    need(result==dict(complete=False,published=12,keys=75840,opens=[]),"EXACT_12_NATIVE_BASELINE")
    after=tree_pins(out)
    need(all(after[k]==v for k,v in baseline.items()),"ORIGINAL_PREFIX_NOT_MUTATED")
    refs=[compare_block(out,off,native) for off in OFFSETS[PREFIX:PREFIX+NEXT]]
    resource=getrusage(RUSAGE_SELF).ru_maxrss
    need(resource<MAX_RSS,"ORIGINAL_RSS_CAP")
    journal,=out.glob("RUN_*.jsonl")
    print(wire(write(HERE/"BASELINE.json",dict(status="PASS_ORIGINAL_NO_CACHE_48_PLUS_12",
          pid=os.getpid(),cold_elapsed_before_verification_s=phase,worker_cpu_s=cpu,clone_wall_s=copy_elapsed,
          worker_wall_s=perf_counter()-begin,peak_rss=resource,original_annual=rel["revised_lane"],result=result,
          sealed_quote_bodies_outside_snapshot=0,observed_body_paths=sorted(set(reads)),journal=pin(journal),new_blocks=refs))).decode())


if __name__=="__main__":
    main()
