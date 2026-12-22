"""Low-overhead timed calls on one sealed production endpoint (separate from A/B)."""
import sys
from collections import defaultdict
from resource import RUSAGE_SELF,getrusage
from time import perf_counter,process_time

from common import *
from run import calc,context,engine


def main():
    audit(load(HERE/"MANIFEST.json")["calendar"]["path"])
    c=context(engine("baseline"))
    api=c["api"]
    recursive=api.engine.recursive
    original_prepare=api.prepare
    original_evaluate=recursive.evaluate
    prepare=[]
    evaluate=defaultdict(lambda:dict(wall_s=0.0,calls=0))

    def capture_prepare(native,calendar,*args,**kwargs):
        begin=perf_counter()
        try:
            return original_prepare(native,calendar,*args,**kwargs)
        finally:
            prepare.append(dict(sessions=len(calendar),wall_s=perf_counter()-begin))

    def capture_evaluate(record,*args,**kwargs):
        begin=perf_counter()
        try:
            return original_evaluate(record,*args,**kwargs)
        finally:
            source=record.get("source_id") or record.get("canonical_name") or record.get("name")
            need(isinstance(source,str) and bool(source),"RECURSIVE_SOURCE_ATTRIBUTION_FIELD")
            evidence=evaluate[source]
            evidence["calls"]+=1
            evidence["wall_s"]+=perf_counter()-begin

    api.prepare=capture_prepare
    recursive.evaluate=capture_evaluate
    start=perf_counter()
    cpu=process_time()
    try:
        rows,cache=calc(c,c["days"][-1])
    finally:
        api.prepare=original_prepare
        recursive.evaluate=original_evaluate
    secs=perf_counter()-start
    cpu_used=process_time()-cpu
    need(len(rows)==316 and len(prepare)==3 and sum(v["calls"] for v in evaluate.values())<=77,
         "FULL_NATIVE_ENDPOINT_ATTRIBUTION_WORK")
    answer=c["codec"].fiscal.line
    ref=save(HERE/"ATTRIBUTION.json",dict(method="Monotonic timer around actual B56 prepare and B28 recursive.evaluate; not a benchmark",
        endpoint=c["days"][-1],keys=len(rows),wall_s=secs,cpu_s=cpu_used,wire_digest=sha256(b"".join(answer(row) for row in rows)).hexdigest(),
        preparations=prepare,recursive_rank=sorted(evaluate.items(),key=lambda row:-row[1]["wall_s"]),
        recursive_total_s=sum(v["wall_s"] for v in evaluate.values()),cache=cache,
        process_peak_rss=getrusage(RUSAGE_SELF).ru_maxrss,normal_production_used=False))
    print(raw(ref).decode())


if __name__=="__main__":
    main()
