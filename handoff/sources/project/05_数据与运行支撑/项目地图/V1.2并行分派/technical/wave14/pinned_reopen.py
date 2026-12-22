"""Reopen the actual measured envelope under the final read-only SHA handoff gate."""
from resource import RUSAGE_SELF,getrusage
from shared import *
from active_cache import ActiveCache
from phase_adapter import identity,anchor_checker,try_restore


def main():
    ctrl=read(HERE/"CONTROL.json")
    req,release,root,_=input_docs()
    result=read(HERE/"HOT.json")
    valid_pin=result["current_snapshot"]
    original_pin=pin(match(valid_pin))
    files=sorted(Path(valid_pin["path"]).parent.iterdir())
    before=[pin(p) for p in files]
    audit(req["calendar"]["path"])
    run,_,codec=deps()
    annual,carrier,request,_,targets,days,_=run.engine("baseline")
    runtime=run.context((annual,carrier,request,root,targets,days,[]))
    api=runtime["api"]
    scope=annual.MATCH.candidate.endpoint_scope(api,runtime["bound"],runtime["prov"],annual.PROFILE)
    store=ActiveCache(HERE/"cache_hot",identity(req,scope,ctrl["frame"],ctrl["kernel"]))
    guard=anchor_checker(HERE/f"native_hot/{ID}",ID,root["binding"],ctrl["expected_first_endpoint"])
    with annual.MATCH.candidate.using_reuse(api,scope) as pool:
        wrong=try_restore(store,guard,ctrl["expected"],ctrl["seed"],pool,codec,expected_sha256="0"*64)
        need(wrong.get("status")=="COLD_FALLBACK" and wrong.get("reason")=="CACHE_HANDOFF_SHA_DRIFT"
             and not pool.trajectories,"NO_ENTRY_ADOPTED_FOR_WRONG_HANDOFF_SHA")
        actual=try_restore(store,guard,ctrl["expected"],ctrl["seed"],pool,codec,expected_sha256=original_pin["sha256"])
        need(actual.get("status")=="HIT" and actual.get("loaded")==3 and len(pool.trajectories)==3,
             "ACTUAL_PINNED_HOT_ENVELOPE_REOPEN")
    need(before==[pin(p) for p in files] and getrusage(RUSAGE_SELF).ru_maxrss<MAX_RSS,
         "READ_ADMISSION_NO_SIDE_EFFECT_OR_LIMIT")
    print(wire(write(HERE/"PINNED_REOPEN.json",dict(status="PASS_ACTUAL_MIGRATED_SNAPSHOT_BEHIND_FINAL_HANDOFF_SHA",
         observed_file=original_pin,read_only_state_preserved=True,scope=actual,wrong_SHA=wrong,
         formulas_recomputed=0,peak_rss=getrusage(RUSAGE_SELF).ru_maxrss))).decode())


if __name__=="__main__":
    main()
