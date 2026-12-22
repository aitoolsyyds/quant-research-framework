"""Candidate path: immutable prefix, scoped active cache and unchanged native compute."""
from resource import RUSAGE_SELF,getrusage
import stat
from time import perf_counter,process_time
from shared import *
from active_cache import ActiveCache
from phase_adapter import identity,committed_anchor,anchor_checker,try_restore,publish_pool


def main():
    mode,=sys.argv[1:]
    need(mode in {"hot","bad"},"EXACT_STAGE_CASE")
    started=perf_counter()
    req,rel,root,native=input_docs()
    ctrl=read(HERE/"CONTROL.json")
    permitted={NATIVE/"coordinate_window.parquet",Path(ctrl["v2_payload"]["path"])}
    for ref in native["blocks"][:PREFIX]:
        com=read(match(ref))
        permitted.update(Path(v["path"]) for v in com["tables"].values())
    namespace=HERE/("cache_"+mode)
    lease=namespace/str(ID)/req["year"]/"writer.lock"
    reads=audit(req["calendar"]["path"],extra_body=permitted,private_lock=(lease,))
    run,support,codec=deps()
    annual,carrier,bound,_,targets,days,_=run.engine("baseline")
    need(bound==req and pin(Path(annual.__file__))==rel["revised_lane"],"EXACT_NATIVE_BASELINE_SOURCE")
    import candidate_annual
    match(ctrl["isolated_annual"],Path(candidate_annual.__file__))
    ctx=run.context((annual,carrier,bound,root,targets,days,[]))
    scope=annual.MATCH.candidate.endpoint_scope(ctx["api"],ctx["bound"],ctx["prov"],annual.PROFILE)
    expected_identity=identity(req,scope,ctrl["frame"],ctrl["kernel"])
    store=ActiveCache(namespace,expected_identity)
    out=HERE/("native_"+mode)
    copy_start=perf_counter()
    clone_prefix(out,PREFIX,root,native)
    baseline=tree_pins(out)
    clone_time=perf_counter()-copy_start
    seeded_start=perf_counter()
    old=read(match(ctrl["v2_cache"],W12/"cache/MANIFEST.json"))
    need(old["schema"]==codec.REVISION and old["authority"]==codec.signature(ctx)
         and old["payload"]==ctrl["v2_payload"],"LEGACY_PROVEN_V2_AUTHORITY")
    data=match(old["payload"],W12/"cache/payload.json.gz").read_bytes()
    folder=out/str(ID)
    anchor=committed_anchor(folder,248,ID,root["binding"])
    publication=store.publish(anchor=anchor,verify_anchor=anchor_checker(folder,ID,root["binding"]),
                              payload=data,expanded_bytes=old["expanded_bytes"])
    seeded=pin(store.active)
    if mode=="bad":
        with store.active.open("r+b") as stream:
            stream.seek(-1,os.SEEK_END)
            b=stream.read(1)
            stream.seek(-1,os.SEEK_END)
            stream.write(bytes([b[0]^1]))
            stream.flush()
            os.fsync(stream.fileno())
    seeded_seconds=perf_counter()-seeded_start
    del ctx,data
    details={}
    def observe(state,pool,folder,binding,day):
        need(day in days and binding==root["binding"],"REAL_NATIVE_BOUNDARY")
        if state=="first_miss":
            need(day==ctrl["expected_first_endpoint"],"EXACT_FIRST_NEW_NATIVE_ENDPOINT")
            clock=perf_counter()
            details["cache_read"]=try_restore(store,anchor_checker(folder,ID,binding,day),
                                               ctrl["expected"],ctrl["seed"],pool,codec,expected_sha256=seeded["sha256"])
            details["read_elapsed_s"]=perf_counter()-clock
        else:
            details["counts"]=dict(pool.counts)
            if mode=="bad":
                first_off=OFFSETS[PREFIX]
                exact=committed_anchor(folder,first_off,ID,binding)
                details["replacement"]=publish_pool(store,pool,ctrl["expected"],exact,
                                                    anchor_checker(folder,ID,binding),codec)
    selected=NEXT if mode=="hot" else 1
    clock=perf_counter()
    cpu=process_time()
    result=candidate_annual.run(req,out,appointments=targets["appointments"],targets={ID:days},
                               stop_after=selected,cache_probe=observe)
    elapsed=perf_counter()-clock
    cpu=process_time()-cpu
    need(result==dict(complete=False,published=selected,keys=(PREFIX+selected)*1264,opens=[]),"EXACT_PRIVATE_NATIVE_REOPEN")
    after=tree_pins(out)
    need(all(after[k]==v for k,v in baseline.items()),"PREFIX_IMMUTABLE")
    proof=[compare_block(out,off,native) for off in OFFSETS[PREFIX:PREFIX+selected]]
    count=details["counts"]
    if mode=="hot":
        need(details["cache_read"]["status"]=="HIT" and count.get("ht_hits")==4*4*selected and count.get("stc_hits")==4*selected
             and count.get("ht_builds",0)==count.get("stc_builds",0)==0 and pin(store.active)==seeded,
             "FULL_STAGE_CACHE_HITS_WITHOUT_REBUILD_OR_WRITE")
    else:
        need(details["cache_read"]["status"]=="COLD_FALLBACK" and "CACHE_PAYLOAD_DRIFT" in details["cache_read"]["reason"]
             and count["ht_builds"]==2 and count["stc_builds"]==1 and details["replacement"]["changed"]
             and store.active.exists() and not store.staged.exists(),"CORRUPT_COLD_EQUIVALENCE_AND_REPLACEMENT")
        header,_=store.read(verify_anchor=anchor_checker(folder,ID,root["binding"]))
        need(header["producer_anchor"]["offset"]==OFFSETS[PREFIX],"RECOVERED_VALID_STAGE_CACHE")
    stat=getrusage(RUSAGE_SELF).ru_maxrss
    need(stat<MAX_RSS,"PRIVATE_ACTIVE_CACHE_WORKER_MEMORY_CAP")
    files=sorted(p.name for p in store.path.iterdir())
    need(files==["CURRENT.cache","writer.lock"],"ONE_COMMITTED_SNAPSHOT_NO_PENDING")
    journal,=out.glob("RUN_*.jsonl")
    print(wire(write(HERE/(mode.upper()+".json"),dict(status="PASS_NATIVE_PHASE_"+mode.upper(),pid=os.getpid(),result=result,
        elapsed_s=elapsed,worker_cpu_s=cpu,full_wall_s=perf_counter()-started,clone_wall_s=clone_time,seed_wall_s=seeded_seconds,
        peak_rss=stat,new_blocks=proof,cache=details,cache_seed=publication,current_snapshot=pin(store.active),
        cache_directory_members=files,observed_body_paths=sorted(set(reads)),journal=pin(journal)))).decode())


if __name__=="__main__":
    main()
