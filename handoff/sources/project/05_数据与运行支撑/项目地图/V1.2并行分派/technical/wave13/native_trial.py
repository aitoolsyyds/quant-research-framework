"""Project native producer, run for one new block with its genuine prior commits."""
from pathlib import Path
from resource import RUSAGE_SELF,getrusage
import shutil
import sys
from time import perf_counter,process_time

from shared import *

CASES={"cold_start":("common",248),"cold_244":("cold",244),"hot_244":("cached",244),
       "damaged_240":("cold",240),"older_240":("cached",240)}


def body_bytes(pins):
    return sum(ref["bytes"] for ref in pins.values())


def copy(source,dest):
    with source.open("rb") as it,dest.open("xb") as out:
        shutil.copyfileobj(it,out)


def adopted_files(output,old):
    if output.exists():
        return
    folder=output/str(ID)
    dest=folder/"source_frame"
    dest.mkdir(parents=True)
    if old is None:
        for name in ("window.parquet","window_manifest.json","BOUNDARY.json"):
            copy(SOURCE/name,dest/name)
        need(pin(dest/"window.parquet")["sha256"]==pin(SOURCE/"window.parquet")["sha256"],"EXACT_FRAME_CLONE")
        return
    src=old/str(ID)
    for f in sorted((src/"source_frame").iterdir()):
        copy(f,dest/f.name)
    copy(old/"SCOPE.json",output/"SCOPE.json")
    coord=folder/"coordinate_window.parquet"
    copy(src/"coordinate_window.parquet",coord)
    old_d=src/"block_248"
    old_doc=read(old_d/"COMMIT.json")
    new_d=folder/"block_248"
    new_d.mkdir()
    rewritten={}
    for table,ref in old_doc["tables"].items():
        p=match(ref,old_d/(table+".parquet"))
        new=new_d/p.name
        copy(p,new)
        rewritten[table]=pin(new)
    write(new_d/"COMMIT.json",old_doc|dict(window=pin(coord),tables=rewritten))


def route_cache(case,scope,auth,cache,ctrl):
    if case=="hot_244":
        d=HERE/"cache_new"
        return read(HERE/"COLD_START_RECOVERED_READBACK.json")["cache"]["export_manifest"],d
    if case=="older_240":
        d=W12/"cache"
        return ctrl["older_committed_cache"],d
    if case!="damaged_240":
        return None,None
    # Only test-owned cache artifacts. The old-format header is deliberately not trusted for execution.
    good=ctrl["older_committed_cache"]
    original=read(match(good))
    source=match(original["payload"])
    directory=scope/"bad_cache"
    directory.mkdir()
    dest=directory/"payload.json.gz"
    data=bytearray(source.read_bytes())
    data[len(data)//2]^=1
    cache.durable_link(directory,dest,data)
    stale=scope/"obsolete_cache"
    stale.mkdir()
    legacy=original|dict(schema="PRICE265_RECURSIVE_PREFIX_CHECKPOINT_CANDIDATE_V1")
    write(stale/"MANIFEST.json",legacy)
    future=original|dict(payload=original["payload"]|dict(path=str(dest)))
    return write(directory/"MANIFEST.json",future),directory


def proof(output,expected,off):
    new=output/str(ID)/f"block_{off}"/"COMMIT.json"
    after=read(new)
    before=read(match(expected,ORIGINAL/f"block_{off}"/"COMMIT.json"))
    fields=("binding","canonical","dates","native","keys","states")
    need(all(after[k]==before[k] for k in fields),"ORIGINAL_NATIVE_COMPACT_FIELDS")
    need(len(after["tables"])==len(before["tables"])==7,"EXACT_COMPACT_7_TABLES")
    digests={}
    for name,referred in after["tables"].items():
        check=match(referred,new.parent/(name+".parquet"))
        old=before["tables"][name]
        need(referred["sha256"]==old["sha256"] and referred["bytes"]==old["bytes"],"PARQUET_PHYSICAL_DRIFT "+name)
        digests[name]=referred["sha256"]
    return dict(commit=pin(new),old_commit=expected,canonical=after["canonical"],parquet_sha256=digests,
                keys=after["keys"],states=after["states"],dates=after["dates"])


def main():
    case,=sys.argv[1:]
    which,off=CASES[case]
    starts=perf_counter()
    control=read(HERE/"CONTROL.json")
    prefixes=read(HERE/"BLOCK_PREFIXES.json")["stages"]
    opts=HERE/"attempts"/case
    opts.mkdir(parents=True)
    accessed=audit(control["calendar"]["path"])
    original,support,cache=setup()
    _,_,req,_,targets,days,_=original.engine("baseline")
    import native_lane
    need(native_lane.__file__==control["wrapper"]["path"],"PRIVATE_NATIVE_DRIVER")
    directories=HERE/"products"
    output=directories/which
    prep_start=perf_counter()
    adopted_files(output,None if which=="common" else directories/"common")
    initial=private_pins(output)
    clone_time=perf_counter()-prep_start
    prior=(248,244,240)[:OFFSETS.index(off)]
    need({p.name for p in (output/str(ID)).glob("block_*")}=={f"block_{v}" for v in prior},"REAL_STARTING_PREFIX")
    reports={}
    def observer(stage,pool,api,cal,obs,opening,windows,boundary,provenance,offset):
        need(offset==off,"ONE_REAL_COMMIT_ONLY")
        if stage=="opened":
            if case not in {"hot_244","older_240","damaged_240"}:
                return
            auth=cache.signature(dict(lane=native_lane,api=api,req=req))
            fixture_start=perf_counter()
            manifest,dir_=route_cache(case,opts,auth,cache,control)
            reports["paired_fixture_setup_wall_s"]=perf_counter()-fixture_start
            reports["candidate_manifest"]=manifest
            if case=="damaged_240":
                stale=opts/"obsolete_cache"
                try:
                    cache.restore(pin(stale/"MANIFEST.json"),stale,auth,prefixes["248"],prefixes[str(off)],pool.scope,pool)
                except cache.InvalidCache as exc:
                    need("CACHE_AUTHORITY_OR_SCOPE" in str(exc) and not pool.trajectories,"OBSOLETE_SCHEMAS_ARE_NEVER_IMPORTED")
                    reports["obsolete_schema_refusal"]=str(exc)
                else:
                    raise ValueError("OBSOLETE_SCHEMA_SHOULD_FAIL")
            now=perf_counter()
            try:
                values,info=cache.restore(manifest,dir_,auth,prefixes["248"],prefixes[str(off)],pool.scope,pool)
            except cache.InvalidCache as err:
                need(case=="damaged_240" and "EXACT_PIN" in str(err) and not pool.trajectories,"REJECT_BEFORE_COLD_REBUILD")
                reports["corrupt_cache_refusal"]=str(err)
            else:
                need(case!="damaged_240" and len(values)==3,"EXACT_THREE_NATIVES_TRAJECTORIES")
                pool.trajectories.update(values)
                reports["restored_prefixes"]=info
            reports["read_verify_cache_wall_s"]=perf_counter()-now
        elif stage=="committed":
            reports["trajectory_counts"]=dict(pool.counts)
            now=perf_counter()
            if case=="cold_start":
                auth=cache.signature(dict(lane=native_lane,api=api,req=req))
                reports["export_manifest"]=cache.publish(HERE/"cache_new",auth,cache.export(pool,prefixes["248"]))
                reports["verify_snapshot_and_write_cache_wall_s"]=perf_counter()-now

    native_wall=perf_counter()
    native_cpu=process_time()
    result=native_lane.run(req,output,appointments=targets["appointments"],targets={ID:days},stop_after=1,observe=observer)
    native_duration=perf_counter()-native_wall
    cpu_duration=process_time()-native_cpu
    need(result==dict(complete=False,published=1,keys=(len(prior)+1)*1264,opens=[]),"BOUND_ONE_BLOCK")
    final=private_pins(output)
    need(all(final[k]==v for k,v in initial.items()),"ALREADY_COMMITTED_FILE_MUTATION")
    added=sorted(set(final)-set(initial))
    block_proof=proof(output,control["official_3_block_commits"][OFFSETS.index(off)],off)
    count=reports["trajectory_counts"]
    if case in {"hot_244","older_240"}:
        need(count.get("ht_builds",0)==count.get("stc_builds",0)==0 and count["ht_hits"]==16
             and count["stc_hits"]==4,"ATTESTED_REAL_FULL_BLOCK_NO_TARGET_REBUILD")
    else:
        need(count["ht_builds"]==2 and count["stc_builds"]==1,"THREE_WORKER_COLD_BUILDS")
    rss=getrusage(RUSAGE_SELF).ru_maxrss
    need(rss<MAX_RSS,"ORIGINAL_RSS_LIMIT")
    prepared=read(match(control["request"]))["parts"]
    need(not set(accessed)&{p["path"] for p in prepared},"NEW_RAW_PREPARED_DATA_READ")
    added_cache=body_bytes(private_pins(HERE/"cache_new")) if case=="cold_start" else 0
    result_ref=write(opts/"RESULT.json",dict(case=case,block=off,old_commits=len(prior),new_keys=1264,trusted_prefix_keys_before=len(prior)*1264,
        native_wall_s=native_duration,pid=os.getpid(),native_cpu_s=cpu_duration,wall_with_clone_and_compact_scan_s=perf_counter()-starts,
        sandbox_clone_wall_s=clone_time,native_result=result,proof=block_proof,cache=reports,peak_worker_rss=rss,
        output_new_files=[final[k] for k in added],new_native_files_bytes=sum(final[k]["bytes"] for k in added),new_cache_bytes=added_cache,
        source_bodies_observed=sorted(set(accessed)),no_prepared_price_body_read=True,production_lock_used=False))
    print(wire(result_ref).decode())


if __name__=="__main__":
    main()
