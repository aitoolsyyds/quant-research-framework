"""One subprocess performs one bounded native calculation or sealed profiling call."""
from collections import Counter
import cProfile
from datetime import date,datetime,timedelta
from pathlib import Path
from pstats import Stats
from resource import getrusage,RUSAGE_SELF
import shutil
import sys
from time import perf_counter,process_time

from common import *


def engine(edition):
    manifest=load(HERE/"MANIFEST.json")
    entries=[V3/"engine",PIPE/"tech265_capacity_checkpoint_wire_v2",PIPE/"technical_adapter/price265_full_native_adapter_v1"]
    if edition=="candidate":
        entries.insert(0,HERE/"candidate")
        checked(manifest["isolated_static_carrier"])
    sys.path[:0]=[str(x) for x in entries]
    import annual_lane
    import carrier
    req,release,root,targets,days,commits=scoped()
    base=checked(manifest["patched_batch" if edition=="candidate" else "original_batch"])
    need(Path(carrier.BASE)==base and str(annual_lane.__file__)==manifest["annual_entry"]["path"],"ACTUAL_ARCH_REGISTERED")
    req=req | dict(code=req["code"]|dict(batch=pin(base)))
    return annual_lane,carrier,req,root,targets,days,commits


def sandbox_copy(source,dest):
    with source.open("rb") as stream,dest.open("xb") as out:
        shutil.copyfileobj(stream,out)


def application(yr,edition,scope,mode):
    lane,carrier,req,root,targets,days,commits=yr
    out=scope/"output"
    out.mkdir()
    dest=out/str(NATIVE)
    frame=dest/"source_frame"
    frame.mkdir(parents=True)
    for name in ("window.parquet","window_manifest.json","BOUNDARY.json"):
        sandbox_copy(SOURCE/name,frame/name)
    # Original native binding and immutable source metadata remain identical.
    if mode=="resume":
        # Reuse the previous private block, with its own bound coordinates. No official Parquet is opened.
        prev=HERE/"runs"/("block_"+edition)/"output"/str(NATIVE)
        coordinate=dest/"coordinate_window.parquet"
        sandbox_copy(prev/"coordinate_window.parquet",coordinate)
        ref=prev/"block_248/COMMIT.json"
        commit=load(ref)
        target=dest/"block_248"
        target.mkdir()
        tables={}
        for kind,val in commit["tables"].items():
            old=checked(val,ref.parent/(kind+".parquet"))
            path=target/old.name
            sandbox_copy(old,path)
            tables[kind]=pin(path)
        save(target/"COMMIT.json",commit|dict(window=pin(coordinate),tables=tables))
    clock=perf_counter()
    cpu=process_time()
    selected={NATIVE:days}
    result=lane.run(req,out,appointments=targets["appointments"],targets=selected,stop_after=1)
    secs=perf_counter()-clock
    cpu_secs=process_time()-cpu
    offset=248 if mode=="block" else 244
    old=checked(commits[0 if offset==248 else 1],FROZEN_OUT/str(NATIVE)/f"block_{offset}/COMMIT.json")
    expected=load(old)
    new=load(dest/f"block_{offset}/COMMIT.json")
    need(result["published"]==1 and result["keys"]==(1264 if mode=="block" else 2528)
         and result["opens"]==[] and result["complete"] is False and not(out/"READY.json").exists(),
         "ONE_BLOCK_ISOLATED_NATIVE_STAGE")
    fields=("dates","states","keys","canonical","binding","native")
    need(all(expected[k]==new[k] for k in fields),"NATIVE_CANONICAL_CLOCK_OR_VALUE_DRIFT")
    table_hashes={}
    for kind,v in new["tables"].items():
        need(v["sha256"]==expected["tables"][kind]["sha256"] and v["bytes"]==expected["tables"][kind]["bytes"],
             "PARQUET_MEMBER_BYTES_DRIFT "+kind)
        checked(v,dest/f"block_{offset}"/(kind+".parquet"))
        table_hashes[kind]=v["sha256"]
    journals=list(out.glob("RUN_*.jsonl"))
    need(len(journals)==1,"OWNED_ANNUAL_JOURNAL")
    events=[load_line for line in journals[0].read_bytes().splitlines() if (load_line:=json.loads(line))]
    need([e["event"] for e in events]==["START","BLOCK_COMMITTED","SYNTHETIC_INTERRUPT_AFTER_COMMIT"],
         "NO_EXTRA_NATIVE_COMPUTE_OR_PRICE_BODY_OPEN")
    return dict(result=result,offset=offset,comparison=dict(canonical=new["canonical"],parquet=table_hashes,states=new["states"],
                 published_reference=pin(old)),timed_wall_s=secs,timed_cpu_s=cpu_secs,events=pin(journals[0]))


def context(yr):
    lane,base,req,root,targets,days,_=yr
    batch,codec,rt,_=base.runtime(req)
    model=load(HERE/"MANIFEST.json")["v3_release"]
    expected=load(checked(model))["c39"]
    checked(expected,Path(rt[2].engine.finite.__file__))
    core,plan,api,bridge,checkpoint,sources=rt
    ns=base.obj(req["native_index"])
    begin,_=ns["accepted_range"]
    last=days[-1]
    bound_doc=load(SOURCE/"BOUNDARY.json")
    bound=lane.PRODUCER.D74Boundary(**bound_doc["boundary"])
    raw_source,_=checkpoint.load(SOURCE,root["binding"]|dict(native=NATIVE,end=last))
    cal=[row for row in core.as_sessions(base.consume(req["calendar"],2<<20)) if begin<=row["date"]<=last]
    observed,opening=bridge.cache_rows(raw_source[NATIVE],NATIVE,(cal[0]["date"],last),api,origin=api.origin)
    prov=dict(origin=api.origin,snapshot=req["snapshot"],calendar_id=api.origin_prefix+"CAL_"+req["calendar"]["sha256"],
              open_projection_sha=req["native_index"]["sha256"],
              base_supply_sha=req.get("frozen_source_input_sha256",req["input_manifest_sha256"]))
    routes=[s for s in sources if s not in api.engine.seeds]
    recursive=[s for s in sources if s in api.engine.seeds]
    lookup={a["observation_session"]:a for a in targets["appointments"]}
    need(len(routes)==188 and len(recursive)==77 and len(cal)>3000,"EXACT_NATIVE_PRODUCTION_SCOPE")
    return dict(lane=lane,base=base,req=req,batch=batch,codec=codec,rt=rt,core=core,plan=plan,api=api,
                cal=cal,observed=observed,opening=opening,prov=prov,bound=bound,windows=bound_doc["windows"],
                routes=routes,recursive=recursive,lookup=lookup,days=days)


def calc(c,day,*,case=None,finite_only=False):
    lane,api=c["lane"],c["api"]
    recalc=lane.PRODUCER.recursive_dispatch(c["base"])
    scope=lane.MATCH.candidate.endpoint_scope(api,c["bound"],c["prov"],lane.PROFILE)
    with lane.MATCH.candidate.using_reuse(api,scope) as pool:
        view,slots,visible,opens=lane.PRODUCER.clip(c["bound"],c["cal"],c["observed"],c["opening"],c["windows"],day)
        pool.require_scope(lane.MATCH.candidate.endpoint_scope(api,view,c["prov"],lane.PROFILE))
        if case:
            from copy import deepcopy
            key=date.fromisoformat(day)
            visible[key]=deepcopy(visible[key])
            if case=="missing":
                visible[key]["values"]["close"]=None
                visible[key]["observed_null"].append("close")
            elif case=="late":
                late=datetime.fromisoformat(c["lookup"][day]["score_at"])+timedelta(seconds=1)
                visible[key]["assumed_available_at"]=late.isoformat()
        runner=c["batch"].NativePrefix(c["rt"],NATIVE,slots,visible,opens,c["prov"])
        rows=runner.rows([c["lookup"][day]],[day],c["routes"])
        if not case and not finite_only:
            rows.extend(recalc(api,view,slots,visible,opens,c["prov"],[c["lookup"][day]],c["recursive"],
                               stc_profile=lane.PRODUCER.STC_PROFILE))
        c["core"].validate_rows(rows,c["plan"],{})
        ordered=sorted(rows,key=lambda row:tuple(row[k] for k in lane.KEY))
        catalog={(r["source_id"],v) for r in c["plan"]["sources"]
                 if (not case and not finite_only) or r["source_id"] in c["routes"] for v in r["components"]}
        need({tuple(row[k] for k in lane.KEY) for row in ordered}==lane.expected_grid(catalog,NATIVE,[day]),
             "EXACT_FULL_DAILY_KEY_GRID")
        need(len(ordered)==(209 if case or finite_only else 316) and all(row["actual_published_at"] is None and
             row["actual_available_at"] is None for row in ordered),"FROZEN_CLOCK_AND_EXACT_WORK")
        return ordered,dict(pool.counts)


def endpoint(yr,edition,scope,mode):
    c=context(yr)
    day=c["days"][-1]
    profiler=cProfile.Profile() if mode in {"profile","profile_finite"} else None
    finite_only=mode in {"endpoint","profile_finite","warm"}
    if mode=="warm":
        calc(c,c["days"][-2],finite_only=True)
    wall=perf_counter()
    cpu=process_time()
    if profiler:
        profiler.enable()
    rows,cache=calc(c,day,finite_only=finite_only)
    if profiler:
        profiler.disable()
    measured=perf_counter()-wall
    cpu_used=process_time()-cpu
    answer=c["codec"].fiscal.line
    trace=sha256(b"".join(answer(row) for row in rows)).hexdigest()
    summary=dict(date=day,keys=len(rows),canonical=trace,states=dict(Counter(row["status"] for row in rows)),
                 fixed_scope_cache=cache,timed_wall_s=measured,timed_cpu_s=cpu_used)
    if profiler:
        data=scope/"functions.pstats"
        profiler.dump_stats(data)
        stats=Stats(str(data))
        ranking=sorted(stats.stats.items(),key=lambda row:-row[1][3])[:45]
        names=("prepare","clip","calculate","validate_rows","get","binding","read_committed","digest")
        watched=[(location,times) for location,times in stats.stats.items() if location[2] in names and
                 (str(ROOT) in location[0] or location[2]=="clip")]
        summary["profile"]=dict(total_seconds=stats.total_tt,stats_file=pin(data),
            top_cumulative=[dict(function=f,primitive_calls=v[0],calls=v[1],self_s=v[2],cumulative_s=v[3]) for f,v in ranking],
            watched=[dict(function=f,primitive_calls=v[0],calls=v[1],self_s=v[2],cumulative_s=v[3]) for f,v in watched])
    return summary


def boundary_cases(yr):
    c=context(yr)
    day="2010-12-03"
    out={}
    for case in ("missing","late"):
        rows,_=calc(c,day,case=case)
        std,=(row for row in rows if row["source_id"]=="QLIB::STD")
        need(std["raw"] is None and std["status"] in {"SOURCE_NULL","HELD"},"EXPECTED_STD_SUPPRESSION")
        out[case]=dict(keys=len(rows),status=std["status"],reasons=std["reason_codes"],
                       canonical=sha256(b"".join(c["codec"].fiscal.line(row) for row in rows)).hexdigest())
    # Test the skipped optimization path using two actual dates and finite groups only.
    day2="2010-12-06"
    chosen=[day,day2]
    view,cal,obs,opens=c["lane"].PRODUCER.clip(c["bound"],c["cal"],c["observed"],c["opening"],c["windows"],day2)
    runner=c["batch"].NativePrefix(c["rt"],NATIVE,cal,obs,opens,c["prov"])
    days=runner.rows([c["lookup"][d] for d in chosen],chosen,c["routes"])
    need(len(days)==418,"TWO_ENDPOINTS_REQUIRE_ORIGINAL_SEPARATE_QLIB_PATH")
    out["multiple_endpoints"]=dict(keys=len(days),
        canonical=sha256(b"".join(c["codec"].fiscal.line(row) for row in days)).hexdigest())
    return out


def main():
    mode,edition,name=sys.argv[1:]
    need(mode in {"profile","profile_finite","endpoint","warm","block","resume","cases"} and edition in {"baseline","candidate"}
         and name.replace("_","").isalnum(),"EXACT_BENCHMARK_ARGS")
    scope=HERE/"runs"/name
    scope.mkdir(parents=True)
    audit(load(HERE/"MANIFEST.json")["calendar"]["path"])
    yr=engine(edition)
    if mode in {"block","resume"}:
        result=application(yr,edition,scope,mode)
    elif mode=="cases":
        result=boundary_cases(yr)
    else:
        result=endpoint(yr,edition,scope,mode)
    rss=getrusage(RUSAGE_SELF).ru_maxrss
    need(rss<MAX_RSS,"LOW_RESOURCE_RSS_CAP")
    print(raw(save(scope/"RESULT.json",dict(mode=mode,edition=edition,data=result,peak_rss=rss,
           outputs_written_only_in_scope=True,locked_production=False))).decode(),flush=True)


if __name__=="__main__":
    main()
