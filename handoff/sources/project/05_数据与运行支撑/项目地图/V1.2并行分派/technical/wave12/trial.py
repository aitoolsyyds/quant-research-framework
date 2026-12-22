"""Original endpoint and scoped checkpoint handoff, in separate private subprocesses."""
from collections import Counter
from pathlib import Path
from resource import RUSAGE_SELF,getrusage
from time import perf_counter

from support import *
from trajectory_cache import InvalidCache, export, publish, restore, signature, durable_link, pack, unpack

CACHE=HERE/"cache"
KERNEL_PINS=HERE/"PRODUCER_CHECKPOINT.json"


def outcome(rt,day,rows,counts):
    frozen=load(HERE/"SEALED_TRUTH.json")["endpoints"][day]
    result=dict(wire_sha256=sha256(b"".join(rt["codec"].fiscal.line(r) for r in rows)).hexdigest(),
        states=dict(Counter(r["status"] for r in rows)),keys=len(rows),
        target_route_pins={src:sorted(digest(r) for r in rows if r["source_id"]==src) for src in SOURCES.values()})
    need(result==frozen,"EXACT_ORIGINAL_ARCHIVED_316_KEYS_VALUES_STATES_CLOCKS_AND_EVIDENCE")
    return dict(result=result,counts=counts)


def make_bad(ref,mode):
    dest=HERE/("cache_"+mode)
    dest.mkdir(exist_ok=True)
    certificate=load(check_pin(ref,CACHE/"MANIFEST.json"))
    data=check_pin(certificate["payload"],CACHE/"payload.json.gz").read_bytes()
    manifest=dest/"MANIFEST.json"
    copy=dest/"payload.json.gz"
    if mode=="corrupt":
        corrupt=bytearray(data)
        corrupt[len(corrupt)//2]^=1
        durable_link(dest,copy,corrupt)
        family=certificate["payload"]|dict(path=str(copy))
    else:
        payload=unpack(data,certificate["expanded_bytes"])
        # Give the changed payload an internally consistent digest, then prove that
        # binding the close bits to the actual independent prefix catches it anyway.
        bits=payload["HT"]["hex_input"]
        payload["HT"]["hex_input"]=("0" if bits[0]!="0" else "1")+bits[1:]
        changed,expanded=pack(payload)
        durable_link(dest,copy,changed)
        certificate["expanded_bytes"]=expanded
        family=pin(copy)
    return save(manifest,certificate|dict(payload=family)),dest


def main():
    mode,*args=sys.argv[1:]
    need(mode in {"producer","restore","rollback","extra_rejections","repeat_publish"},"EXACT_ISOLATED_COMMAND")
    rt=runtime()
    first,next_stage=load(HERE/"PREFIX_PROOF.json")["phase_requests"][:2]
    auth=signature(rt)
    events=[]
    stage=first if mode=="producer" else next_stage
    day=stage["day"]
    captured={}
    stats={}
    trusted=None
    if args:
        trusted=load(KERNEL_PINS)["active_result"]["manifest"]
        need(args==[trusted["sha256"]],"EXACT_PRODUCER_MANIFEST_SHA_EXPECTED")
    if mode=="producer":
        need(not args,"PRIVATE_FIRST_STAGE_ONLY")
        def attach(event,pool):
            if event=="after":
                captured["pool"]=pool
        start=perf_counter()
        rows,counts=endpoint(rt,day,observe=attach)
        stats["kernel_and_full_endpoint_s"]=perf_counter()-start
        evidence=outcome(rt,day,rows,counts)
        need(counts["ht_builds"]==2 and counts["stc_builds"]==1,"OBSERVED_THREE_NEW_KERNEL_TRAJECTORIES")
        start=perf_counter()
        payload=export(captured["pool"],first)
        cache_ref=publish(CACHE,auth,payload)
        need(publish(CACHE,auth,payload)==cache_ref,"IDEMPOTENT_IDENTICAL_PUBLISH")
        stats["cache_authoring_and_replay_s"]=perf_counter()-start
        evidence.update(manifest=cache_ref,payload=load(check_pin(cache_ref))["payload"],anchor_date=day,
                        authority_ref=pin(HERE/"SEALED_TRUTH.json"))
    elif mode in {"restore","rollback"}:
        need(trusted is not None,"CANDIDATE_NEEDS_EXPLICIT_MANIFEST_PIN")
        use,folder=(trusted,CACHE) if mode=="restore" else make_bad(trusted,"corrupt")
        def attach(scoped,pool):
            start=perf_counter()
            try:
                history,audit=restore(use,folder,auth,first,next_stage,scoped,pool)
            except InvalidCache as failure:
                need(mode=="rollback" and "EXACT_PIN" in str(failure),"REJECT_CORRUPT_PAYLOAD_BEFORE_FALLBACK")
                fallback=str(failure)
                events.append(dict(event="CACHE_REFUSED_BEFORE_BUILD",reason=fallback))
                return {}
            finally:
                stats["restore_s"]=perf_counter()-start
            need(mode=="restore","CORRUPTED_CHECKPOINT_MUST_FAIL_CLOSED")
            events.append(dict(event="THREE_VERIFIED_TRAJECTORIES_ADOPTED",prefixes=audit))
            return history
        start=perf_counter()
        rows,counts=endpoint(rt,day,restored=attach)
        stats["checkout_and_full_endpoint_s"]=perf_counter()-start
        evidence=outcome(rt,day,rows,counts)
        if mode=="restore":
            need(not counts.get("ht_builds") and not counts.get("stc_builds")
                 and counts["ht_hits"]==4 and counts["stc_hits"]==1,"DIRECT_OBSERVED_TARGET_HITS_NO_BUILD")
        else:
            need(counts["ht_builds"]==2 and counts["stc_builds"]==1 and events,"CORRUPT_FALLBACK_COLD_REBUILD")
        evidence.update(events=events,manifest=use)
    elif mode=="repeat_publish":
        need(trusted is not None,"COMMAND_REQUIRES_TRUSTED_RECEIPT")
        doc=load(check_pin(trusted,CACHE/"MANIFEST.json"))
        original=check_pin(doc["payload"]).read_bytes()
        payload=unpack(original,doc["expanded_bytes"])
        interrupted=HERE/"cache_interrupted"
        interrupted.mkdir(exist_ok=True)
        target=interrupted/"payload.json.gz"
        durable_link(interrupted,target,original)
        complete=interrupted/"MANIFEST.json"
        need(not complete.exists(),"INTENDED_INTERRUPTION_HAS_NO_COMMIT")
        # One recovered valid copy, no new kernel call. Use exact prior deterministic bytes.
        original_payload_pin=pin(target)
        ref=publish(interrupted,auth,payload)
        need(publish(interrupted,auth,payload)==ref and pin(target)==original_payload_pin,
             "OWNED_INTERRUPTED_PUBLICATION_REUSES_SAME_BYTES")
        lane=rt["lane"]
        api=rt["api"]
        scoped=lane.MATCH.candidate.endpoint_scope(api,rt["bound"],rt["prov"],lane.PROFILE)
        with lane.MATCH.candidate.using_reuse(api,scoped) as pool:
            rebuilt,checked=restore(ref,interrupted,auth,first,next_stage,scoped,pool)
            need(len(rebuilt)==3 and not pool.trajectories,"REOPEN_RECOVERED_OWNED_CHECKPOINT")
        evidence=dict(manifest=ref,payload=original_payload_pin,attempt_repeated=True,kernel_builds=0,
                      recovered_three_entries=checked)
    else:
        need(trusted is not None,"COMMAND_REQUIRES_TRUSTED_RECEIPT")
        lane=rt["lane"]
        api=rt["api"]
        scope=lane.MATCH.candidate.endpoint_scope(api,rt["bound"],rt["prov"],lane.PROFILE)
        route_bad,folder=make_bad(trusted,"wrong_bits")
        with lane.MATCH.candidate.using_reuse(api,scope) as pool:
            def rejection(label,ref,loc,ident,later,expected):
                try:
                    restore(ref,loc,ident,first,later,scope,pool)
                except InvalidCache as exc:
                    need(expected in str(exc) and not pool.trajectories,"CACHE_REFUSAL_WITH_EMPTY_POOL "+str(exc))
                    events.append(dict(case=label,error=str(exc)))
                    return
                raise ValueError("INVALID_CACHE_WAS_ADOPTED "+label)
            rejection("wrong_price_bits_with_valid_file_hash",route_bad,folder,auth,next_stage,"CACHE_PRICE_BITS_NOT_PREFIX")
            altered=auth|dict(calendar=auth["calendar"]|dict(sha256="0"*64))
            rejection("wrong_authority",trusted,CACHE,altered,next_stage,"CACHE_AUTHORITY_OR_SCOPE")
            future=next_stage|dict(records={k:v|dict(bars=v["bars"]+49) for k,v in next_stage["records"].items()})
            rejection("longer_than_saved_boundary",trusted,CACHE,auth,future,"CACHE_SEQUENCE_SCOPE_OR_BOUNDARY")
            beyond=next_stage|dict(records={k:v|dict(seed_index=v["seed_index"]+1) for k,v in next_stage["records"].items()})
            rejection("wrong_seed_origin",trusted,CACHE,auth,beyond,"CACHE_SEQUENCE_SCOPE_OR_BOUNDARY")
            rejection("missing_manifest_after_interruption",trusted,HERE/"cache_never_published",auth,next_stage,"EXACT_PIN")
        evidence=dict(events=events,kernel_builds=0)
    rss=getrusage(RUSAGE_SELF).ru_maxrss
    need(rss<MAX_RSS,"EXPERIMENT_RSS_LIMIT")
    result=save(HERE/(mode.upper()+"_CHECKPOINT.json"),dict(mode=mode,native=N,day=day,timing=stats,
         process_peak_rss=rss,active_result=evidence,terminal="PASS",shared_lock_used=False))
    print(wire(result).decode())


if __name__=="__main__":
    main()
