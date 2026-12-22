"""Production candidate: checked active cache adapter with cold fallback."""
from hashlib import sha256
from pathlib import Path
import re

from active_cache import ActiveCache, CacheMiss, guard
from shared import pin,read,sha,wire

SEED_FIELD_NAMES=("native","namespace","origin","prepared_snapshot","calendar_id","role","profile")


def identity(request,scope,frame,kernel):
    return dict(native=scope.native,year=request["year"],bucket=request["bucket"],
      request_sha=sha(wire(request)),target_sha256=request["target_sha256"],
      input_manifest_sha256=request["input_manifest_sha256"],calendar=request["calendar"],
      provenance={name:getattr(scope,name) for name in SEED_FIELD_NAMES},source_frame=frame,
      kernel=kernel)


def committed_anchor(folder,offset,expected_native,expected_binding):
    path=folder/f"block_{offset:03}"/"COMMIT.json"
    row=read(path)
    guard(row["native"]==expected_native and row["binding"]==expected_binding
          and row["keys"]==4*316 and len(row["tables"])==7 and row["dates"],"INVALID_NATIVE_BLOCK_ANCHOR")
    return dict(offset=offset,through=row["dates"][-1],canonical=row["canonical"],
                commit_sha256=pin(path)["sha256"],native=expected_native)


def anchor_checker(folder,expected_native,binding,requested_day=None):
    def verify(anchor):
        try:
            off=anchor["offset"]
            guard(type(off) is int and 0<=off and off%4==0,"BAD_CACHE_ANCHOR_OFFSET")
            if requested_day is not None:
                guard(anchor["through"]>requested_day,"CACHED_TRAJECTORY_END_MUST_EXCEED_REQUEST")
            return anchor==committed_anchor(folder,off,expected_native,binding)
        except (OSError,TypeError,ValueError,KeyError):
            return False
    return verify


def restore_pool(store,verify_anchor,expected,seed,pool,codec,*,expected_sha256):
    guard(type(expected_sha256) is str and len(expected_sha256)==64,"CACHE_HANDOFF_SHA_REQUIRED")
    header,data=store.read(verify_anchor=verify_anchor,expected_sha256=expected_sha256)
    payload=codec.unpack(data,header["expanded_bytes"])
    guard(set(payload)=={"HT","MAMA","STC"} and not pool.trajectories,"CACHE_EXACT_ROUTE_SET")
    bounds=pool.rt.named("STC_kernel").Bound
    additions={}
    for label,obj in payload.items():
        old=seed[label]
        new=expected[label]
        key=tuple(obj["scope"])
        guard(list(key)==old["scope"]==new["scope"] and old["seed"]==new["seed"]
              and old["seed_index"]==new["seed_index"] and new["bars"]<old["bars"] and
              header["producer_anchor"]["through"]==old["terminal_session"],"CACHE_NATIVE_START_OR_TRUNCATION")
        guard(key[:3]==(f'SHARADAR:{pool.scope.native}',pool.scope.prepared_snapshot,pool.scope.calendar_id)
              and key[-1]==old["seed_index"],"CACHE_TYPED_POOL_SCOPE")
        inputs=bytes.fromhex(obj["hex_input"])
        nbytes=8*new["bars"]
        guard(len(inputs)==8*old["bars"] and sha256(inputs).hexdigest()==old["input_binary64_sha256"]
              and sha256(inputs[:nbytes]).hexdigest()==new["input_binary64_sha256"],"CACHE_TARGET_INPUT_NOT_EXACT_PREFIX")
        state=obj["result"]
        codec.station_shape(label,state,old["bars"])
        if label=="STC":
            route=("stc",(("cycle",10),("fast",23),("slow",50)),key)
            state["outputs"]=[bounds(int(x["lo"]),int(x["hi"]),x["scale_power2"]) for x in state["outputs"]]
        else:
            route=("ht",label,key)
        additions[pool.scope,route]=(inputs,state)
    pool.trajectories.update(additions)
    return dict(loaded=len(additions),source_end=header["producer_anchor"]["through"],
                requested_end=expected["HT"]["terminal_session"])


def try_restore(store,verify_anchor,expected,seed,pool,codec,*,expected_sha256):
    try:
        return {"status":"HIT",**restore_pool(store,verify_anchor,expected,seed,pool,codec,expected_sha256=expected_sha256)}
    except (OSError,ValueError,KeyError,TypeError,AttributeError,OverflowError,EOFError) as exc:
        # No entry crosses the boundary until all three are valid.
        guard(not pool.trajectories,"PARTIAL_CACHE_IMPORT")
        return dict(status="COLD_FALLBACK",reason=str(exc))


def publish_pool(store,pool,seed,anchor,verify_anchor,codec):
    """Call after authentic commit, with the captured numerical requests for its latest day."""
    guard(all(value["terminal_session"]==anchor["through"] for value in seed.values()),
          "CACHE_PRODUCER_END_NOT_COMMITTED")
    payload=codec.export(pool,{"records":seed})
    compressed,expanded=codec.pack(payload)
    return store.publish(anchor=anchor,verify_anchor=verify_anchor,payload=compressed,expanded_bytes=expanded)
