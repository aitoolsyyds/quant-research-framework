"""Use already read footer plans and trailer-only controls for the remaining Beta frames."""
from collections import Counter, defaultdict
import gzip
import io
import json
from pathlib import Path
import struct

import numpy as np

from beta_plan import (BETA, CACHE, END, FROZEN804, HERE, SEAM, START, TYPED,
                       contenders, doc, exact_fallback, need, pin, read, write)


def tail(ref):
    path=Path(ref["path"])
    before=path.stat()
    need(path==path.resolve() and before.st_size==ref["bytes"],"prepared cache exact stat")
    with path.open("rb") as f:
        f.seek(before.st_size-8)
        trailer=f.read(8)
    after=path.stat()
    need((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
         (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)
         and len(trailer)==8 and trailer[4:]==b"PAR1","exact cache trailer")
    footer=int.from_bytes(trailer[:4],"little")
    start=before.st_size-8-footer
    need(4<=start and 0<footer<16<<20,"bounded later footer")
    return dict(file_bytes=before.st_size,mtime_ns=before.st_mtime_ns,footer_start=start,
                footer_bytes=footer,trailer_hex=trailer.hex(),actual_trailer_read=8)


def load_previous(b,here):
    local=here/f"bucket_{b:02d}.json.gz"
    raw=local.read_bytes()
    tables=json.loads(gzip.decompress(raw))
    f=tables["parts"]
    return dict(bucket=b,frame_plan=pin(local,raw),rows=sum(g["expected_rows"] for x in f for g in x["groups"]),
        containers=len(f),frames=tables["counts"]["row_groups"],
        known_projected_column_bytes=tables["counts"]["projected_body_bytes"],
        full_container_upper_bytes=tables["counts"]["whole_file_upper_bytes"],
        full_footer_known_and_previously_read_bytes=sum(x["metadata"]["footer_bytes"]+8 for x in f),
        known_cache_natives=len(tables["candidate_namespaces"]), footer_only_additional_bytes=0)


def main():
    old=HERE/"beta_metadata"
    dest=HERE/"beta_metadata_readset"
    dest.mkdir()
    reported=doc(pin(FROZEN804))
    pins=[dict(path=q["path"],bytes=q["actual_bytes"],sha256=q["sha256"]) for q in reported["metadata_reads"]]
    p=[]
    rec={}
    meta_bytes=0
    for b in range(64):
        if (old/f"bucket_{b:02d}.json.gz").exists():
            r=load_previous(b,old)
            p.append(r)
            if b!=8:
                continue
        nativepin,completepin=pins[b*2:b*2+2]
        idx,complete=doc(nativepin),doc(completepin)
        meta_bytes+=nativepin["bytes"]+completepin["bytes"]
        need(idx["run_id"]==complete["run_id"],"exact prepared dataset identity")
        if b==8:
            rec=complete
            continue
        proposed={}
        groups=defaultdict(list)
        seen=set()
        for role,rows in (("CANONICAL",idx["observations"]),("PROVIDER_ONLY",idx.get("provider_only_observations",{}))):
            for native,item in rows.items():
                selected=contenders(item["windows"])
                if not selected:
                    continue
                need(int(native)%64==b and native not in proposed,"unique native and role per bucket")
                proposed[native]=role
                for w in selected:
                    k=(w["path"],w["cache_row_group"])
                    need(k not in seen,"planned frame ownership")
                    seen.add(k)
                    groups[w["path"]].append(dict(native=int(native),rg=w["cache_row_group"],role=role,
                      min_day=w["day_start"],max_day=w["day_end"],rows=w["rows"],hash=w["hash"],
                      pin_sha256=w["part_sha256"]))
        by_path={r["facts"]["path"]:r["facts"] for r in complete["source_groups"]}
        payload=[]
        for path,w in sorted(groups.items()):
            ref=by_path[path]
            need(all(ref["sha256"]==row["pin_sha256"] for row in w),"frozen carrier file identity")
            payload.append(dict(pin=ref,metadata=tail(ref),groups=sorted(w,key=lambda x:x["rg"])))
        ref=write(dest/f"bucket_{b:02d}.json.gz",dict(bucket=b,cache_columns=CACHE,
            source_metadata=[nativepin,completepin],frames=payload,role_by_native=proposed),pack=True)
        p.append(dict(bucket=b,frame_plan=ref,rows=sum(g["rows"] for x in payload for g in x["groups"]),
          containers=len(payload),frames=len(seen),known_projected_column_bytes=None,
          full_container_upper_bytes=sum(x["pin"]["bytes"] for x in payload),
          footer_only_additional_bytes=sum(x["metadata"]["footer_bytes"] for x in payload),
          actual_trailer_read_bytes=8*len(payload),known_cache_natives=len(proposed)))
    need([r["bucket"] for r in p]==list(range(64)) and bool(rec),"full planned bucket set including reused 08")
    prior=doc(pin(BETA))
    market=doc(pin(Path(prior["coverage"]["lane63_fields"]["path"]).with_name("market_plan.json")))
    axis_pin=market["a66_axis"]
    with np.load(io.BytesIO(read(axis_pin)),allow_pickle=False) as a:
        ids=sorted(map(int,a["ids"][a["ids"]%64==8]))
    need(len(ids)==354,"exact A73 restriction")
    fallback=write(dest/"BUCKET08_TYPED_COMPLEMENT.json",
                    exact_fallback(doc(market["d62_readset"]),rec,ids))
    m=sum(q["footer_only_additional_bytes"] for q in p)
    known=sum(q["known_projected_column_bytes"] or 0 for q in p)
    frames=sum(q["frames"] for q in p)
    result=write(dest/"READY.json",dict(status="FULL64_BETA_METADATA_READSET_NO_QUOTE_PAYLOAD_READ",
         role="historical native all-market V2 extension, holder does not certify complete provider coverage",
         range=dict(start=START,through=END,seam=SEAM),
         exact_columns=dict(prepared=CACHE,bucket08_typed=TYPED),buckets=p,frames=frames,
         cache_containers=sum(q["containers"] for q in p),known_projected_bytes_first18=known,
         whole_container_upper_64_bytes=sum(q["full_container_upper_bytes"] for q in p),
         exact_remaining_footer_only_bytes=m,
         exact_remaining_footer_cost_warning="This is metadata transfer before accessing their column data; may outweigh the bounded narrow typed fallback. No reopen of first 18 entire footers.",
         bucket08_typed_fallback=fallback,
         prior_attempt=dict(native_terminal="2d4852",exit=1,reason="self-imposed 256MiB combined metadata cap",
          committed_buckets=18,actual_committed_footer_bytes=sum(q.get("full_footer_known_and_previously_read_bytes",0) for q in p),
          precise_partial_bucket18_bytes=None,
          upper_bound_with_failing_trailer=(256<<20)+8,read_quote_pages=0),
         current_metadata=dict(actual_index_and_control_file_bytes=meta_bytes,
          actual_cache_trailer_bytes=sum(q.get("actual_trailer_read_bytes",0) for q in p),
          read_original_source_footer_or_body=0,market_quote_page_reads=0),
         unresolved_coverage="Bucket08 filtered A66; local typed 08 complement and namespace census need independent adoption. Other prepared buckets preserve provider-only entries, not proof of new-market completeness.",
         data_body_enabled=False,effects=False))
    print(json.dumps(result,ensure_ascii=False))


if __name__=="__main__":
    main()
