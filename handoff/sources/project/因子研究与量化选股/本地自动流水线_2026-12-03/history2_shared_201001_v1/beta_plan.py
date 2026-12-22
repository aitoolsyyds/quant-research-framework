"""Metadata-only frame and chunk readset for Beta's 2021–25 native market extension."""
from collections import Counter, defaultdict
from hashlib import sha256
import gzip
import json
from pathlib import Path
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import doc, pin, read

BETA=HERE.with_name("cross26_qualification_shortcircuit_candidate")/"BETA_60_MONTH_SUPPLY.json"
FROZEN804=HERE.with_name("other39_cross26_reference_v1")/"first_bucket44_readset_v1/READSET_READY.json"
START="2021-01-01"
SEAM="2020-12-01"
END="2025-12-31"
CACHE=("native_security_id","date","closeadj","field_issue_mask","assumed_available_at",
       "source_namespace_id","source_row_id","carrier_physical_ordinal")
TYPED=("permaticker","date","closeadj","field_issue_mask","available_at","source_row_id")
MAX_META=256<<20


def need(flag,name):
    if not flag:
        raise ValueError(name)


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode()


def write(path,value,pack=False):
    raw=wire(value)+b"\n"
    if pack:
        raw=gzip.compress(raw,compresslevel=4,mtime=0)
    with path.open("xb") as f:
        f.write(raw)
    return pin(path,raw)


def source_footer(ref,rg_and_native,remaining):
    """Seek only the trailer and footer, then decode a detached metadata buffer."""
    path=Path(ref["path"])
    st=path.stat()
    need(path==path.resolve() and st.st_size==ref["bytes"] and remaining>8,"prepared cache metadata scope or budget")
    with path.open("rb") as f:
        f.seek(st.st_size-8)
        trailer=f.read(8)
        need(len(trailer)==8 and trailer[4:]==b"PAR1","Parquet trailer")
        size=struct.unpack("<I",trailer[:4])[0]
        start=st.st_size-8-size
        need(4<=start and 0<size<16<<20 and size+8<=remaining,"bounded Parquet footer")
        f.seek(start)
        footer=f.read(size)
    now=path.stat()
    need((st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)==(now.st_dev,now.st_ino,now.st_size,now.st_mtime_ns)
         and len(footer)==size,"prepared cache file replaced during metadata read")
    md=pq.read_metadata(pa.BufferReader(b"PAR1"+footer+trailer))
    groups=[]
    for rg,native,frame in sorted(rg_and_native):
        need(0<=rg<md.num_row_groups,"prepared cache RG out of range")
        group=md.row_group(rg)
        need(group.num_rows==frame["rows"],"footer rows and frozen frame index mismatch")
        by_name={group.column(i).path_in_schema:group.column(i) for i in range(group.num_columns)}
        selected={}
        for name in CACHE:
            part=by_name[name]
            offset=min(i for i in (part.dictionary_page_offset,part.data_page_offset) if i is not None and i>=4)
            stop=offset+part.total_compressed_size
            need(offset<stop<=start,"exact prepared column chunk")
            selected[name]=[offset,stop]
        groups.append(dict(rg=rg,native=native,min_day=frame["day_start"],max_day=frame["day_end"],
                           expected_rows=frame["rows"],full_frame_sha256=frame["hash"],chunks=selected))
    return dict(pin=ref,groups=groups,metadata=dict(footer_start=start,footer_bytes=size,tail_bytes=8,
            footer_sha256=sha256(footer).hexdigest(),mtime_ns=st.st_mtime_ns))


def contenders(windows):
    if not any(w["day_start"]<=END and w["day_end"]>=START for w in windows):
        return []
    parts=[w for w in windows if w["day_start"]<=END and w["day_end"]>=SEAM]
    # One last pre-seam actual observation may be needed to distinguish a gap
    # from a genuinely first observation. Preserve every tied candidate frame.
    older=[w for w in windows if w["day_end"]<SEAM]
    if older:
        last=max(w["day_end"] for w in older)
        parts.extend(w for w in older if w["day_end"]==last)
    return parts


def exact_fallback(gate,idx,canon):
    x=next(x for x in gate["physical_parts"] if x["pin"]["bucket"]==8)
    rgs=[]
    pin0=x["pin"]
    p=Path(pin0["path"]).stat()
    need([p.st_dev,p.st_ino,p.st_size,p.st_mtime_ns]==x["source_identity"]["before_after_stat"],
         "fallback source exact frozen stat")
    for g in x["groups"]:
        # Original physical ordering is mixed across native histories. Include
        # every RG that can matter for the period or a predecessor.
        if g["date_min"] is not None and g["date_min"]>END:
            continue
        spans={f:g["chunks"][f][:2] for f in TYPED}
        rgs.append(dict(rg=g["row_group"],file_row_start=g["file_row_start"],rows=g["rows"],
                        range=[g["date_min"],g["date_max"]],chunks=spans))
    known=idx["counts"]
    footer=x["source_identity"]["footer_span"]
    return dict(status="FALLBACK_CANDIDATE_ONLY_NO_BODY_READ",
         exact_basis="D62 source footer controls; typed local Parquet, no raw vendor archive",
         pin=pin0,groups=rgs,metadata_probe_budget=footer["bytes"]+12,
         footer_sha256=footer["sha256"],footer_span=footer,
         selected_chunk_bytes=sum(hi-lo for a in rgs for lo,hi in a["chunks"].values()),
         projected_rows=sum(r["rows"] for r in rgs),source_native_retained_elsewhere=canon,
         physical_rows_total=known["source_rows_decoded"],a73_retained_rows=known["native_observed_rows"],
         unretained_rows_all_reasons=known["source_rows_decoded"]-known["native_observed_rows"],
         unretained_2021_25_market_rows=None,
         filter="Use original typed physical locator; keep resolved native outside the complete A66 bucket08 candidate set and the approved seam/extension dates; preserve unknown dates/IDs for diagnostics. Deduplicate by native and date and reconcile overlap before adoption.")


def main():
    dest=HERE/"beta_metadata"
    dest.mkdir()
    earlier=doc(pin(BETA))
    price=doc(pin(FROZEN804))
    bucket_meta=[dict(path=r["path"],bytes=r["actual_bytes"],sha256=r["sha256"]) for r in price["metadata_reads"]]
    need(len(bucket_meta)==128,"two frozen metadata objects per cache bucket")
    meta_budget=MAX_META
    plans=[]
    total=Counter()
    for b in range(64):
        native_pin,complete_pin=bucket_meta[2*b:2*b+2]
        need(Path(native_pin["path"]).name=="native_index.json" and Path(complete_pin["path"]).name=="INPUT_COMPLETE.json"
             and Path(native_pin["path"]).parent==Path(complete_pin["path"]).parent,"shared bucket metadata pairing")
        meta_budget-=native_pin["bytes"]+complete_pin["bytes"]
        need(meta_budget>0,"combined cache indexes and footer metadata cap")
        idx,complete=doc(native_pin),doc(complete_pin)
        need(idx["run_id"]==complete["run_id"],"matching prepared bucket lineage")
        canonical=idx["observations"]
        provider=idx.get("provider_only_observations",{})
        need(not set(canonical)&set(provider),"split canonical and provider-only input domains")
        calendar_roles={}
        groups=defaultdict(list)
        seen=set()
        count=Counter()
        for role,classes in (("CANONICAL",canonical),("PROVIDER_ONLY",provider)):
            for key,item in classes.items():
                n=int(key)
                need(n%64==b,"correct physical bucket membership")
                used=contenders(item["windows"])
                if used:
                    count[role]+=1
                    calendar_roles[key]=role
                for w in used:
                    physical=(w["path"],w["cache_row_group"])
                    need(physical not in seen,"unique selected prepared frame")
                    seen.add(physical)
                    groups[w["path"]].append((w["cache_row_group"],n,w))
        by_path={r["facts"]["path"]:r["facts"] for r in complete["source_groups"]}
        details=[]
        for path,rgs in sorted(groups.items()):
            ref=by_path[path]
            need(all(w["part_sha256"]==ref["sha256"] for _,__,w in rgs),"prepared part identity")
            f=source_footer(ref,rgs,meta_budget)
            footer_bytes=f["metadata"]["footer_bytes"]+f["metadata"]["tail_bytes"]
            meta_budget-=footer_bytes
            total["footer_only_read_bytes"]+=footer_bytes
            details.append(f)
        physical=sum(len(x["groups"]) for x in details)
        body=sum(hi-lo for x in details for g in x["groups"] for lo,hi in g["chunks"].values())
        full=sum(f["pin"]["bytes"] for f in details)
        total.update(files=len(details),frames=physical,projected_body_bytes=body,whole_file_upper_bytes=full,
                     canonical_extension_candidates=count["CANONICAL"],provider_only_extension_candidates=count["PROVIDER_ONLY"])
        ref=write(dest/f"bucket_{b:02d}.json.gz",dict(bucket=b,candidate_namespaces=calendar_roles,
                     source_metadata=[native_pin,complete_pin],parts=details,
                     counts=dict(files=len(details),row_groups=physical,projected_body_bytes=body,
                                 whole_file_upper_bytes=full,**count)),pack=True)
        plans.append(dict(bucket=b,projection=ref,physical=physical,proposed_body_cap=body))
        if b==8:
            bucket8=complete
            # A73 selectors used the whole A66 candidate set, including IDs with
            # no observations. Read that small, already-adopted bitset as metadata.
    import io
    import numpy as np
    plan_path=Path(earlier["coverage"]["lane63_fields"]["path"]).with_name("market_plan.json")
    d74plan=doc(pin(plan_path))
    with np.load(io.BytesIO(read(d74plan["a66_axis"])),allow_pickle=False) as a:
        ids=sorted(map(int,a["ids"][a["ids"]%64==8]))
    need(len(ids)==354,"exact bucket08 A73 selection identity")
    d62=doc(d74plan["d62_readset"])
    fallback=write(dest/"BUCKET08_TYPED_COMPLEMENT.json",exact_fallback(d62,bucket8,ids))
    result=write(dest/"BETA_READSET_READY.json",dict(status="METADATA_PLAN_ONLY_NO_BODY_AUTHORITY",
        role="Sharadar full resolved native market, distinct from Nasdaq output",
        since=START,through=END,seam_start=SEAM,columns=dict(cache=CACHE,bucket08_typed=TYPED),buckets=plans,
        totals=total,fallback=fallback,source_input_inventory=pin(BETA),native_index_and_complete_bytes=sum(r["bytes"] for r in bucket_meta),
        actual_quote_page_opens=0,actual_vendor_zip_opens=0,exact_native_all_market_reconciled=False,
        requires_provider_only_bucket08_census="A73 source filtered out 24,662 rows for a mix of future dates and classes; exact pre-target complement from metadata alone is unresolved.",
        locator_compatibility="Projection verifies pinned footer+spans, not old full-frame hash. If full-file content SHA is required, use the listed whole-file bound. Reconcile V16 December predecessor and quality independently.",
        proposed_run="Per bucket coalesced ranges, two Arrow threads, no original ZIP and no independent analyzer on paid data. Scope only after own-domain/locator and exact read method adoption.",
        effects=False))
    print(json.dumps(result,ensure_ascii=False))

if __name__=="__main__":
    main()
