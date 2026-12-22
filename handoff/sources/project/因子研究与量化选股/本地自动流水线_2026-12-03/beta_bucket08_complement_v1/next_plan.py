"""Compile prospective source-once routes using the D62 and Beta frozen metadata."""
from datetime import date
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
HISTORY=HERE.with_name("history2_shared_201001_v1")
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import doc,pin,save

INHERITED="2b784ce9e9243580cfd9f266851b006c0bd9c239711c9c1a5dbde72936ff6b29"
EXACT08="37f67c6a311b76d31c14d18520bdd5a5d608f0426d6e3e67f90a56ce29c26dd1"
COLS=("permaticker","date","closeadj","field_issue_mask","available_at","source_row_id")


def need(ok,why):
    if not ok:
        raise ValueError(why)


def main():
    inherited=pin(HISTORY/"BETA_NEXT_MINIMUM.json")
    ready08=pin(HERE/"prepared/READY.json")
    need(inherited["sha256"]==INHERITED and ready08["sha256"]==EXACT08,"final frozen input plans")
    earlier=doc(inherited)
    actual08=doc(ready08)
    cache=doc(earlier["upstream"])
    need(actual08["complement_rows"]==0 and actual08["known_overlap_geometry"]["overlap_rows"]==790079
        and actual08["observed"]==dict(A73_CANONICAL_RECONCILED=790079,AFTER_2025=24662),"known 08 base complete inside dates")
    schema_plan=doc(earlier["formula_input_contract"])
    p=Path(schema_plan["coverage"]["lane63_fields"]["path"]).with_name("market_plan.json")
    sourceplan=doc(pin(p))
    raw=doc(sourceplan["d62_readset"])
    targets=[]
    for a in raw["physical_parts"]:
        b=a["pin"]["bucket"]
        r=cache["buckets"][b]
        if b==8:
            targets.append(dict(bucket=b,route="A73_OWNED_CACHE_FULL_FILES_ONCE_08",
                previously_exact_narrow_body_bytes=r["known_projected_column_bytes"],
                cache_one_read_upper_bytes=r["full_container_upper_bytes"],cache08_plan=r["frame_plan"],
                complement=ready08, complement_class_count=0,
                reason="Use 13 owned cache containers. A73 coverage proven by exact 08 source-once census. Do not reopen typed 08."))
            continue
        path=Path(a["pin"]["path"])
        st=path.stat()
        need([st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]==a["source_identity"]["before_after_stat"],
             "frozen typed stat (no pages)")
        chunks=[dict(rg=g["row_group"],rows=g["rows"],file_row_start=g["file_row_start"],
                       date_bounds=[g["date_min"],g["date_max"]],chunks={f:g["chunks"][f][:2] for f in COLS})
                for g in a["groups"] if g["date_min"] is None or g["date_min"]<="2025-12-31"]
        amount=sum(hi-lo for g in chunks for lo,hi in g["chunks"].values())
        footer=a["source_identity"]["footer_span"]
        known=r["known_projected_column_bytes"]
        targets.append(dict(bucket=b,route="D62_LOCAL_TYPED_SIX_COLS_ONCE", pin=a["pin"], groups=chunks,footer=footer,
           body_bytes=amount,footer_bytes=footer["bytes"]+12,cache_projected_known_bytes=known,
           first_path_decision="Preserve existing exact prepared cache ranges for cross-lane verification. Offline Arrow metadata bytes for the smaller scope are not present; do not reopen massive cache-directory footers to reconstruct the projection."))
    need([r["bucket"] for r in targets]==list(range(64)),"exact bucket set")
    groups={"typed46":[r for r in targets if r["bucket"]!=8 and r["cache_projected_known_bytes"] is None],
            "typed17":[r for r in targets if r["bucket"]!=8 and r["cache_projected_known_bytes"] is not None]}
    summary={}
    for name,r in groups.items():
        summary[name]=dict(buckets=len(r),body_bytes=sum(x["body_bytes"] for x in r),
          footer_bytes=sum(x["footer_bytes"] for x in r),groups=sum(len(x["groups"]) for x in r))
    need(summary["typed46"]["buckets"]==46 and summary["typed17"]["buckets"]==17,"46 plus 17 plus 08")
    old=schema_plan["existing_reference"]
    reuse=doc(schema_plan["reuse_receipt"])["tail_beta"]["reuse"]
    history=sorted(m for b in reuse["market_tail_blocks"] for m in b["months"])
    new=[f"{y:04d}-{m:02d}" for y in range(2021,2026) for m in range(1,13)]
    need(len(history)==277 and len(new)==60 and len(set(history+new))==337 and history[-1]=="2020-12"
         and new[0]=="2021-01","no replacement or duplication of the 277 old tail months")
    result=save(HERE/"FULL_337_MONTH_INPUT_PLAN.json",dict(status="METADATA_PLAN_WITH_ARTIFICIAL_CHECK_ONLY",
        buckets=targets,summary=summary,old_tail=dict(months=history,prepared_artifacts=reuse["market_tail_blocks"],
            role="Reuse output as historical predictor INPUT for later Beta, no re-open now, no reconstruction"),
        historical_monthly_target_inputs=dict(scope="V16 historical full prepared monthly roots; D26 2590-slice is fixed 202012 only",
            catalog=old["legacy_v16_catalog"],production_state=old["legacy_v16_production_control"]),
        new_spool_months=new,emitted_tail_or_factor_values=0,formula_calls=0,effects=False,
        source_read_boundary=dict(once_per_bucket=True,external_sources=False,
          fixed_old_complete_months_not_recomputed=True,
          per_bucket_RSS_cap=1<<30,threads=2,disk_reserve=8<<30,
          exact_workers_planned=1,open_real_pages_in_this_delivery=False),
        known_cache_route_note="18 plans were captured. 08 uses existing prepared A73 exact 13 files in a shared byte buffer per file. For the other 17, their exact projected body ranges did not retain usable Parquet footer bytes; use existing narrow typed six-column spans to avoid repeating ~228 MB of cache footers. No 574 MB footer scan.",
        availability="all actual availability and publication remain null; preserve previous endpoint clocks; monthly score gates independent of XNAS target members"))
    print(json.dumps(result,ensure_ascii=False))

if __name__=="__main__":
    main()
