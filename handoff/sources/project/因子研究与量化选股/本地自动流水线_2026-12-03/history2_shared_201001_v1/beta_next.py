"""Compare frozen narrow local typed spans with the cost of cache footer discovery."""
import json

from beta_plan import BETA, END, HERE, TYPED, doc, need, pin, write


def main():
    ready_pin=pin(HERE/"beta_metadata_readset/READY.json")
    ready=doc(ready_pin)
    earlier=doc(pin(BETA))
    cache=ready["buckets"]
    missing={r["bucket"] for r in cache if r["known_projected_column_bytes"] is None}
    d74=doc(pin(HERE.parents[0]/"cross26_qualification_shortcircuit_candidate/BETA_60_MONTH_SUPPLY.json"))
    from pathlib import Path
    d74plan=doc(pin(Path(d74["coverage"]["lane63_fields"]["path"]).with_name("market_plan.json")))
    d62=doc(d74plan["d62_readset"])
    buckets={}
    for f in d62["physical_parts"]:
        b=f["pin"]["bucket"]
        if b not in missing:
            continue
        src=f["pin"]
        s=Path(src["path"]).stat()
        need([s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]==f["source_identity"]["before_after_stat"],"typed source pin drift")
        groups=[dict(group=g["row_group"],row_start=g["file_row_start"],rows=g["rows"],
                         date_bounds=[g["date_min"],g["date_max"]], spans={k:g["chunks"][k][:2] for k in TYPED})
                for g in f["groups"] if g["date_min"] is None or g["date_min"]<=END]
        grouped=sum(z-y for g in groups for y,z in g["spans"].values())
        buckets[b]=dict(pin=src,locked_footer=f["source_identity"]["footer_span"],chunks=groups,
            future_footer_bytes=f["source_identity"]["footer_span"]["bytes"]+12,
            future_projected_column_bytes=grouped)
    need(set(buckets)==missing and len(buckets)==46,"exact tail of missing cache footer scope")
    narrow=sum(r["future_projected_column_bytes"]+r["future_footer_bytes"] for r in buckets.values())
    cache_footer=ready["exact_remaining_footer_only_bytes"]
    bucket8=doc(ready["bucket08_typed_fallback"])
    result=write(HERE/"BETA_NEXT_MINIMUM.json",dict(status="METADATA_ONLY_NO_FUTURE_BODY_AUTHORIZATION",
        upstream=ready_pin,formula_input_contract=pin(BETA),bucket08=dict(
          preferred_first_action="Independently prove the A73 provider-only gap or absence, with retained class/row census from the one local typed projection if the existing D62 ledgers are insufficient.",
          exact_fallback=ready["bucket08_typed_fallback"],typed_groups=len(bucket8["groups"]),
          typed_body_bytes=bucket8["selected_chunk_bytes"],footer_probe_bytes=bucket8["metadata_probe_budget"],
          filter_domain="Eligible resolved native outside the 354 A66 bucket08 candidates; any cross-market mapping failure or unresolved date remains scoped unknown.",
          seam="For native classes with 2021–25 observations, preserve actual December 2020 (or last pre-seam predecessor when older), compare known overlaps and source/clock/quality, and keep selected bars only within the agreed range. Do not use the selected A73 window as a complete market census."),
        remaining46_cost_comparison=dict(already_local_typed_exact_scope=buckets,
           local_typed_narrow_total_including_footers=narrow,cache_footer_only=cache_footer,
           smaller_measured_required_transport="LOCAL_TYPED_NARROW" if narrow<cache_footer else "NEED_CACHE_PROJECTION_BUDGET",
           note="Exact compressed page spans plus trailer/footer if read through bounded corresponding range calls. This is not a production release or a guarantee against extra prefetch. Output needs actual typed/cache cross-lane parity and native census proof."),
        known_cache18=dict(reuse_in_place=True, exact_projected_column_bytes=ready["known_projected_bytes_first18"]),
        original_zip_io=0,quote_pages_read_actual=0,expected_old_market_months=277,expected_additional_months=60,
        new_market_count="UNPROVED_PROVIDER_DOMAIN",cross_class_vendor_mapping=False,
        no_new_performance_tests=True))
    print(json.dumps(result,ensure_ascii=False))

if __name__=="__main__":
    main()
