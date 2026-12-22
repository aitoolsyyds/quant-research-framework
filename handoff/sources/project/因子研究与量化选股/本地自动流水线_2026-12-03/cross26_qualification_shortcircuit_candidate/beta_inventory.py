"""Inspect existing Sharadar field mappings and Beta extension supply metadata only."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import CTL, NUM, doc, pin, save

V16=NUM/"A_市场历史共享输入_v16"
D27=NUM/"D_Beta全范围实际runner_v27"
D74=NUM/"D_其余63桶价量共享缓存准备_v74"
A73=NUM/"A_首完整桶年共享输入与薄接入_v73"
SOURCE="OSAP:2026.10:BetaTailRisk"


def build():
    v16_pin=pin(V16/"catalog.json")
    v16=doc(v16_pin)
    d27_pin=pin(D27/"contract.json")
    d27=doc(d27_pin)
    d74_pin=pin(D74/"prepared_contract.json")
    d74=doc(d74_pin)
    a73_pin=pin(A73/"INPUT_DATA_MANIFEST.json")
    d74fields={f["name"]:f["type"] for f in d74["storage"]["exact_schema"]}
    source_to_prepared={
        "permaticker":"native_security_id", "date":"date", "closeadj":"closeadj",
        "source_row_id":"source_row_id", "field_issue_mask":"field_issue_mask",
        "available_at (old modeled field)":"assumed_available_at",
        "typed_bucket_physical_ordinal":"carrier_physical_ordinal (new namespace-qualified carrier key)",
    }
    assert all(v.split(" (",1)[0] in d74fields for v in source_to_prepared.values())
    a73_complete=doc(a73_pin)["input_complete"]
    a73_count=doc({k:a73_complete[k] for k in ("path","bytes","sha256")})
    scope=d27["scope"]
    assert scope["namespace"]==16969 and v16["historical_cutoff"]=="2020-12-31"
    derived_daily=["permaticker","date","price_index_return","return_status","field_issue_mask",
                   "assumed_available_at","current_and_previous_namespace_locator"]
    derived_monthly=["permaticker","month","source_observed_month_row","last_observed_date",
                     "monthly_price_index_return_last_observed","monthly_return_status",
                     "endpoint_field_issue_mask","assumed_available_at","current_and_previous_endpoint_locator"]
    compat=["closeadj_purpose_quality_ready","closeadj_domain_ready","source_namespace_id",
            "carrier_row_group","carrier_row_offset","published_at","available_at"]
    assert set(compat)<=set(d74fields)
    root=HERE.with_name("other39_cross26_reference_v1")
    reuse_pin=pin(root/"HISTORY2_BETA_REUSE.json")
    beta=doc(reuse_pin)["tail_beta"]
    result=dict(status="EXACT_FIELD_MAPPING_METADATA_ONLY_EXTENDED_REFERENCE_NOT_READY",
        source_id=SOURCE,project_version=d27["project_version"],history_cutoff=v16["historical_cutoff"],
        existing_reference=dict(months=277,full_legacy_observed_classes=scope["namespace"],
            daily_records=scope["daily_rows"],legacy_tail_block_values_bytes=beta["reuse"]["market_tail_block_values_bytes"],
            approved_reference_creator=beta["comparison_interfaces"]["fixed_arithmetic"],
            all_class_historical_target_candidate_reader=pin(V16/"consumer_reader.py"),
            legacy_v16_catalog=v16_pin,legacy_v16_production_control=pin(V16/"production/state.json"),
            december_2020_target_subset_manifest=d27["monthly_manifest"],
            december_2020_target_subset_scope={"natives":2590,"observed_rows":213789,"use":"fixed 202012 only, does not cover all historical or current targets"}),
        source_to_shared_prepared=source_to_prepared,additional_provenance_quality_columns=compat,
        source_return_basis=v16["units"],
        native_projection=dict(reference_month="last complete calendar month per V2 runtime using XNAS sessions and readiness",
          date_grid="XNAS calendar + exact successor clock (including 2026-01-02)",
          daily=derived_daily,monthly=derived_monthly,
          daily_predecessor="same resolved native class on immediately preceding XNAS session and valid closeadj on both endpoints",
          monthly_predecessor="same resolved native class actually observed in immediately previous calendar month; select actual last observed quote",
          current_predecessor_quality="Reuse V16 kernel status order including original closeadj mask bits &800, nonpositive price, inferred time and gap. Map each delivered code with D27 V2, retaining known exclusion and unknown separately.",
          price_index_basis="fixed snapshot closeadj USD/share price index, no second adjustment and no FF3/RF, raw/nominal close, or volume as a return substitute",
          actual_time=dict(published_at=None,available_at=None),kernel=pin(V16/"input_kernel.py"),
          identity="Resolved Sharadar class permaticker, not issuer, ticker or today's Nasdaq roster"),
        coverage=dict(lane63_fields=d74_pin,lane63_provider_only_index_key="provider_only_observations",
          lane08_cache=a73_pin,lane08_known_canonical_candidate_ids=a73_count["candidate_natives"],
          lane08_known_observations=a73_count["observations"],
          lane08_open_issue="A73 filtered canonical candidates, so prove the legacy mapped-provider-only/outside-A66 class counts and dates from existing producer interval ledgers/index; lack of retained rows does not certify absence.",
          all_64_next_metadata_inputs=pin(root/"first_bucket44_readset_v1/READSET_READY.json"),
          caution="That index bundle pins upstream metadata, but its selected row groups cover only first 2010 Nasdaq eligibility. Never consume that reduced readset for Beta's full market.",
          new_materialization_needed="Rebuild exact frame closure for full historical native market in Jan 2021 to Dec 2025 plus seam predecessors, with canonical and provider-only class reconciliation, column and byte budget, and true-unresolved exclusions; stock-return computations remain disabled.",
          first_new_month="2021-01",last_new_month="2025-12",added_months=60,expected_reference_axis_months=337,total_namespace_when_extended=None,
          seam=["Preserve 2020-12 last actual endpoint and class locator and clock; for 2021-01 daily include 2020-12-31 / immediately earlier actual predecessor and check continuity.",
                "Independently compare December distribution census and year-boundary pair across sources. The monthly previous endpoint may be earlier in December and cannot be replaced by a repeated month-end value.",
                "If any native market coverage or mapping remains unknown, retain scoped HELD and do not shrink the market to known current Nasdaq targets or force the 2020 native class count onto later years."],
          exact_incremental_column_bytes=None),
        method_d27=d27_pin,reuse_receipt=reuse_pin,quote_body_reads=0,quote_footer_reads=0,formula_calls=0,effects=False)
    return save(HERE/"BETA_60_MONTH_SUPPLY.json", result)


if __name__=="__main__":
    print(json.dumps(build(),ensure_ascii=False))
