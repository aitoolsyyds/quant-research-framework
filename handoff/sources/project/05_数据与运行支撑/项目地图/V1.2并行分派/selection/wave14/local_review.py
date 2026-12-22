"""Audit the six outstanding 202105 keys using existing locally approved artifacts."""
from argparse import ArgumentParser
import ast
from collections import Counter
from csv import DictReader, reader
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import sys
from xml.etree import ElementTree

import pandas as pd


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
CONTROL = HERE.parents[2] / "V1.2中控联调"
BOARD = PROJECT / "因子研究与量化选股"
DATA = BOARD / "研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
SHARADAR = DATA / "Sharadar研究适用性审查_2026-12-01"
ARCHIVE = DATA / "历史资格研究批次与归档边界_2026-11-30" / "derived"
IMPLEMENTATION = BOARD / "研究推进_2026-12-01/C_程序规则/implementation_v2"
sys.path.insert(0, str(HERE.parent / "wave7"))
from reconcile_spac_cases import checked_bytes, iso_row, json_ref, key, parquet, provider, ref, require


PERIOD = "202105"
ENTRY, EXIT = "2021-06-01", "2021-07-01"
HCAP, WTRE, GNRS = "SHARADAR:191714", "SHARADAR:111074", "SHARADAR:110115"
HOLUU, HECCU, ACACU = "SHARADAR:633448", "SHARADAR:633449", "SHARADAR:634058"
QUOTE_FIELDS = ("permaticker date ticker canonical_ticker open close closeunadj volume zero_volume field_issue_mask").split()
ACTION_FIELDS = ("permaticker date ticker action value value_numeric contraticker economic_role source_unit_mode "
                 "allowed_route").split()
PINNED = {
    "wave12": ("wave12/cutoff_review.json", "0b9514900f0f47bd35f72140a4ce364b62e5e7b52e9769463d9f707830cb7acb"),
    "wave13": ("wave13/review.json", "98a7765140968f668fd3f71bf204ae9e56c1ea940e72f953ec88fa4f245d5bf0"),
}


def source(reference):
    return checked_bytes(reference).decode()


def manifest_rows(reference):
    return [json.loads(line) for line in source(reference).splitlines() if line.strip()]


def surviving_kibot_sources(inputs, identities):
    coverage = {}
    price_files = {}
    for slot, filename in (("kibot_prices","price_manifest.jsonl"),("kibot_case_prices","case_price_manifest.jsonl")):
        inputs[slot] = ref(FREE / filename)
        records = manifest_rows(inputs[slot])
        coverage[slot] = {"records":len(records),
                          "target_symbol_matches": sorted({row.get("symbol") or row.get("ticker")
                                                          for row in records if
                                                          (row.get("symbol") or row.get("ticker")) in identities})}
        for row in records:
            symbol = row.get("symbol")
            if row.get("status") == "downloaded" and row.get("adjustment_mode") == "raw" and symbol in {"BCIC","MYPS"}:
                require(symbol not in price_files and row["license_status"] == "vendor_license_internal_use_archive_no_redistribution",
                        "KIBOT_ID_OR_USE_DRIFT")
                path = Path(row["path"])
                require(path.resolve() == (FREE/f"raw/kibot/raw/{symbol}.csv").resolve(), "KIBOT_PATH_DRIFT")
                price_files[symbol] = ref(path,row["sha256"])
    for slot, filename, field in (("archive_aliases","archive_path_aliases.csv","local_path"),
                                    ("archive_objects","archive_unique_objects.csv","canonical_local_path")):
        inputs[slot] = ref(ARCHIVE / filename)
        rows = list(DictReader(StringIO(source(inputs[slot]))))
        coverage[slot] = {"records":len(rows),
                          "target_symbol_matches": sorted({Path(row[field]).stem
                                                          for row in rows if Path(row[field]).stem in identities})}
    require(price_files.keys() == {"BCIC","MYPS"} and all(not x["target_symbol_matches"] for x in coverage.values()),
            "REVIEW_NEW_LOCAL_CANDIDATE")
    quotes = {}
    for symbol, reference in price_files.items():
        inputs[f"kibot_raw_{symbol.lower()}"] = reference
        day, opening, high, low, close, volume = next(cols for cols in reader(StringIO(source(reference)))
                                                        if cols[0] == "07/01/2021")
        quotes[symbol] = {"date":"2021-07-01", "symbol_at_snapshot":symbol,"open":opening,"high":high,"low":low,
                          "close":close,"volume":int(volume),"provenance":"Kibot internal-use daily price mode raw"}
    return coverage, quotes


def forms25(inputs):
    inputs["form25_manifest"] = ref(FREE/"form25_manifest.jsonl")
    filings = manifest_rows(inputs["form25_manifest"])
    cases = {
        WTRE: ("0001354457-21-000752","0001601669","2021-07-01","Common Shares"),
        HCAP: ("0001354457-21-000631","0001559909","2021-06-09","Common stock"),
    }
    result = {}
    for sid,(accession,cik,signature_date,security) in cases.items():
        success, = (row for row in filings if row["accession"] == accession and row["status"] == "downloaded")
        path = Path(success["path"]).resolve()
        require(path == (FREE/f"raw/form25/{accession}.xml").resolve(), "FORM25_PATH_DRIFT")
        inputs[f"form25_{accession}"] = ref(path,success["sha256"])
        element = ElementTree.fromstring(source(inputs[f"form25_{accession}"]))
        rule = element.findtext("ruleProvision")
        require((element.findtext("issuer/cik"),element.findtext("signatureData/signatureDate"),
                 element.findtext("descriptionClassSecurity"),rule)
                == (cik,signature_date,security,"17 CFR 240.12d2-2(a)(3)"),"FORM25_SCOPE_DRIFT")
        result[sid] = {"accession":accession,"issuer_cik":cik,"security_class":security,"stated_rule":rule,
                       "signature_date":signature_date,"intraday_effective_time_in_file":None,
                       "document_sha256":success["sha256"],"source_url":success["url"]}
    return result


def original_open_gate(inputs, grid, keys):
    inputs["original_open_adapter"] = ref(CONTROL/"historical_03_to_04.py")
    inputs["original_require"] = ref(HERE.parent.parent/"portal/performance.py")
    prepare = next(node for node in ast.parse(source(inputs["original_open_adapter"])).body
                   if isinstance(node,ast.FunctionDef) and node.name == "prepare")
    opening = next(node for node in prepare.body if isinstance(node,ast.FunctionDef) and node.name == "at")
    guard = next(node for node in ast.parse(source(inputs["original_require"])).body
                 if isinstance(node,ast.FunctionDef) and node.name == "require")
    scope = {"Decimal":Decimal,"grid":grid}
    # Evaluate just the original pure gate over the selected quote grid.
    exec(compile(ast.Module(body=[guard,opening],type_ignores=[]),"<existing-source-open-gate>","exec"),scope)
    result = {}
    for sid in sorted(keys):
        try:
            result[sid] = {"accepted_snapshot_open":scope["at"](ENTRY,[sid])[sid],"issue":None}
        except (KeyError,ValueError) as exc:
            result[sid] = {"accepted_snapshot_open":None,"issue":str(exc)}
    require(result[ACACU] == {"accepted_snapshot_open":None,"issue":"SOURCE_OPEN_UNAVAILABLE"}
            and sum(r["accepted_snapshot_open"] is not None for r in result.values()) == 5, "ORIGINAL_OPEN_GATE_DRIFT")
    return result


def legacy_same_security_probe(inputs, plan, quotes, actions):
    path = IMPLEMENTATION/"legacy_kernels.py"
    inputs["original_wealth_kernels"] = ref(path)
    checked_bytes(inputs["original_wealth_kernels"])
    spec = spec_from_file_location("wave14_legacy_kernels",path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    subset = pd.DataFrame([{**row,"date":str(row["date"])} for (sid, _),row in quotes.items() if sid == GNRS])
    acts = pd.DataFrame([row for row in actions if row["permaticker"] == provider(GNRS)])
    plans = pd.DataFrame([plan])
    _, status = module.wealth_candidates(plans,subset,acts,[],inputs["quotes"]["sha256"])
    row = status.iloc[0]
    require(row["valuation_status"] == "missing_quote" and row["expected_exit_at"].date().isoformat() == EXIT
            and bool(row["unknown_economic_event"]), "ORIGINAL_GNRS_FIXED_HORIZON_RULE_DRIFT")
    isolated = acts.loc[~acts.action.isin({"spacmerger","regulatorydelisting"})]
    _, diagnostic = module.wealth_candidates(plans,subset,isolated,[],inputs["quotes"]["sha256"])
    normalized = diagnostic.iloc[0]
    require(not bool(normalized["unknown_economic_event"]) and normalized["valuation_status"] == "missing_quote"
            and normalized["expected_exit_at"] == row["expected_exit_at"] and pd.isna(normalized["exit_wealth"]),
            "GNRS_ISOLATED_DIAGNOSTIC_MUST_KEEP_EXACT_EXIT_AND_NO_VALUE")
    return {"planned_exit_at":row["expected_exit_at"].isoformat(),"valuation_status":row["valuation_status"],
            "missing_reason":row["missing_reason"],"unresolved_vendor_actions_also_detected":True,
            "applicability":"Existing wealth kernel evaluated read-only on this exact frozen plan and quote/action subset.",
            "isolated_event_interpretation_check":{
                "vendor_rows_excluded_only_in_memory":["2021-06-17 spacmerger","2021-06-18 regulatorydelisting"],
                "observed_actual_business_combination_date":"2021-11-26",
                "diagnostic_missing_reason":normalized["missing_reason"],
                "formal_quotes_actions_and_labels_modified":False,
            }}


def decimal(number):
    with localcontext() as context:
        context.prec = 36
        return str(Decimal(number.numerator)/number.denominator)


def unit_sensitivity(unit, opening, divisor):
    warrant = Fraction(unit["public_entitlement_evidence"]["nominal_attached_warrant_per_unit"])
    common = Fraction(unit["successor_common_nominal_open_usd_exact"])
    known = common / opening - 1
    return {"scenario_basis":"Opening on original whole-warrant-entitled lot is assumed; nonnegative warrant price; gross economics.",
            "original_unit_open":str(opening),"successor_common_open_in_2021_units":str(common),
            "warrant_units_per_original_unit_exact":str(warrant),
            "gross_return_lower_bound_if_warrant_price_nonnegative":decimal(known),
            "original_pool_contribution_lower_bound_bps":decimal(known*10_000/divisor),
            "nominal_warrant_open_needed_for_break_even":str((opening-common)/warrant) if common < opening else None,
            "break_even_at_nonnegative_warrant_open_is_automatic": common >= opening,
            "warrant_open_used":None,"unit_return_admitted":None}


def build():
    inputs = {slot:ref(HERE.parent/name,digest) for slot,(name,digest) in PINNED.items()}
    inputs["scope"] = ref(HERE/"case_scope.json")
    inputs["controller_previous_acceptance"] = ref(CONTROL/"cross26_history2_samepool_0438_moderator.json",
                                                   "576e9e7e9ff64f3cc9a3e9658f165c30f27acba16a560ff1e834b1d5c3c0d1c3")
    wave12,wave13,scope,controller = [json_ref(value) for value in inputs.values()]
    require(controller["same_pool"]["official_increment"] == 0
            and controller["same_pool"]["source"]["sha256"] == inputs["wave13"]["sha256"],"CONTROLLER_BASELINE_DRIFT")
    for name in ("quotes","security_master","prior_warrants","prior_cash"):
        inputs[name] = wave12["inputs"][name]
    inputs["frozen_label_202105"] = wave12["inputs"]["frozen_label_files"][PERIOD]
    inputs["wave10_moderator"] = wave12["inputs"]["wave10_hcap_observation"]
    wave10 = json_ref(inputs["wave10_moderator"])
    for name in ("actions","contract"):
        inputs[name] = wave10["inputs"][name]
    contract = json_ref(inputs["contract"])
    inputs["plans"] = contract["inputs"]["plans"]
    require(inputs["quotes"] == contract["inputs"]["quotes"] and inputs["actions"] == contract["inputs"]["actions"],
            "READ_BOUNDARY_DRIFT")
    cases = {row["security_id"]:row for row in scope["cases"]}
    prior = {row["security_id"]:row for row in wave12["findings"] if row["period"] == PERIOD}
    require(cases.keys() == prior.keys() and len(cases) == 6 and scope["period"] == PERIOD,"EXACT_SIX_GAPS")
    cash = json_ref(inputs["prior_cash"])
    period = cash["periods"][PERIOD]
    require(period["eligible_denominator"] == 2913 and period["unknown_after_cash_counterfactual"] == 6
            and wave13["strict"]["remaining_frozen_label_gaps"] == 81,"FORMAL_BASELINE_DRIFT")
    labels = {row["security_id"]:row for row in DictReader(StringIO(source(inputs["frozen_label_202105"])))
              if row["security_id"] in cases and row["horizon_id"] == "1m"}
    require(labels.keys() == cases.keys() and all(row["period_id"] == PERIOD and not row["forward_return"]
                                                and row["label_status"] == prior[sid]["frozen_label_status"]
                                                and row["label_status"] != "valid" for sid,row in labels.items()),
            "FROZEN_LABEL_DRIFT")
    master = list(DictReader(StringIO(source(inputs["security_master"]))))
    id_by_cusip = {row["security_id"]:set(row["cusips"].split()) for row in master if row["security_id"] in cases}
    require(all(row["cusip"] in id_by_cusip[sid] for sid,row in cases.items()),"ORIGINAL_CUSIP_DRIFT")
    query_names = {sym for row in cases.values() for sym in row["price_search"]}
    archive_names = query_names | {sym for row in cases.values() for sym in row["archive_only_identities"]}
    units = {key(row)[1]:row for row in json_ref(inputs["prior_warrants"])["findings"] if row["period"] == PERIOD}
    recipients = {unit["public_entitlement_evidence"]["common_id"] for unit in units.values()} | {"SHARADAR:194352"}
    ids = {provider(sid) for sid in cases.keys() | recipients}
    days = [date.fromisoformat(day) for day in (ENTRY,EXIT)]
    quotes = {(f"SHARADAR:{row['permaticker']}",str(row["date"])):iso_row(row)
              for row in parquet(inputs["quotes"],QUOTE_FIELDS,[[("permaticker","in",sorted(ids)),("date","in",days)]])}
    symbol_rows = parquet(inputs["quotes"],QUOTE_FIELDS,[[("ticker","in",sorted(query_names)),("date","in",days)]])
    warrant_symbols = {"ASTRW","ASTRW1","HOLUW","HOLUW1","TALKW","TALKW1","HECCW","HECCW1",
                       "MYPSW","MYPSW1","ACACW","ACACW1"}
    require(not any(row["ticker"] in warrant_symbols for row in symbol_rows)
            and not any(set(row["cusips"].split()) & {"04634X111","87427V111","72815G116"} for row in master),
            "REVIEW_EXACT_WARRANT_DISCOVERY")
    require(not any(row["ticker"] in {"GNRS","GNRS1"} and str(row["date"]) == EXIT for row in symbol_rows),
            "REVIEW_OTC_EXACT_OPEN_DISCOVERY")
    inputs["archived_public_itch_sample_receipt"] = ref(HERE.parent.parent/"research/wave12/RESULT.json")
    sample = json_ref(inputs["archived_public_itch_sample_receipt"])["business_evidence"]["native_event"]
    require(sample["symbol"] == "ZM" and sample["exchange_event_utc"].startswith("2023-08-22T"),
            "REVIEW_CORRECT_DATE_ITCH_SAMPLE_DISCOVERY")

    inputs["quote_projection_source"] = ref(SHARADAR/"audit_stocks.py")
    require("boundary=tab.filter(pc.is_in(tab['date'],value_set=wanted_arrow))" in source(inputs["quote_projection_source"]),
            "QUOTE_PROJECTION_SOURCE_CHANGED")
    inputs["raw_quote_quality_summary"] = ref(SHARADAR/"derived/full_price_quality_summary.json")
    quality = json_ref(inputs["raw_quote_quality_summary"])
    require(not query_names.intersection(quality["unknown_metadata_symbols"]),"REVIEW_UNMAPPED_ALIAS")
    catalog, kibot = surviving_kibot_sources(inputs,archive_names)
    require(Fraction(kibot["BCIC"]["open"])*Fraction(1,10) == Fraction(wave13["hcap"]["receiver_nominal_horizon_open_usd"])
            and Fraction(kibot["MYPS"]["open"]) == Fraction(units[ACACU]["successor_common_nominal_open_usd_exact"]),
            "COMPANION_KIBOT_OPEN_DISAGREEMENT")
    documents = forms25(inputs)
    entries = original_open_gate(inputs,quotes,cases.keys())
    actions = parquet(inputs["actions"],ACTION_FIELDS,[[("permaticker","in",sorted(ids)),("date",">=",ENTRY),("date","<=",EXIT)]])
    hcap_action_values = {row["action"]:row["value"] for row in actions if row["permaticker"] == provider(HCAP)
                          and row["action"] in {"acquisitioncash","acquisitionstock"}}
    require(hcap_action_values == {"acquisitioncash":"7.43","acquisitionstock":"0.74"},"HCAP_VENDOR_PATH_CHANGED")
    plan, = parquet(inputs["plans"],["period_id","security_id","horizon_id","signal_available_at","expected_entry_at",
                                    "expected_exit_at"],[[("period_id","=",PERIOD),("security_id","=",GNRS),("horizon_id","=","1m")]])
    gnrs_probe = legacy_same_security_probe(inputs,plan,quotes,actions)
    divisor = period["eligible_denominator"]
    bounds = {sid:unit_sensitivity(units[sid],Fraction(entries[sid]["accepted_snapshot_open"]),divisor)
              for sid in (HOLUU,HECCU)}
    wtre_open = Fraction(str(quotes[WTRE,EXIT]["open"]))
    wtre_entry = Fraction(entries[WTRE]["accepted_snapshot_open"])
    bound = {"two_unadopted_conditional_end_values":["35.00",str(quotes[WTRE,EXIT]["open"])],
             "max_difference_in_weighted_202105_contribution_bps":
             decimal((wtre_open-Fraction(35))/wtre_entry/divisor*10_000),
             "actual_timing_selected":None}
    return {
        "status":"ISSUES","inputs":inputs,"period":PERIOD,"frozen_denominator":divisor,
        "case_findings":[{
            **case,"label_status":labels[sid]["label_status"],"formal_return":None,
            "exact_known_frozen_open_entry":quotes.get((sid,ENTRY)),"existing_adapter_entry_gate":entries[sid],
            "exact_frozen_open_of_original_at_horizon":quotes.get((sid,EXIT)),
            "vendor_actions":[row for row in actions if row["permaticker"] == provider(sid)],
            "new_complete_research_valuation":None,"new_formal_label":None,
        } for sid,case in cases.items()],
        "local_evidence":{
            "kibot_catalog_and_dedup_index":catalog,
            "kibot_companion_common_daily_records":kibot,
            "sharadar_date_only_projection_scope":{"original_daily_rows_from_frozen_qa":quality["counts"]["rows"],
                                                    "retained_boundary_rows":quality["monthly_calendar_boundary_rows"],
                                                    "matching_quote_alias_rows":len(symbol_rows),
                                                    "date_only_not_a_historical_venue_filter":True},
            "issuer_form25":documents,"gnrs_existing_fixed_exit_probe":gnrs_probe,
            "archived_public_itch_sample_scope":{"symbol":sample["symbol"],"event_at":sample["exchange_event_utc"],
                                                  "matches_any_reviewed_security_date":False},
            "hcap_vendor_leg_interpretation":{"action_values":hcap_action_values,
                                               "matches":"Rounded cash-election branch, excludes Sierra Crest and does not encode the default stock-only PTMN leg.",
                                               "exact_default_terms_from_local_data":None,
                                               "local_historical_ptmn_nominal_open_corroborated":"2.39"},
            "wtre_form25_meaning":scope["public_traces"]["wt_issuers_filing_and_rule_note"],
        },
        "bounded_research_illustrations":{"unit_inequalities":bounds,"wtre_conditional_difference":bound,
                                          "hcap_rounded_sensitivity_reused":wave13["hcap"]["rounding_scenario"]["point_estimate"],
                                          "period_or_label_value_filled":None},
        "public_source_links":scope["public_traces"],
        "remaining":{"strict_202105":6,"formal_frozen_all_period_gaps":81,
                     "strict_research_closed_in_wave14":0,"formal_closed_in_wave14":0,
                     "conditional_one_missing_warrant_open_seats":[HOLUU,HECCU],
                     "existing_frozen_entry_adapter_rejections":[ACACU],
                     "cash_policy_status":cash["cash_policy"]["policy_status"],"full_202105_benchmark":None},
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,default=HERE/"review.json")
    output = parser.parse_args().output.resolve()
    require(output.parent == HERE and output.name != "RESULT.json","OUTPUT_OUTSIDE_WAVE14")
    document = build()
    output.write_text(json.dumps(document,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(document["remaining"],ensure_ascii=False,sort_keys=True))


if __name__ == "__main__":
    main()
