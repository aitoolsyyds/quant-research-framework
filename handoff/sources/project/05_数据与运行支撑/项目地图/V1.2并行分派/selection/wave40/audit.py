"""Replay exact public eligibility evidence in an isolated copy of the same-pool comparison."""
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal as D, localcontext
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
sys.path[:0] = [str(SEL / key) for key in ("wave37","wave31")]
import replay as prior
from audit_spinoff import ARCHIVE, vendor_rows

M = prior.model
check = prior.check
ref = prior.ref
NAME = "EXACT_PUBLIC_FOUR_IDENTITIES_W40"
SPEC = {
    "192234": ("MCEP","MCEP","59560V208","XNGS","LIMITED_PARTNER_UNIT","Limited partnership common unit",
        ("mcep_exact","mcep_class_tier","mcep_postsplit"), ("2020-04-13","2021-01-20","2021-01-21","2021-01-22"),
        "December 18 prospectus reports the Nasdaq Global Select listing of the outstanding common units. In March an earlier reverse-split release anticipated a Capital Market listing. The later current registration and the January Market notice corroborate the identified Nasdaq security.",
        "Exchange 1.75 MCF shares per unit with any rights/settlement requiring independent account evidence if economic value is needed."),
    "633455": ("INAQU1","INAQU","457821304","XNCM","COMPOSITE_UNIT","One Class A common share and one-third of a redeemable warrant",
        ("inaqu_exact","inaqu_class_tier","inaqu_class_tier_january"), ("2020-09-03","2021-02-09","2021-02-09","2021-02-10"),
        "September issuer IPO announcement described unit trade starting September 3. Issuer later offered elective separation from October 23, with unseparated INAQU continuing. The permitted daily vendor alias starts November 10.",
        "The unit ceased trading and the share and warrant became MILE/MILEW. Precise component allocation, rounding and separately permitted quote/available receipt are needed if economic value is priced."),
    "633502": ("MCACU1","MCACU","62401M205","XNCM","COMPOSITE_UNIT","One common share and one right to one-tenth of a common share",
        ("mcacu_exact_cert","mcacu_exact_issued","mcacu_tier"), ("2020-06-05","2021-02-10","2021-02-10","2021-02-11"),
        "Issuer release confirms June 5 unit trading and listing on Nasdaq Capital Market. January proxy states August 27 actual component separation, after the August 24 projected date; the permitted daily vendor alias starts September 3. The later move to Nasdaq Global Market was for successor common shares.",
        "The unit ceased trading and the common share continued as PLBY, with fractional/effective rights settlement requiring evidence if economic value is priced."),
    "633512": ("AMCIU1","AMCIU","00165R200","XNCM","COMPOSITE_UNIT","One Class A common share and one redeemable warrant",
        ("amciu_exact","amciu_class","amciu_tier"), ("2018-11-16","2021-02-04","2021-02-04","2021-02-05"),
        "Issuer annual report confirms unit trading from November 16 and component separation from December 26, 2018. Unseparated AMCIU remained listed; the permitted daily vendor alias starts January 29, 2019.",
        "The unit ceased trading and successor components became ADN/ADNWW. Component allocation, exact endpoint inputs and historical receipt would be needed if economic value is priced."),
}
SOURCES = {
    "source_public": (HERE / "PUBLIC_EVIDENCE.json","ba732183879304773c22ae3e0ee081460f9a3d32027140eb010378ecd315df0b"),
    "wave37": (SEL / "wave37/RESULT.json","b004781ea4ee6133066822ce89980e1b81bf7d98bbbe278691b0cb924ac6b3f2"),
    "priority": (SEL / "wave37/CLOSURE_PRIORITY.json","c7ef8ba47ccb96e4dd0d456a3ec00282320a7a4d8fa06b2212f0fd587a7b12ba"),
    "classification": (SEL / "wave37/REVIEWED_MEMBERS.csv","36354f142fbe19bed9c08c7b28c447f8adffc25e1385a9d4cf4ac6c1e5b785d2"),
    "prior_gaps": (SEL / "wave37/FORMAL_68_GAPS.csv","a146635996b75e86aa5f85536784255250450522d65eb2742270286c38f6c84d"),
    "replay": (SEL / "wave37/replay.py","a1081baa43bbd54b9e0a926002369e4430a07209c6e836a2ea1aa76dae454137"),
}
LINKS = {
    "mic_conversion": "https://www.iso20022.org/sites/default/files/ISO10383_MIC/ISO10383_MIC_Annexes_April2026.pdf#page=1",
    "inaqu_ipo": "https://www.sec.gov/Archives/edgar/data/1819035/000121390020025847/ea126561ex99-1_insuacquis2.htm",
    "inaqu_continued_unseparated_units": "https://www.nasdaq.com/press-release/insu-acquisition-corp.-ii-class-a-common-shares-and-warrants-to-commence-trading",
    "mcacu_issuer_confirmed_unit_tier_start": "https://www.mcacquisition.com/Mountain-Crest-I/News-Details/2020/httpwww.mcacquisition.cominvestor-relationspress-release-detailsyearMountain-Crest-Acquisition-Corp-Announces-Closing-of-Over-Allotment-Option-in-Connection-With-Its-Initial-Public-Offering/default.aspx",
}


def licensed_evidence():
    vend = [spec[0] for spec in SPEC.values()]
    aliases = [spec[1] for spec in SPEC.values() if spec[1] != spec[0]]
    identities, identity = vendor_rows("tickers", ["ticker","permaticker","name","category","cusips","exchange",
                                          "firstpricedate","lastpricedate","lastupdated"],
                                       [("ticker","in",vend+aliases),("table","==","stocks")])
    events, action = vendor_rows("actions", ["ticker","date","action","contraticker","value"],
                                  [("ticker","in",vend),("date",">=","2018-11-01"),("date","<=","2021-03-02")])
    idx = {r["ticker"]:r for r in identities}
    check(len(idx) == 7 and all(idx[x]["permaticker"] not in SPEC for x in aliases) and
          any(r["ticker"] == "MCEP" and r["date"] == "2020-04-13" and r["value"] == "0.05"
              for r in events), "LICENSED_ALIAS_OR_MCEP_SPLIT_CHANGED")
    for pid, (ticker,official,cusip,*_) in SPEC.items():
        own = idx[ticker]
        check(own["permaticker"] == pid and cusip in own["cusips"].split() and own["exchange"] == "NASDAQ",
              "FROZEN_COMPANY_SECURITY_KEY_MISMATCH")
        if official != ticker:
            check(cusip not in idx[official]["cusips"].split() and
                  any(r["ticker"] == ticker and r["action"] == "listed" and r["contraticker"] == official for r in events),
                  "LICENSED_HISTORICAL_SYMBOL_ALIAS_DRIFT")
    return {
        "licensed_terms": ref(ARCHIVE / "DATA_HANDOFF.md"),
        "identity_ref": identity,"actions_ref":action,"identities":idx,
        "actions":sorted(events,key=lambda r:(r["ticker"],r["date"],r["action"])),
    }


def checked_local_intake(basis, public):
    home = prior.PROJECT / "因子研究与量化选股/研究数据"
    raw = home / "纳斯达克免费数据获取_2026-11-30"
    price = home / "历史纳斯达克资格与价格分段_2026-11-30"
    references = {
        "project_source_rights":basis["input_refs"]["source_rights"],
        "project_eligibility":basis["input_refs"]["eligibility"]["receipt"],
        "licensed_action_delivery":ref(ARCHIVE / "download_manifest.json"),
        "licensed_batch_acceptance":ref(ARCHIVE / "controller_acceptance.json"),
        "free_sec_identity_source":ref(raw / "identity_source_manifest.jsonl"),
        "free_sec_fsds_source":ref(raw / "fsds_manifest.jsonl"),
        "free_nasdaq_event_source":ref(raw / "form25_manifest.jsonl"),
        "free_nasdaq_raw_reference":ref(raw / "reference_manifest.jsonl"),
        "venue_fixed_archive":ref(price / "fixed_delivery_v1_receipt.json"),
        "venue_requests_archive":ref(price / "requests.jsonl"),
        "prior_official_filing_census_research":ref(SEL / "wave36/PUBLIC_SEC_FILINGS.json"),
    }
    subject = {
        k: v["accession"] for k, v in public["sec"].items()
    }
    review = {}
    windows = ("2020-12-31","2021-01-29")
    receipt_time = re.compile(r'(?:received_at|downloaded_at(?:_utc)?|retrieved_at(?:_utc)?|captured_at(?:_utc)?|source_read_at)')
    for title, source in references.items():
        table = M.check_ref(source).read_text()
        hits = {}
        for key, accession in subject.items():
            forms = (accession, accession.replace("-",""))
            lines = [s for s in table.splitlines() if any(code in s for code in forms)]
            if lines:
                hits[key] = {
                    "matching_line_count":len(lines),
                    "same_line_has_capture_or_receipt_field":any(receipt_time.search(line) for line in lines),
                    "historical_cutoff_dates_on_same_lines":{window: sum(window in line for line in lines) for window in windows},
                }
        review[title] = {"source":source,"exact_accession_matches":hits}
    return {
        "checked_registries_and_exact_accession_hits":review,
        "historical_project_first_receipt_at":None,
        "approved_auditable_historical_equivalent_ref":None,
        "disposition":"The observed local source lineage is a research snapshot or later bulk/delivery metadata. Public EDGAR acceptance proves the pre-decision evidence existed publicly by each cutoff. No verified project evidence binds the exact filing to actual intake before each cutoff, and no signed historical-equivalence policy or evidence-bound approval was located in the checked sources.",
        "formal_requirements_remaining":"A binding dated intake or a user-authorized auditable point-in-time equivalent, plus adopted strict eligibility interpretation and reconciled official 02/04 snapshots.",
    }


def verified_seats(frozen, classifications, public, local):
    early = {}
    for (month, sid), source in classifications.items():
        pid = sid.rsplit(":",1)[-1]
        if pid not in SPEC:
            continue
        vendor, official, cusip, segment, cls, description, docs, chronology, remarks, economics = SPEC[pid]
        candidate = frozen[month,sid]
        current = local["identities"][vendor]
        cutoff = M.clock(candidate["membership_cutoff_utc"])
        check((source["symbol"], source["cusip"], source["class"]) == (official,cusip,cls) and
              candidate["membership_ticker"] == vendor and candidate["exchange_at_decision"] == "NASDAQ" and
              source["precise_scenario_excludes"] == "False" and source["broader_scenario_excludes"] == "True" and
              current["firstpricedate"] <= cutoff.date().isoformat() <= current["lastpricedate"],"EARLIER_FROZEN_MEMBERSHIP_DRIFT")
        notices = public["nasdaq"][vendor]
        documents = [public["sec"][k] for k in docs if M.clock(public["sec"][k]["public_accepted_at_utc"]) < cutoff]
        check(len(documents) >= 2, f"EXACT_IDENTITY_AND_CLASS_DOCUMENTS_MISSING:{month}:{sid}")
        latest = max(M.clock(document["public_accepted_at_utc"]) for document in documents)
        check(latest < cutoff and chronology[0] <= cutoff.date().isoformat() < chronology[1] and
              any(official in line for line in notices["notice_lines"]), f"PUBLIC_TIME_NOT_BEFORE_CUTOFF:{month}:{sid}")
        early[month,sid] = {
            "score_month":month,"security_id":sid,"frozen_ticker":vendor,"historical_listing_symbol":official,
            "historical_cusip":cusip,"operating_mic":"XNAS","listing_segment_mic":segment,"class":cls,
            "legal_security":description,"sec_issuer_cik":{"192234":"0001527709","633455":"0001819035","633502":"0001803914","633512":"0001744494"}[pid],
            "predecision_documents":documents,
            "all_linked_primary_sources_final_edgar_acceptance_at":latest.isoformat(),
            "decision_cutoff_utc":cutoff.isoformat(),
            "official_start_of_exact_identity_or_first_trading_session":chronology[0],
            "last_trade_session":chronology[1],"merger_effective_date":chronology[2],
            "marketplace_suspension_date":chronology[3],"chronology_context":remarks,
            "later_exchange_notice":notices,"project_historical_first_receipt_at":None,
            "approved_historical_equivalent":None,"formal_adoption":False,
            "archived_basis":{"daily_first_price_date":current["firstpricedate"],
              "native_decision_input_category":candidate["category_snapshot"],
              "native_entry_open_proof":candidate["entry_proof"],"native_exit_open_proof":candidate["exit_proof"],
              "native_return_state":candidate["outcome"],"native_frozen_label_state":candidate["frozen_label_status"]},
            "scope":"PRIORITY_MISSING" if (vendor == "MCEP") or month == "202101" else "SAME_SECURITY_CONTEMPORANEOUS_VALUED",
            "if_economics_needed":economics,
        }
    check(len(early) == 7 and sum(q["archived_basis"]["native_return_state"] == "UNKNOWN_SLOT" for q in early.values()) == 4,
          "QUALIFICATION_FILTER_IS_SELECTING_ON_FUTURE_RETURNS")
    return early


def adjusted_packets(old, monthly, payments, now):
    packets = prior.benchmark_packets(old, monthly, payments, NAME, now)
    for key, packet in packets.items():
        packet["benchmark_id"] = packet["benchmark_id"].replace("wave37-", "wave40-", 1)
        packet["source"] = ("Wave40 simulated eligibility cutoff to reproduce arithmetic locally" if key == "arithmetic_preview"
                            else "Wave40 present-day public eligibility evidence package received in the actual research clock")
        packet["version"] = "wave40-four-public-identities-private-research"
        for period in packet["periods"]:
            period["eligibility"]["snapshot_id"] = period["eligibility"]["snapshot_id"].replace("wave37-", "wave40-", 1)
    return packets


def output_file(name, data, verify):
    path = HERE / name
    comparison = json.loads(json.dumps(data, default=str, ensure_ascii=False))
    if verify:
        check(prior.read(path) == comparison, f"SEALED_WAVE40_ARTIFACT_CHANGED:{name}")
    else:
        path.write_text(json.dumps(comparison, indent=2, ensure_ascii=False) + "\n")
    return ref(path)


def run(verify):
    source = {key:ref(path, sha) for key,(path,sha) in SOURCES.items()}
    inputs = {n:ref(SEL/suffix,sha) for n,(suffix,sha) in prior.PINS.items()}
    inputs["case_packets"] = []
    earlier = {n:M.load_json(r) for n,r in inputs.items() if n not in {"case_packets","seats","first_members"}}
    baseline = earlier["basis"]
    public = M.load_json(source["source_public"])
    w37 = M.load_json(source["wave37"])
    priority = M.load_json(source["priority"])
    check(w37["formal_original_unknown"] == w37["formal_original_unknown_after"] == 68 and
          priority["formal_unknown_before_after"] == [68,68], "ORIGINAL_68_DRIFT")
    frozen = {prior.key(r):r for r in prior.csv_rows(M.check_ref(inputs["seats"]))}
    classifications = {prior.key(r):r for r in prior.csv_rows(M.check_ref(source["classification"]))}
    formal_gaps = {prior.key(r) for r in prior.csv_rows(M.check_ref(source["prior_gaps"]))}
    local = licensed_evidence()
    horizon = verified_seats(frozen, classifications, public, local)
    eligible_clocks = {key: h for key,h in horizon.items()}
    four = {(label.split()[1], next(sid for (m,sid),h in eligible_clocks.items() if m == label.split()[1] and
              h["frozen_ticker"] == label.split()[0])) for label in priority["qualification_supplement"]["front_of_queue"]}
    check(len(four) == 4 and eligible_clocks.keys() & formal_gaps == four and
          len(frozen) == 7899 and len(formal_gaps) == 68,"FROZEN_FORMAL_POPULATION_OR_PRIORITY_CHANGED")
    old = earlier["old_04_overlay"]
    prior_strict = {key for key,r in classifications.items() if r["precise_scenario_excludes"] == "True"}
    new_eligibility = prior_strict | eligible_clocks.keys()
    prior_extended = {key for key,r in classifications.items() if r["broader_scenario_excludes"] == "True"}
    check(len(prior_strict) == 57 and len(new_eligibility) == 64 and new_eligibility < prior_extended
          and not eligible_clocks.keys() & prior_strict, "PROMOTED_EXACT_MASK_DRIFT")
    recipes = prior.prior_recipes(earlier,inputs,frozen)
    check(not recipes.keys() & new_eligibility, "EXACT_ELIGIBILITY_MASK_OVERLAPS_KNOWN_VALUATION_RECOVERY")
    months = []
    modeled = []
    for month, period in zip(prior.MONTHS,old["periods"],strict=True):
        members = {sid:r for (m,sid),r in frozen.items() if m == month}
        excluded = {sid for m,sid in new_eligibility if m == month}
        values, gross = prior.points_for_month(members,excluded,recipes,period)
        monthly_prior = next(p for p in w37["periods"]["PRE_CUTOFF_EXACT_PUBLIC_IDENTITY"] if p["score_month"] == month)
        keep = set(gross)
        prior_missing = monthly_prior["with_earlier_price_and_cash_scenarios"]["missing_ids"]
        missing = values["with_earlier_price_and_cash_scenarios"]["missing_ids"]
        check(set(missing) == set(prior_missing) & keep and
              sum(item is None for item in gross.values()) == len(missing) and len(gross) == values["research_member_count"],
              "NEW_MASK_MUTATED_STILL_ELIGIBLE_NULLS")
        values["score_month"] = month
        values["prior_exact_scope"] = {k:monthly_prior[k] for k in ("research_member_count","slot_budget_usd","with_earlier_price_and_cash_scenarios")}
        months.append(values)
        modeled.append(gross)
    check([sum(p[key]["missing_count"] for p in months) for key in ("frozen_value_only","with_earlier_price_and_cash_scenarios")] == [49,13],
          "RESHAPED_EXACT_SCOPE_MISSING_COUNTS_CHANGED")
    package_at = (prior.read(HERE / "RESULT.json")["actual_wave40_eligibility_package_at"] if verify
                  else datetime.now(timezone.utc).isoformat())
    check(M.clock(public["actual_read_at_utc"]) <= M.clock(package_at), "PACKAGE_RECEIPT_BEFORE_CAPTURE")
    packets = {NAME:adjusted_packets(old, months, modeled, package_at)}
    native_path = SEL.parent / "portal/performance.py"
    native_spec = spec_from_file_location("wave40_native_04", native_path)
    native = module_from_spec(native_spec)
    native_spec.loader.exec_module(native)
    market_ref = ref(SEL / "wave20/run/202012-202101-202102/market_benchmark.json")
    market = M.load_json(market_ref)["benchmark_04_input"]
    strategies = prior.original_strategies(baseline, horizon,{NAME:new_eligibility},native,market)
    reports, diagnostics = prior.replay_04(native,old,market,baseline,packets)
    artifacts = [
        output_file("ISOLATED_04_PACKETS.json",packets,verify),
        output_file("ISOLATED_04_REPORTS.json",reports,verify),
    ]
    receipt = {
        "state":"FOUR_EXACT_PREDECISION_PUBLIC_IDENTITIES_REPLAYED_SEVEN_MEMBERS_FORMAL_RECEIPT_UNPROVEN",
        "actual_wave40_eligibility_package_at":package_at,
        "actual_public_capture_at":public["actual_read_at_utc"],
        "scoped_security_count":len(SPEC),"scoped_member_months":len(horizon),"prioritized_gap_seats":len(four),
        "other_same_security_valued_seats":len(horizon)-len(four),
        "official_strategy_overlaps":strategies,
        "historical_current_eligibility":list(horizon.values()),
        "point_in_time_limit":"EDGAR timestamps are recorded acceptance rather than exact public dissemination seconds. The dated public accessions predate each cutoff by days or months. Current research package time is explicit and does not backfill original project receipt.",
        "checked_original_or_equivalent_intake":checked_local_intake(baseline,public),
        "frozen_official_unknown_before_after":[68,68],"frozen_official_member_months":7899,
        "new_priced_returns":0,"new_accepted_formal_adoptions":0,
        "private_scenarios": {
            "prior_exact_exclusion_count":len(prior_strict),
            "wave40_exact_exclusion_count":len(new_eligibility),
            "wave40_exact_missing_after_prior_economic_models":sum(p["with_earlier_price_and_cash_scenarios"]["missing_count"] for p in months),
            "prior_category_only_exclusion_count":len(prior_extended),
            "remaining_frozen_only_count":sum(p["frozen_value_only"]["missing_count"] for p in months),
            "periods":months,"same_pool_cumulative_full_return":None,"by_native_report":diagnostics,
            "selection_basis":"One rule applied to every original seat of each of four exact identities during the verified listed-unit interval. The three already valued seats enter this test on the same evidence.",
        },
        "licensed_local_source":local,"additional_primary_references":LINKS,
        "formal_reports_membership_and_ledger_written":False,
        "sealed_inputs":source | inputs | {"original_performance":ref(native_path),"original_market":market_ref},
        "isolated_artifacts":artifacts,
    }
    result = output_file("RESULT.json",receipt,verify)
    print(receipt["state"],len(horizon),len(new_eligibility),
          [p["with_earlier_price_and_cash_scenarios"]["missing_count"] for p in months],result["sha256"])


if __name__ == "__main__":
    check(sys.argv[1:] in (["stage"],["verify"]),"USE_STAGE_OR_VERIFY")
    with localcontext() as ctx:
        ctx.prec = 48
        run(sys.argv[1] == "verify")
