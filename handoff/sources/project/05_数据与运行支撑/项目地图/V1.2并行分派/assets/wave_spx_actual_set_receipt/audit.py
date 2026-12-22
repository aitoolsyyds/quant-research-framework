"""Recheck two licensed SPX research cases in the original 03 and 04 boundaries."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from hashlib import sha256
from io import TextIOWrapper
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo
import csv
import json
import sqlite3
import sys
import zipfile

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ROOT = HERE.parents[4]
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = ROOT / "03_风控与交易执行/V1.2自有模拟"
sys.path.insert(0, str(PORTAL))
from domains.historical_performance.asset_research import AssetResearchPreview, preview_path
from domains.user_config.store import SimulationPolicies

FILES = {
    "sep": ("research/wave4/moderator_recheck/evidence.json","02b869d13dbcdfdbd40f4c4d82db22aa3d3407c53e8ab85c9d32f9a3096f7e3f"),
    "oct": ("assets/wave8/fixture/evidence.json","fc5229d894ba20a03c23ed036a9439fca00f7cf7c86a76442e9a165c5cafc2e7"),
    "quote": ("research/wave2/sources/cboe_eod_sample.download","981be1aafe6970e798d5be42f049e6c5b6e507f01cb1509ab513e9bc2e08da24"),
    "set": ("research/wave4/sources/SET_History.csv","935a42df5b199241d47d68f2f99ae84547b80f9976ed7d235890bd708b12a62d"),
    "raw_quote_acquisition": ("research/wave2/RESULT.json","7d44f0b06d1a1ac643769cea460b533f2a661e8471f0596b755a469ce839778d"),
    "raw_set_acquisition": ("research/wave4/RESULT.json","988a5ed0157119df6c8673c0e2c4647cabe50074adb4d4df86dff339b73491d9"),
    "prior_rejection": ("assets/wave17/moderator_canonical_2016/RESULT.json","8c54639d8f3874c4dddcb8b19108639c071dbb1feb408a483487d093501db81b"),
    "legacy_books": ("assets/wave8/moderator_series_replay/verification.json","9fa97509203583840b788a632d67ba08c3faff59c4b4971ec13103a6b3803e6f"),
    "spy": ("research/wave4/moderator_recheck/spy_pending_after_reopen.json","2c6c6b6874ebed282825f7d17a1b7aa0b0e7cfd9ca4f96404f8cb679e376598f"),
    "asset_authority": ("research/wave30/moderator_independent/verification.json","1caba0353d827c153309bed311c636650941c654dabfa0a404e5c93f9ec40c4c"),
    "public": ("assets/wave_spx_actual_set_receipt/PUBLIC_READBACK.json","7c0a05110911b7e1221f6ba9486ce8f3dd87eb888a5fc68c71b5302c44fac7db"),
    "public_2023_table": ("assets/wave_spx_actual_set_receipt/PUBLIC_STANDARD_2023_READBACK.json","a601ea282aab88bc194bc4a1bb18304c5d09f9058f7fdf51f033cd8cda16fd61"),
}
ORIG_CLI = PORTAL / "domains/user_config/replay.py"
ORIG_REGISTRY = PORTAL / "domains/user_config/option_research_packets.json"
GOAL = ROOT / "05_数据与运行支撑/项目地图/V1.2全流程Goal.md"
GOAL_NOTE = ROOT / "05_数据与运行支撑/项目地图/同步记录/2026-12-08_V1.2_现金期权01_02反馈及财报四五月结构完整.json"
READBACK = {
    "sep": ("spx-cash","spx","old_original_native_cli","2023-09-15","C","2023-09-18","4491.72"),
    "oct": ("spx-20231020-put","spx_oct_put","oct_expiry","2023-10-20","P","2023-10-23","4275.70"),
}
LINKS = {
    "cboe_standard_expiry_values": "https://www.cboe.com/index_settlement_values/get_sv_data/S/2023/",
    "cboe_public_set_history": "https://cdn.cboe.com/api/global/us_indices/daily_prices/SET_History.csv",
    "cboe_licensed_indice_definition": "https://cdn.cboe.com/api/global/us_indices/definitions/GlobalIndices.csv",
    "cboe_no_fixed_set_time": "https://cdn.cboe.com/resources/spx/Settlement_of_Standard_AM_Settled_SP_500_Index_Options.pdf#page=1",
    "cboe_spx_terms": "https://www.cboe.com/tradable-products/sp-500/spx-options/spx-specifications",
    "cboe_quote_sample_scope": "https://datashop.cboe.com/option-eod-summary",
    "cboe_main_tick_archive": "https://datashop.cboe.com/main-channel-tick-data",
    "cboe_2023_native_feed_spec": "https://cdn.cboe.com/resources/membership/CBOEStreamingIndex-pdf.pdf",
    "occ_index_option_terms": "https://www.theocc.com/clearance-and-settlement/clearing/index-options",
    "occ_rules_1805_1806": "https://www.theocc.com/getcontentasset/9d3854cd-b782-450f-bcf7-33169b0576ce/dfc3d011-8f63-43f6-9ed8-4b444333a1d0/occ_rules.pdf#page=173",
    "occ_clearing_member_manuals": "https://www.theocc.com/company-information/occ-transformation/manuals-and-user-guides",
}


def check(condition, detail):
    if not condition:
        raise ValueError(detail)


def binding(path, expected=None):
    data = path.read_bytes()
    digest = sha256(data).hexdigest()
    check(expected is None or digest == expected, f"SEALED_SOURCE_MISMATCH:{path}")
    return {"path":str(path.relative_to(ROOT)),"sha256":digest,"bytes":len(data)}


def read(ref):
    path = ROOT / ref["path"]
    return json.loads(path.read_bytes())


def quote_rows(ref, cases):
    with zipfile.ZipFile(ROOT/ref["path"]) as archive:
        names = [n for n in archive.namelist() if n.endswith(".csv")]
        note = archive.read("OptionEOD_Sample_ReadMe.txt").decode()
        check("demonstration purposes only" in note and "historical purchase (T+1)" in note,
              "QUOTE_ARCHIVE_RIGHTS_DOCUMENT_CHANGED")
        result = {}
        for name in names:
            with archive.open(name) as member:
                rows = list(csv.DictReader(TextIOWrapper(member,encoding="utf-8-sig")))
                for key, case in cases.items():
                    q = case["quote"]
                    right = "C" if case["right"] == "call" else "P"
                    contracts = [r for r in rows if r["root"] == "SPX" and r["underlying_symbol"] == "^SPX" and
                                 r["quote_date"] == "2023-08-25" and r["expiration"] == case["expiration"] and
                                 D(r["strike"]) == D(case["strike"]) and r["option_type"] == right]
                    row, = contracts
                    policy_fields = {"bid_1545": "bid", "ask_1545":"ask", "bid_size_1545":"bid_size_contracts",
                                     "ask_size_1545":"ask_size_contracts"}
                    check(all(D(row[k]) == D(q[b]) for k,b in policy_fields.items()), "EXACT_OPTION_QUOTE_CHANGED")
                    result.setdefault(key, {})[name] = {k:row[k] for k in (*policy_fields,"quote_date","expiration","root")}
    check(len(names) == 2 and all(len(matches) == 2 for matches in result.values()), "OPTION_DEMO_COVERAGE_CHANGED")
    return result


def require_cli(args, code):
    output = run([sys.executable,"-B","-m",*args],cwd=PORTAL,capture_output=True,text=True,timeout=35)
    check(output.returncode == code, f"NATIVE_03_04_EXIT:{output.returncode}:{output.stdout}:{output.stderr}")
    return json.loads(output.stdout)


def as_z(t):
    return t.astimezone(timezone.utc).isoformat().replace("+00:00","Z")


def isolation(refs, captured, books, cases):
    checks = {}
    registry = binding(ORIG_REGISTRY,"2138f87db25bced3ca3e3c7b1acb98756fb6d689f2f710a63342fec15fd4404b")
    check(read(registry)["packets"] == {}, "FORMAL_OPTION_APPROVAL_REGISTRY_CHANGED")
    with TemporaryDirectory(prefix="private_03_04_",dir=HERE) as s:
        folder = Path(s)
        policy = folder / "policies.sqlite3"
        SimulationPolicies(policy).initialize()
        preview = AssetResearchPreview(preview_path(folder))
        for slug, (name, _, book_key, date, _, val_day, _) in READBACK.items():
            original = books["commands"][book_key]["reply"]["book"]
            old = captured[slug]["result"]
            case = cases[slug]
            formal = require_cli(["domains.user_config.replay","--policy-db",str(policy),"start","--policy-scope","cash_option",
                                  "--packet",str(ROOT/refs[slug]["path"]),"--packet-sha256",refs[slug]["sha256"]],2)
            check(formal == old, "ORIGINAL_03_ARCHIVED_REJECTION_DRIFT")
            inaccessible = require_cli(["domains.historical_performance.admitted","--state-dir",s,"publish","--source-run-id",
                                        original["run_id"],"--event-upper-seq","4","--experiment-id",
                                        original["config"]["policy"]["strategy_id"],"--policy-scope","cash_option"],2)
            check(inaccessible["reason"] == "ADMITTED_RUN_UNKNOWN", "UNADMITTED_RESEARCH_PROMOTED_TO_04")
            registered = preview.publish_preview(name)
            real_report = preview.view(name, registered["available_at"])
            t = datetime.fromisoformat(registered["available_at"])
            verify_points = {"quote_snapshot":case["quote"]["observed_at_utc"], "settlement_date_16ET": date+"T20:00:00Z",
                             "value_date_16ET": val_day+"T20:00:00Z", "before_actual_private_registration":as_z(t-timedelta(microseconds=1))}
            validity = {k:preview.view(name,cut)["status"] for k,cut in verify_points.items()}
            report = real_report["data"]["report"]
            economic = books["cash_and_04"]["sept" if slug == "sep" else "oct"]["04"]
            expected = {k:report[k] for k in ("report_id","closing_nav","fees","net_return_pct","max_drawdown_pct")}
            check(all(v == "not_yet_available" for v in validity.values()) and real_report["status"] == "available" and
                  all(report[k] == v for k,v in economic.items() if k != "report_id") and
                  report["execution_assumptions"].get("formal_admission") in (None,False)
                  and not report["execution_assumptions"]["actual_fills"],"ORIGINAL_04_RESEARCH_BOUNDARY_DRIFT")
            checks[slug] = {
                "native_03_approval":formal,"native_04_admitted_source_attempt":inaccessible,
                "original_04_research_report":expected,
                "original_04_research_checkpoints":real_report["data"]["checkpoints"],
                "original_04_first_inputs_completed_at":report["first_input_complete_at"],
                "readback_at_historical_quote_expiry_value_and_before_registration":validity,
                "current_private_registration_and_cash_preview":real_report["status"],
                "current_private_registration_is_not_historical_receipt":True,
            }
        with closing(sqlite3.connect(policy.as_uri()+"?mode=ro",uri=True)) as db:
            seen = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            totals = {table:db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] if table in seen else 0
                      for table in ("portfolio_runs","portfolio_events","replay_admissions")}
        check(all(n == 0 for n in totals.values()), "PRIVATE_REJECTION_LEDGER_WROTE_ROWS")
    check(binding(ORIG_REGISTRY) == registry, "ORIGINAL_APPROVAL_REGISTRY_CHANGED")
    return checks, totals, registry


def main(verify):
    refs = {k:binding(LANES/p,h) for k,(p,h) in FILES.items()}
    accepted = {k:read(v) for k,v in refs.items() if k not in ("quote","set")}
    public = accepted["public"]["sources"]
    year = accepted["public_2023_table"]["sources"]
    exact_table = {r["expiration_date"]: r for r in year["standard_2023"]["exact_date_matches"]
                   if (r["trading_symbol"],r["settlement_symbol"]) == ("SPX","SET")}
    pms = {r["expiration_date"]: str(r["settlement_value"])
           for r in year["standard_2023"]["exact_date_matches"]
           if (r["trading_symbol"],r["settlement_symbol"]) == ("SPXW","SPX")}
    check(year["standard_2023"]["status"] == 200 and year["standard_2023"]["row_count"] == 264 and
          set(year["standard_2023"]["sample_row_fields"]) == {
              "description","trading_symbol","expiration_date","settlement_symbol","settlement_value","display_order"} and
          pms == {"2023-09-15":"4450.32","2023-10-20":"4224.16"}, "CBOE_EXPIRATION_ROWS_OR_FIELDS_CHANGED")
    check(public["historical_daily_csv"]["csv_header"] == "DATE,SET" and
          public["historical_daily_csv"]["exact_rows"] == ["09/15/2023,4491.720000","10/20/2023,4275.700000"] and
          len(public["index_definition_csv"]["set_rows"]) == 1 and
          public["index_definition_csv"]["set_rows"][0].split(",")[2:4] == ["TP","MAIN"] and
          "main_tick_20240903.zip" in public["main_tick_public_sample_headers"]["content_disposition"],
          "CBOE_SET_PUBLIC_ROUTE_OR_TIME_FIELDS_CHANGED")
    with (ROOT / refs["set"]["path"]).open(newline="") as stream:
        sets = {datetime.strptime(r["DATE"],"%m/%d/%Y").date().isoformat():D(r["SET"]) for r in csv.DictReader(stream)}
    cases = {k:accepted[k]["cases"][v[1]] for k,v in READBACK.items()}
    quotes = quote_rows(refs["quote"],cases)
    old_rows = accepted["prior_rejection"]["archived_real_research_rejections"]
    old = {k:next(row for row in old_rows if row["source"]["sha256"] == refs[k]["sha256"]) for k in cases}
    books = accepted["legacy_books"]
    native, totals, registry = isolation(refs,old,books,cases)
    original_spy = accepted["spy"]
    spy_event = original_spy["events"][-1]
    check(original_spy["unresolved_expiries"] == 1 and original_spy["contracts_open"] == 0 and
          original_spy["terms"]["settlement_type"] == "physical_etf_shares" and
          original_spy["terms"]["cash_settlement_reference"] is None and
          spy_event["native_evidence"]["actual_cash_or_share_delivery"] is None and
          spy_event["native_evidence"]["actual_exercise"] is None, "SPY_ORIGINAL_PHYSICAL_PENDING_DRIFT")
    final = {}
    for slug,(name, _, book_key, expiry, right, val_day, value) in READBACK.items():
        c = cases[slug]
        q, sr = c["quote"], c["cash_settlement_reference"]
        check(D(sr["value"]) == sets[expiry] == D(str(exact_table[expiry]["settlement_value"])) == D(value),
              "ARCHIVED_AND_CBOE_SET_VALUE_MISMATCH")
        check(sr["cash_value_date"] == val_day and q["source_first_available_at"] is None and
              sr["historical_publication_at_utc"] is None and sr.get("historical_project_ingested_at_utc") is None,
              "ARCHIVE_AVAILABILITY_ALREADY_PRESENT_NEEDS_REVIEW")
        book = books["commands"][book_key]["reply"]["book"]
        native_terms = book["config"]["reference_cuts_utc"]
        proof = book["events"][-1]["native_evidence"]
        check(set(proof.values()) == {None}, "ACTUAL_BROKER_WITNESS_NEEDS_REVIEW")
        last = native[slug]["original_04_research_checkpoints"][-1]
        due = (D(value)-D(c["strike"])) * (1 if right=="C" else -1) * c["premium_multiplier_usd"]
        cash = D(book["config"]["policy"]["starting_cash_cents"])/100 - D(q["ask"])*100+due
        check(D(last["available_cash"]) == cash and
              D(native[slug]["original_04_research_checkpoints"][-2]["receivable_exact"]) == due,
              "PRIVATE_04_CONTRACT_ECONOMICS_CHANGED")
        final[slug] = {
            "instrument_id":c["instrument_id"],"strike":c["strike"],"right":c["right"],
            "asset_licence_scope":"Cboe archive's public specimen for local research evaluation only; both archive members marked demonstration. No dated OPRA/live vendor delivery or licensed historical MAIN receipt found.",
            "archived_nbbo_observation":q,"raw_exact_demo_quote_rows":quotes[slug],
            "quote_first_source_available_at":None,"quote_original_project_intake_receipt":None,
            "official_am_set_business_date":expiry,"official_am_set":str(D(value)),"official_pm_spxw_spx_value":pms[expiry],
            "set_first_published_at":None,"set_original_project_intake_receipt":None,
            "modeled_expiry_valuation_cut":native_terms["expiry"],
            "expected_value_date_under_normal_next_business_day_rule":val_day,
            "modeled_cash_value_at":native_terms["cash_delivery"],
            "actual_historical_cash_value_checkpoint_with_eligible_receipt":None,
            "modeled_receivable_usd":str(due.quantize(D("0.01"))),
            "modeled_closing_cash_usd":str(cash.quantize(D("0.01"))),
            "actual_broker_or_clearing_account_evidence":proof,
            "managed_02_target_and_original_intake":None,
            "native_user_strategy_approval":None,"effective_managed_cash_option_risk_and_account_approval":None,
            "why_missing":{
                "quote_timing_and_licence":"The demo specifies an observation clock; the file is a daily product and no true delivery, eligibility, quote sequence or timestamped intake is in the inspected bundle. Additional documentation would have to bind the exact contract and data input to permitted managed use.",
                "set_publication":"Independent official daily CSV and 2023 Cboe standard expiry JSON prove root, date and value only. Need exact dated, timestamped authoritative final value message, publication audit or historically permitted full-session capture that distinguishes first final matching dissemination from later repeat, correction or preliminary observation and identifies the feed.",
                "actual_project_intake":"Need original timestamp and receipt ID bound to the exact contract/target, quote, SET and checkpoint payloads. 2026 project verification/preview timestamps remain true 2026 evidence only.",
                "checkpoint_vs_broker_credit":"Need the documented historical posting check with its actual receipt for formal modeled posting. For actual cleared cash also need matching broker exercise/position and ledger credit receipt or the clearing member netting report plus broker-level account allocation; include precise credit/availability time and corrections."
            },
            "exact_native_review":native[slug],
        }
    payload = {
        "state":"BOTH_SPX_OFFICIAL_SET_VALUES_CORROBORATED_HISTORICAL_PUBLISH_INTAKE_AND_POSTING_UNVERIFIED",
        "formal_approvals_and_admissions_added":0,"private_managed_database_row_counts":totals,
        "positive_research_previews_reopened":2,"formal_03_04_source_refusals_replayed":4,
        "ongoing_formal_research_blocker_count_per_case":5,"cases":final,
        "local_source_evidence":{
            "original_public_demonstration_research_verified_at":accepted["raw_quote_acquisition"]["verified_at"],
            "original_public_set_file_research_verified_at":accepted["raw_set_acquisition"]["verified_at"],
            "earliest_historical_intake_found":None,"licensed_exact_trade_feed_or_account_statement_in_checked_source_packages":False,
            "settlement_source_boundaries":"Cboe lists SET as TP / MAIN in the 2026 public definition snapshot. Both public 2024 sample file headers fall outside the 2023 target sessions. The exact 2023 feed definition and raw first-final release remain to be evidenced. HTTP Last-Modified dates are response metadata.",
            "scope_sample_vs_data_license":"The archive README distinguishes CGI licensed underlying index values or historical purchasers from non-CGI subscription underlying fields. These example variants carry the same tested SPX option NBBOs. Neither provides a historical project market data receipt or grants further use."
        },
        "separate_spy":{"instrument_id":original_spy["terms"]["instrument_id"],"settlement_type":original_spy["terms"]["settlement_type"],
                        "native_unresolved_expiries":original_spy["unresolved_expiries"],"shares_per_contract":100,
                        "actual_delivery":None,"native_evidence":spy_event["native_evidence"]},
        "goal_22_34_feedback_ref":binding(GOAL_NOTE),
        "native_source_refs":{"registry":registry,"03_cli":binding(ORIG_CLI),"03_accounting":binding(NATIVE/"historical_cash_option.py"),
                              "04_admitted":binding(PORTAL/"domains/historical_performance/admitted.py"),
                              "04_research_preview":binding(PORTAL/"domains/historical_performance/asset_research.py")},
        "input_refs":refs,"primary_authority_links":LINKS,
    }
    out = HERE / "RESULT.json"
    if verify:
        check(json.loads(out.read_bytes()) == payload, "SEALED_RESULT_DIFFERS")
    else:
        out.write_text(json.dumps(payload,indent=2,ensure_ascii=False)+"\n")
    print(payload["state"],len(final),payload["formal_03_04_source_refusals_replayed"],totals,binding(out)["sha256"])


if __name__=="__main__":
    check(sys.argv[1:] in (["stage"],["verify"]),"USE_STAGE_OR_VERIFY")
    main(sys.argv[1]=="verify")
