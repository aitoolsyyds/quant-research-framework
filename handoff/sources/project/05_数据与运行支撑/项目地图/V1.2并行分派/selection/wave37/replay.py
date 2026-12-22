"""Read the historical portfolio and reprice the strict-pool candidates without editing the freeze."""
from collections import Counter, defaultdict
from copy import deepcopy
import csv
from datetime import datetime, timezone
from decimal import Decimal as D, localcontext
from importlib.util import spec_from_file_location, module_from_spec
import json
from pathlib import Path
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
PROJECT = HERE.parents[4]
sys.path[:0] = [str(SEL / "wave21"), str(SEL / "wave35")]
import same_pool as model
from audit_membership import ref

MONTHS = ("202012", "202101", "202102")
KIND = "eligible_universe_equal_weight"
SCENARIOS = ("FROZEN_RESEARCH_CONTROL", "PRE_CUTOFF_EXACT_PUBLIC_IDENTITY", "EXTENDED_CATEGORY_WHEN_IDENTITY_CLOCK_UNCLEAR")
PINS = {
    "basis": ("wave21/comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "seats": ("wave21/selected_window_seats.csv", "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
    "old_cases": ("wave24/seat_reconciliation.json", "2958361741893367d7509fb30e47f7a258309c973db921e8befe7fff493d8f22"),
    "dime": ("wave30/ACTUAL_EVIDENCE.json", "419befbe4ca5a6025d26d93e49016540333994ff0a2de64e7818860e45d30f44"),
    "vrnt": ("wave31/RESULT.json", "364b20d32f2bed8ec8df5bc24d38389cbdd78d0d6f45f70caa9079b135190520"),
    "continuity": ("wave32/RESULT.json", "65f5f2e211835999f64b50c82a5f35268517175eeeadd31c8c1b7defbabbda6a"),
    "wave33": ("wave33/RESULT.json", "b0f10b44395133dcc8c64a33c8717682d3e6cd6934d5599402d22d179d53d58a"),
    "old_04_overlay": ("wave33/ISOLATED_BENCHMARK.json", "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367"),
    "zero_open_cases": ("wave34/RESULT.json", "18606d04542d88f21d7cb739a39e4d0acbc0b1cec36b19ca01fa542dc0d4027f"),
    "first_members": ("wave35/AUDITED_SEATS.csv", "89d3ac913fc83ef16949d10445cb538f40520fb2d32f31d81e174ab9dfe433ae"),
    "additional_members": ("wave36/RESULT.json", "9587e76c8712ef2446384e6314916ea1428bc6b579b04c8e46ca8f7fcb793085"),
    "additional_member_clocks": ("wave36/EXACT_CUSIP_TIMING.json", "9deb59b2f755628212f909df344356a1d3715e75d16b1c9b4e40c4b9f628a5f6"),
    "independent_prior_readback": ("wave36/INDEPENDENT_READBACK.json", "b6814e7ea4d023084c658eec2bcd0fcd8fbd62af64afc6fc736ab74ebf90678d"),
}


def check(condition, note):
    if not condition:
        raise ValueError(note)


def read(path):
    return json.loads(path.read_bytes())


def dump(kind, value):
    (HERE / kind).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def csv_rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def write_csv(name, rows):
    with (HERE / name).open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def key(row):
    return str(row["score_month"]), row["security_id"]


def identities(first, later, clocks, exact35, seats):
    primary, secondary = set(), set()
    classification = {}
    timings = {key(r): r for r in clocks["seat_timing"]}
    for row in first:
        seat = key(row)
        source = exact35[row["security_id"]]
        check(row["historical_cusip"] == source["cusip"] and row["historical_symbol"] == source["symbol"] and
              row["pre_decision_sources"], "WAVE35_IDENTITY_AND_CATEGORY_JOIN")
        primary.add(seat)
        classification[seat] = {"symbol": source["symbol"], "cusip": source["cusip"],
             "class": row["historical_legal_class"], "venue": row["historical_venue"],
             "precise_public_timing": "EXACT_CUSIP_PUBLIC_BEFORE_CUTOFF",
             "identity_reference": source["source"], "scope_origin": "Wave35",
             "exclusion_reason": row["semantic_exclusion_basis"]}
    for row in later["candidate_timeline"]:
        seat = key(row)
        clock = timings[seat]
        check(seat not in classification and clock["state"] == row["state"] and
              clock["historical_cusip"] == row["historical_cusip"], "WAVE36_DUPLICATE_OR_CLOCK_CONFLICT")
        excluded = row["state"] == "UNIT_OR_PAIRED_SECURITY_BEFORE_CUTOFF"
        exact = clock["exact_cusip_timing"] == "EXACT_CUSIP_PUBLIC_BEFORE_CUTOFF"
        if excluded:
            (primary if exact else secondary).add(seat)
        exact_paper = clocks["dated_cusip_evidence"].get(row["frozen_ticker"], {})
        prior_ref = (row["marketplace_notice"] or {}).get("source")
        eligible_docs = [source.get("source", source.get("url")) for source in row["issuer_class_sources"]]
        classification[seat] = {"symbol": row["historical_symbol"], "cusip": row["historical_cusip"],
             "class": row["class"], "venue": row["historical_venue"],
             "precise_public_timing": clock["exact_cusip_timing"],
             "identity_reference": " | ".join(dict.fromkeys(
                 v for v in [prior_ref, exact_paper.get("document"), *eligible_docs] if v)),
             "scope_origin": "Wave36",
             "exclusion_reason": row["state"] if excluded else ""}
    check(len(classification) == 161 and classification.keys() <= seats.keys() and
          len(primary) == 57 and len(secondary) == 37 and not primary.intersection(secondary), "REVIEWED_MASK_CHANGED")
    return classification, primary, secondary


def prior_recipes(prior, inputs, old_seats):
    recipes = {}
    for row in prior["old_cases"]:
        if not row.get("overlay"):
            continue
        overlay = row["overlay"]
        k = key(row)
        base = old_seats[k]
        status = overlay["status"]
        sources = overlay.get("source_refs", [])
        if status == "MERGER_ECONOMIC_RECEIVABLE_RESEARCH":
            source_packet, = [r for r in sources if r["path"].endswith("03_packet.json")]
            receipt = source_packet | {"path": str(PROJECT / source_packet["path"])}
            native = model.load_json(receipt)
            check(native["seat"]["security_id"] == k[1] and str(native["seat"]["score_month"]) == k[0],
                  "CASE_PACKET_IDENTITY_CHANGED")
            per_unit = D(native["evidence"]["usd_per_share"])
            check(per_unit * D(base["modeled_quantity"]) == D(overlay["model_receivable_usd"]),
                  "CASH_RECEIVABLE_PER_UNIT_DIFFERS")
            recipes[k] = ("CASH_RECEIVABLE_LEGAL_ONLY", per_unit)
            inputs["case_packets"].append(receipt)
        elif status == "ORIGINAL_OPEN_EXIT_SIMULATED":
            recipes[k] = ("TWO_LEG_PRICE_RESEARCH", D(base["exit_open"]))
        elif status == "UNOPENED_EQUAL_WEIGHT_CASH_POLICY_PENDING":
            check(row["official_no_execution"] is True and not base["modeled_quantity"], "ASSUMPTION_CASH_WRONG_SEAT")
            recipes[k] = ("UNOPENED_CASH_POLICY_PENDING",)
        else:
            raise ValueError(f"UNEXPECTED_PRIOR_SCENARIO:{status}")
    for rec in prior["continuity"]["isolated_overlays"]:
        k = key(rec)
        check(k not in recipes, "DUPLICATE_CONTINUITY_CASE")
        recipes[k] = ("TWO_LEG_PRICE_RESEARCH", D(old_seats[k]["exit_open"]))
    dime = prior["dime"]["dime_separate_holder_reconstruction"]
    recipes["202012", "SHARADAR:197133"] = ("HYPOTHETICAL_SEPARATE_HOLDER_FRACTION",
          D(prior["dime"]["cases"]["DCOM1"]["ratio"]), D(dime["vendor_average_usd"]), D(0))
    vrnt = prior["vrnt"]
    child = next(row["open"] for row in vrnt["observed_quotes"] if row["ticker"] == "CGNT")
    recipes[key(vrnt["isolated_overlay"])] = ("PARENT_AND_SPINOFF_RESEARCH",
                   D(old_seats[key(vrnt["isolated_overlay"])]["exit_open"]), D(child))
    fbss = prior["wave33"]["fbss"]
    recipes["202102", "SHARADAR:196375"] = ("HYPOTHETICAL_SEPARATE_HOLDER_FRACTION",
          D("0.675"), D(fbss["exact_vendor_unadjusted_average"]), D(fbss["distribution_per_old_share_usd"]))
    check(len(recipes) == 36, "PRIOR_SCENARIOS_NOT_36")
    return recipes


def prior_value(recipe, old, budget):
    mode, *params = recipe
    if mode == "UNOPENED_CASH_POLICY_PENDING":
        return D(0), D(0)
    open_ = D(old["entry_open"])
    q = model.entry_size(open_, budget)
    buy = model.cents(q * open_)
    fee = model.cents(buy * model.RATE)
    if mode == "CASH_RECEIVABLE_LEGAL_ONLY":
        proceeds = q * params[0]
    elif mode == "HYPOTHETICAL_SEPARATE_HOLDER_FRACTION":
        ratio, close, distribution = params
        check(D(0) < q * ratio < 1, "CASH_IN_LIEU_MODEL_UNIT_CHANGED")
        proceeds = model.cents(q * ratio * close) + model.cents(q * distribution)
    elif mode == "PARENT_AND_SPINOFF_RESEARCH":
        parent, child = [model.cents(q * x) for x in params]
        proceeds = parent + child
        fee += model.cents(parent * model.RATE) + model.cents(child * model.RATE)
    else:
        check(mode == "TWO_LEG_PRICE_RESEARCH", "UNSUPPORTED_RECIPE")
        proceeds = model.cents(q * params[0])
        fee += model.cents(proceeds * model.RATE)
    return proceeds - buy, fee


def frozen_value(old, budget):
    if old["outcome"] == "UNKNOWN_SLOT":
        return None
    if old["outcome"] == "MODEL_CASH_RETAINED":
        check(D(old["entry_open"]) * model.UNIT > budget, "CASH_SEAT_NEEDS_REMATCH")
        return D(0), D(0)
    check(old["outcome"] == "COMPLETE_MODELED_SLOT", "FROZEN_SEAT_OUTCOME_UNKNOWN")
    enter, close, distribution = map(D, (old["entry_open"], old["exit_open"], old["cash_income_per_unit"]))
    qty = model.entry_size(enter, budget)
    parts = model.settled(qty, enter, close, distribution, budget)
    gross = parts["sell_notional"] - parts["buy_notional"] + parts["economic_income"]
    return gross, parts["buy_fee"] + parts["sell_fee"]


def points_for_month(base, removed, recipe_index, native_period):
    members = sorted(set(base) - removed)
    budget = model.CAPITAL / len(members)
    frozen, prior, modeled_cash, research_cases = {}, {}, 0, []
    for code in members:
        old = base[code]
        value = frozen_value(old, budget)
        frozen[code] = value
        if old["outcome"] == "MODEL_CASH_RETAINED":
            modeled_cash += 1
        k = key(old)
        if k in recipe_index:
            check(value is None, "PRIOR_OVERLAY_SHADOWS_KNOWN_FROZEN_VALUE")
            value = prior_value(recipe_index[k], old, budget)
            research_cases.append(k[1])
        prior[code] = value
    result = {"from": native_period["start_at"], "to": native_period["end_at"],
              "frozen_member_count": len(base), "research_member_count": len(members),
              "slot_budget_usd": budget, "removed_member_count": len(removed),
              "removed_frozen_valued": sum(base[code]["outcome"] != "UNKNOWN_SLOT" for code in removed),
              "removed_frozen_unknown": sum(base[code]["outcome"] == "UNKNOWN_SLOT" for code in removed),
              "retained_original_model_cash": modeled_cash, "earlier_valuation_cases_recomputed": len(research_cases)}
    for name, data in (("frozen_value_only", frozen), ("with_earlier_price_and_cash_scenarios", prior)):
        absent = sorted(code for code, value in data.items() if value is None)
        gross = sum((value[0] for value in data.values() if value is not None), D(0))
        fees = sum((value[1] for value in data.values() if value is not None), D(0))
        result[name] = {"missing_count": len(absent), "missing_ids": absent,
                        "known_gross_pnl_usd": gross, "known_model_fees_usd": fees,
                        "known_net_contribution_decimal": (gross-fees)/model.CAPITAL,
                        "known_net_decimal_at_covered_seats_only": (gross-fees)/model.CAPITAL*len(members)/(len(members)-len(absent)),
                        "full_same_pool_return": None}
    return result, prior


def original_strategies(basis, classifications, masks, official_04, market):
    targets = model.load_json(basis["input_refs"]["target_scan"])
    receipts = {}
    for strategy, evidence in basis["original_strategy_reports"].items():
        report = model.load_json(evidence["report_ref"])
        ledger = model.load_json(evidence["04_input_ref"])
        book = model.load_json(evidence["source_book_ref"])
        check(official_04.build_report(ledger, market) == report, "NATIVE_ORIGINAL_04_MISMATCH")
        folder = Path(evidence["source_book_ref"]["path"]).parent
        sqlite = folder / "ledger.sqlite3"
        packet = folder / "03_packet.json"
        with sqlite3.connect(sqlite.as_uri() + "?mode=ro&immutable=1", uri=True) as database:
            native_rows = database.execute("SELECT snapshot FROM portfolio_events ORDER BY seq").fetchall()
        events = [json.loads(row[0]) for row in native_rows]
        check(events == book["events"], "NATIVE_SQLITE_BOOK_MISMATCH")
        audited_ids = {k[1] for k in classifications}
        selected = {(r["receipt"]["period_id"], r["envelope"]["target_id"]): r["envelope"] for r in targets
                    if r["receipt"]["factor_id"] == strategy and r["receipt"]["period_id"] in MONTHS}
        frozen_packet = read(packet)
        check(len(selected) == len(frozen_packet["periods"]) == 3, "FULL_TARGET_SCOPE_CHANGED")
        overlap = {"targets": [], "fills": [], "positions": []}
        rejected = defaultdict(set)
        count = 0
        for snapshot in frozen_packet["periods"]:
            target = snapshot["target"]
            m = target["target"]["period_id"]
            check(target == selected[m, target["target_id"]], "TARGET_PACKET_FROZEN_REPLAY_MISMATCH")
            for pos in target["target"]["positions"]:
                count += 1
                k = (m, pos["security_id"])
                if k in classifications:
                    overlap["targets"].append({"score_month": m, "security_id": k[1], "rank": pos["rank"],
                                                "historical_class": classifications[k]["class"]})
                for name, exclusions in masks.items():
                    if k in exclusions:
                        rejected[name].add(k)
        checked_fills, checked_positions = 0, 0
        section_clock = [model.clock(snapshot["open_at"]) for snapshot in frozen_packet["periods"]]
        for row in events:
            stamp = model.clock(row["as_of"])
            relevant = [MONTHS[i] for i, point in enumerate(section_clock) if point <= stamp]
            current = relevant[-1]
            prior = relevant[-2] if len(relevant)>1 and section_clock[-len(MONTHS)+len(relevant)-1] == stamp else current
            for fill in row.get("fills", []):
                checked_fills += 1
                k = (current if fill["side"] == "buy" else prior, fill["security_id"])
                if k[1] in audited_ids:
                    overlap["fills"].append({"owning_score_month": k[0], "as_of": row["as_of"], **fill})
                for name, exclusions in masks.items():
                    if k in exclusions:
                        rejected[name].add(k)
            for code, units in row.get("positions", {}).items():
                checked_positions += 1
                if code in audited_ids:
                    overlap["positions"].append({"candidate_score_month": current, "security_id": code,
                                                 "as_of": row["as_of"], "units": units, "event": row["kind"]})
                # Check across all months for any receipt exclusion of an actually held ID.
                for name, exclusions in masks.items():
                    if any(code == pid for _, pid in exclusions):
                        rejected[name].add((current, code))
        check(count == 30 and checked_fills == evidence["fills"] and not any(rejected.values()),
              "STRICT_EXCLUSION_HAS_ORIGINAL_STRATEGY_EXPOSURE")
        receipts[strategy] = {"report_id": report["report_id"], "target_positions_checked": count,
                    "native_events_checked": len(events), "fill_rows_checked": checked_fills,
                    "position_snapshot_rows_checked": checked_positions, "reviewed_member_overlap": overlap,
                    "excluded_candidate_target_fill_position_overlap": {name: [] for name in masks},
                    "original_inputs": [*evidence.values()][:3] + [ref(packet), ref(sqlite)]}
    return receipts


def benchmark_packets(packet, month_results, repriced, name, available):
    working = deepcopy(packet)
    working.update(benchmark_id=f"wave37-{name.lower()}-arithmetic-preview",
                   source="Wave37 offline public identity reconstruction and replay of conditional prices; counterfactual cutoff for arithmetic only",
                   version="wave37-isolated-research-v1",
                   cost_policy="Per-month $1000 / retained member count, original six-decimal notional, fee and valuation rules. No imputation for remaining prices or fees.")
    for idx, period in enumerate(working["periods"]):
        result = month_results[idx]
        price = repriced[idx]
        period["available_at"] = available
        period["eligibility"]["members"] = sorted(price)
        period["eligibility"]["snapshot_id"] = f"wave37-{name.lower()}-{MONTHS[idx]}"
        period["cost_fraction"] = str(result["with_earlier_price_and_cash_scenarios"]["known_model_fees_usd"] / model.CAPITAL)
        period["member_gross_returns"] = {code: (str(v[0] / result["slot_budget_usd"]) if v is not None else None)
                                         for code, v in price.items()}
    honest = deepcopy(working)
    honest.update(benchmark_id=f"wave37-{name.lower()}-actual-archive-clock",
                  source="Wave37 actual reconstructed snapshot receipt after all historical windows")
    for period in honest["periods"]:
        period["eligibility"]["available_at"] = available
    return {"arithmetic_preview": working, "actual_reconstructed_receipt_clock": honest}


def replay_04(native, original, market, basis, all_packets):
    output, diagnostics = {}, {}
    for strategy, bindings in basis["original_strategy_reports"].items():
        ledger = model.load_json(bindings["04_input_ref"])
        formal = model.load_json(bindings["report_ref"])
        base = native.build_report(ledger, market)
        check(base == formal and base["benchmarks"][KIND] == {"status": "missing", "reason": "BENCHMARK_NOT_SUPPLIED"},
              "FORMAL_04_BASELINE_DRIFT")
        output[strategy], diagnostics[strategy] = {}, {}
        archived = native.build_report(ledger, {**market, KIND: original})
        check(archived["benchmarks"][KIND]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING", "ARCHIVED_RESEARCH_MISMATCH")
        for scenario, variants in all_packets.items():
            output[strategy][scenario], diagnostics[strategy][scenario] = {}, {}
            for name, packet in variants.items():
                reason = "ELIGIBILITY_NOT_POINT_IN_TIME" if name != "arithmetic_preview" else "ELIGIBLE_MEMBER_RETURN_MISSING"
                report = native.build_report(ledger, {**market, KIND: packet})
                check({key for key in report if report[key] != base[key]} <= {"report_id", "benchmark_input_sha256", "benchmarks"}
                      and report["benchmarks"]["market"] == base["benchmarks"]["market"] and
                      report["benchmarks"][KIND]["reason"] == reason and "cumulative_net_return_pct" not in report["benchmarks"][KIND],
                      "NATIVE_04_RESEARCH_BOUNDARY_VIOLATED")
                monthly = []
                for i, p in enumerate(packet["periods"]):
                    check_single = native.benchmark_result(KIND, {**packet, "periods": [p]}, ledger, report["valuations"][i:i+2])
                    check(check_single["reason"] == reason, "NATIVE_04_PERIOD_REASON_MISMATCH")
                    missing = sorted(k for k, v in p["member_gross_returns"].items() if v is None)
                    if name == "arithmetic_preview":
                        check(check_single["missing_members"] == missing, "NATIVE_04_PERIOD_MISSING_IDS_MISMATCH")
                    monthly.append({"score_month": MONTHS[i], "reason": reason, "expected_missing_count": len(missing)})
                output[strategy][scenario][name] = report
                diagnostics[strategy][scenario][name] = monthly
    return output, diagnostics


def gap_list(seats, prior, recipes, research, classification, one, extra):
    old = {key(v): v for v in prior["old_cases"]}
    company = {(v["month"], v["security_id"]): v for v in prior["wave33"]["per_seat"]}
    market = {key(v): v for v in prior["zero_open_cases"]["per_seat"]}
    rows = []
    unresolved = {k: v for k, v in seats.items() if v["outcome"] == "UNKNOWN_SLOT"}
    check(len(unresolved) == len(old) == 68 and unresolved.keys() == old.keys(), "FROZEN_68_SEAT_IDENTITY_DRIFT")
    for k, row in sorted(unresolved.items()):
        missing_parts = []
        support = "prior frozen disposition"
        a, f = old[k], company.get(k)
        if f:
            missing_parts.append(f["exact_missing_evidence"])
            support = "Wave33 company-action source"
        if k in market:
            endpoint = market[k]
            for side in endpoint["missing_sides"]:
                value = endpoint["endpoints"][side]
                missing_parts.append(f"{side} {value['scheduled_open_utc']} / {endpoint['historical_cusip']} — " +
                                     value["exact_missing_evidence"])
            support = "Wave34 original volume and Nasdaq report scope"
        if not missing_parts:
            missing_parts.append(a["remaining_closure_evidence"])
        if k in recipes:
            mode = recipes[k][0]
            if mode == "HYPOTHETICAL_SEPARATE_HOLDER_FRACTION":
                missing_parts.append("Formal acceptance requires actual fractional netting/holder allocation and exchange-agent pricing/cash timing for the exact virtual-slot policy, or admissible scenario-only handling.")
            elif mode == "UNOPENED_CASH_POLICY_PENDING":
                missing_parts.append("Document the admitted eligibility before the cutoff and adopt the unopened same-pool cash rule in the formal workflow.")
            elif mode == "TWO_LEG_PRICE_RESEARCH":
                missing_parts.append("Confirm matched common class and admissible opening execution or recognize statutory carry with each issuer and venue interval.")
            elif mode == "PARENT_AND_SPINOFF_RESEARCH":
                missing_parts.append("Obtain historical entitlement, tradable parent and child openings, and historical source intake; prior hypothetical same-account handling remains isolated.")
        flags = "fresh_open_required" if k in market else "economic_policy_or_receipt"
        rows.append({"score_month": k[0], "security_id": k[1], "ticker": row["membership_ticker"],
                    "entry_at": row["entry_at"], "exit_at": row["exit_at"], "old_label_status": row["frozen_label_status"],
                    "formal_frozen_gap": True, "earlier_isolated_valuation_route": recipes[k][0] if k in recipes else "",
                    "strict_precise_public_scenario": ("removed_by_category" if k in one else "retained" if k in research else "retained_value"),
                    "broader_classification_scenario": ("removed_by_category" if k in one|extra else "retained" if k in research else "retained_value"),
                    "historical_public_identity": classification.get(k, {}).get("precise_public_timing", ""),
                    "priority_route": flags, "concrete_formal_closure": " | ".join(missing_parts),
                    "evidence_group": support})
    return rows


def main(verify):
    inputs = {n: ref(SEL / suffix, sha) for n, (suffix, sha) in PINS.items()}
    inputs["case_packets"] = []
    inputs["wave35_public_identity"] = ref(HERE / "WAVE35_PUBLIC_IDENTITY.json")
    prior = {n: model.load_json(r) for n, r in inputs.items() if n not in {"case_packets", "seats", "first_members"}}
    basis = prior["basis"]
    old = prior["old_04_overlay"]
    seats = {key(r): r for r in csv_rows(model.check_ref(inputs["seats"]))}
    check(len(seats) == 7899 and basis["selected_window"]["unknown_seats"] == 68 and
          basis["quarterly_full_mother_return"] is None, "FROZEN_POPULATION_OR_DENOMINATOR")
    members = {m: {security: r for (month, security), r in seats.items() if month == m} for m in MONTHS}
    classification, exact, extra = identities(csv_rows(model.check_ref(inputs["first_members"])), prior["additional_members"],
                            prior["additional_member_clocks"], prior["wave35_public_identity"], seats)
    masks = dict(zip(SCENARIOS, (set(), exact, exact|extra), strict=True))
    recipes = prior_recipes(prior, inputs, seats)
    check(recipes.keys() <= seats.keys() and not recipes.keys() & masks[SCENARIOS[2]],
          "PRESERVED_PRIOR_CASE_INTERSECTS_EXCLUSIONS")
    before_overlay = {}
    for month, period in zip(MONTHS, old["periods"], strict=True):
        check(set(period["member_gross_returns"]) == set(period["eligibility"]["members"]) == members[month].keys(),
              "WAVE33_PACKET_IS_NOT_SAME_ORIGINAL_ELIGIBILITY_SET")
        for code, value in period["member_gross_returns"].items():
            if value is None:
                before_overlay[month, code] = seats[month, code]
    check(len(before_overlay) == 32, "W33_GAP_COUNT_DRIFT")
    available = read(HERE / "RESULT.json")["actual_local_research_recorded_at"] if verify else datetime.now(timezone.utc).isoformat()
    performance = SEL.parent / "portal/performance.py"
    spec = spec_from_file_location("wave37_native_04", performance)
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    inputs["original_04_source"] = ref(performance)
    market_path = SEL / "wave20/run/202012-202101-202102/market_benchmark.json"
    inputs["original_market_benchmark"] = ref(market_path)
    market = read(market_path)["benchmark_04_input"]
    strategies = original_strategies(basis, classification, masks, native, market)
    all_packets, all_periods, csv_values = {}, {}, []
    for scenario, exclusions in masks.items():
        period_results, values = [], []
        for month, p in zip(MONTHS, old["periods"], strict=True):
            removed = {sid for m, sid in exclusions if m == month}
            summary, settlements = points_for_month(members[month], removed, recipes, p)
            if not exclusions:
                original = next(r for r in basis["periods"] if r["score_month"] == month)
                check(summary["frozen_value_only"]["known_net_contribution_decimal"] ==
                      D(original["known_net_contribution_at_mother_denominator"]), "ORIGINAL_NET_CONTRIBUTION_REPLAY_DIFFERS")
                check(summary["with_earlier_price_and_cash_scenarios"]["known_model_fees_usd"]/model.CAPITAL ==
                      D(p["cost_fraction"]), "WAVE33_COST_REPLAY_DIFFERS")
                budget = summary["slot_budget_usd"]
                for code, result in settlements.items():
                    archived = p["member_gross_returns"][code]
                    check((result is None and archived is None) or (result is not None and archived is not None and
                        abs(result[0]/budget-D(archived)) < D("1e-42")), f"WAVE33_GROSS_REPRICE_DIFFERS:{month}/{code}")
            summary["score_month"] = month
            period_results.append(summary)
            values.append(settlements)
            a, b = summary["frozen_value_only"], summary["with_earlier_price_and_cash_scenarios"]
            csv_values.append({"scope": scenario, "score_month": month, "frozen_members": summary["frozen_member_count"],
                               "excluded_members": summary["removed_member_count"], "replayed_members": summary["research_member_count"],
                               "new_slot_budget_usd": summary["slot_budget_usd"], "frozen_repriced_missing": a["missing_count"],
                               "archived_research_repriced_missing": b["missing_count"], "earlier_overlays_resized": summary["earlier_valuation_cases_recomputed"],
                               "known_frozen_partial_net_pct": a["known_net_contribution_decimal"]*100,
                               "known_archived_research_partial_net_pct": b["known_net_contribution_decimal"]*100,
                               "full_net_return": None})
        all_periods[scenario] = period_results
        all_packets[scenario] = benchmark_packets(old, period_results, values, scenario, available)
    expectations = ((68, 32), (53, 17), (49, 13))
    for choices, expectation in zip(all_periods.values(), expectations, strict=True):
        check(tuple(sum(row[key]["missing_count"] for row in choices) for key in
                   ("frozen_value_only", "with_earlier_price_and_cash_scenarios")) == expectation,
              "EXACT_RESEARCH_MISSING_COUNT_DRIFT")
    reports, diagnostic = replay_04(native, old, market, basis, all_packets)
    candidate_members = [{"score_month": m, "security_id": sid, **facts, "precise_scenario_excludes": (m,sid) in exact,
                            "broader_scenario_excludes": (m,sid) in exact|extra,
                            "original_first_receipt_at": None, "formal_membership_modified": False}
                         for (m,sid), facts in sorted(classification.items())]
    gaps = gap_list(seats, prior, recipes, before_overlay, classification, exact, extra)
    if not verify:
        write_csv("REVIEWED_MEMBERS.csv", candidate_members)
        write_csv("SENSITIVITY.csv", csv_values)
        write_csv("FORMAL_68_GAPS.csv", gaps)
        dump("ISOLATED_04_PACKETS.json", all_packets)
        dump("ISOLATED_04_REPORTS.json", reports)
    else:
        check(read(HERE / "ISOLATED_04_PACKETS.json") == all_packets and
              read(HERE / "ISOLATED_04_REPORTS.json") == reports, "NATIVE_REPLAY_ARTIFACT_CHANGED")
        for filename, rows in (("REVIEWED_MEMBERS.csv", candidate_members), ("SENSITIVITY.csv", csv_values),
                               ("FORMAL_68_GAPS.csv", gaps)):
            expected = [{k: "" if v is None else str(v) for k,v in r.items()} for r in rows]
            check(csv_rows(HERE / filename) == expected, f"CSV_READBACK_CHANGED:{filename}")
    output = {"state": "OFFLINE_STRICT_POOL_RESEARCH_REPLAYED",
              "actual_local_research_recorded_at": available,
              "formal_original_unknown": 68, "formal_original_unknown_after": 68, "formal_new_returns": 0,
              "formal_original_mother_member_months": len(seats),
              "scope": "Eligibility only screened before viewing prices. Earlier 36 private price, cash and entitlement scenarios retained as modeled properties. All kept holdings repriced with $1000 per month and new equal weights. No new valuation, actual fill, cash receipt or historical project intake asserted.",
              "original_strategies": strategies, "periods": all_periods,
              "original_04_direct_readback": diagnostic,
              "eligibility_availability_rule": "Use real 2026 candidate census receipt for legitimate 04 path, which rejects historical point-in-time. Counterfactual cutoff in arithmetic preview solely exposes the originally native exact missing-key list.",
              "sources": inputs,
              "isolated_artifacts": [ref(HERE / file) for file in ("REVIEWED_MEMBERS.csv", "SENSITIVITY.csv",
                                                         "FORMAL_68_GAPS.csv", "ISOLATED_04_PACKETS.json", "ISOLATED_04_REPORTS.json")]}
    if verify:
        check(read(HERE / "RESULT.json") == json.loads(json.dumps(output, default=str)), "RESULT_RECEIPT_CHANGED")
    else:
        dump("RESULT.json", output)


if __name__ == "__main__":
    check(sys.argv[1:] in (["stage"], ["verify"]), "USE_STAGE_OR_VERIFY")
    with localcontext() as ctx:
        ctx.prec = 48
        main(sys.argv[1] == "verify")
