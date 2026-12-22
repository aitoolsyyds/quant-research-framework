"""Read the original Q1 benchmark and strategy boundaries, and replay research-only membership."""
from collections import Counter
import csv
from datetime import date, datetime, time, timezone
from decimal import Decimal as D, localcontext
from hashlib import file_digest
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
PROJECT = HERE.parents[4]
sys.path.insert(0, str(SELECTION / "wave21"))
import same_pool as model

MONTHS = ("202012", "202101", "202102")
ROOT = PROJECT / "02_因子研究与量化选股"
SPEC = ROOT / "研究框架/deliveries/v3_engineering_20261130_01/首轮完整研究方案_v3.md"
CONFIG = ROOT / "中控/首轮实验已授权配置_v1.json"
BUILD = ROOT / "研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/build_membership_v2.py"
PINS = {
    "comparison": (SELECTION / "wave21/comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "seats": (SELECTION / "wave21/selected_window_seats.csv", "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
    "archive_inventory": (SELECTION / "wave14/review.json", "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"),
    "wave34": (SELECTION / "wave34/RESULT.json", "18606d04542d88f21d7cb739a39e4d0acbc0b1cec36b19ca01fa542dc0d4027f"),
    "wave33": (SELECTION / "wave33/ISOLATED_BENCHMARK.json", "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367"),
}
QUARTERS = {
    "2020q3": ("2020-09-15", "2020-10-02", "82c14aef191699ae4bdb98c4b0649c839ee74a751e578cf2f16e33ff54d892b4"),
    "2020q4": ("2020-12-15", "2021-01-08", "f43fb005a6f6171741b06dd9b53599a69c92bcd039cb50eb31cd4dfb03381923"),
    "2021q1": ("2021-03-15", "2021-04-02", "46a5318e425a18a19e043815165d3761bc505b8d07c5e4fadd4567443b2a5927"),
}
SEC_COLUMNS = re.compile(r"^([0-9A-Z]{6})\s+([0-9A-Z]{2})\s+([0-9A-Z])(?:\s+\*)?\s{2,}(.*)$")


def require(test, issue):
    if not test:
        raise ValueError(issue)


def ref(path, expected=None):
    with path.open("rb") as stream:
        digest = file_digest(stream, "sha256").hexdigest()
    require(expected is None or digest == expected, f"PIN_CHANGED:{path}")
    return {"path": str(path), "sha256": digest, "bytes": path.stat().st_size}


def read(path):
    return json.loads(path.read_bytes())


def write_json(name, payload):
    (HERE / name).write_text(json.dumps(payload, ensure_ascii=False, default=str, indent=2) + "\n")


def write_csv(name, rows):
    with (HERE / name).open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def strategy_audit(comparison, months, subject):
    scan = model.load_json(comparison["input_refs"]["target_scan"])
    envelope = {(r["receipt"]["period_id"], r["receipt"]["factor_id"]): r["envelope"]
                for r in scan if r["receipt"]["period_id"] in MONTHS}
    require(len(envelope) == 6, "ORIGINAL_TARGETS_NOT_SIX")
    result = {}
    for factor, refs in comparison["original_strategy_reports"].items():
        book = model.load_json(refs["source_book_ref"])
        report = model.load_json(refs["report_ref"])
        known_input = model.load_json(refs["04_input_ref"])
        folder = Path(refs["report_ref"]["path"]).parent
        packet_path = folder / "03_packet.json"
        sqlite_path = folder / "ledger.sqlite3"
        packet = read(packet_path)
        selected = {}
        for period_month, block in zip(MONTHS, packet["periods"], strict=True):
            target = envelope[(period_month, factor)]
            require(block["target"] == target, "ORIGINAL_PACKET_TARGET_MISMATCH")
            weights = target["target"]["positions"]
            hits = sorted(r["security_id"] for r in weights if r["security_id"] in subject)
            require(len(weights) == 10 and not hits, "STRATEGY_TARGET_OVERLAP")
            require(block["open_at"] == months[period_month][2].isoformat(), "STRATEGY_ENTRY_CLOCK_CHANGED")
            selected[period_month] = {"target_id": target["target_id"], "target_positions": len(weights),
                 "matching_ids": hits, "window_execution_clock": block["open_at"]}
        with sqlite3.connect(sqlite_path.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
            native = [json.loads(row[0]) for row in db.execute("select snapshot from portfolio_events order by seq")]
        require(native == book["events"], "ORIGINAL_SQLITE_BOOK_MISMATCH")
        fills = [f for event in native for f in event.get("fills", ())]
        overlaps = {"fills": sorted({f["security_id"] for f in fills} & subject)}
        for field in ("positions", "marks", "price_grid"):
            overlaps[field] = sorted({key for event in native for key in event.get(field, {})} & subject)
        require(len(fills) == refs["fills"] and not any(overlaps.values()), "STRATEGY_REALIZED_OVERLAP")
        require(report["benchmarks"]["eligible_universe_equal_weight"] ==
                {"status": "missing", "reason": "BENCHMARK_NOT_SUPPLIED"} and
                "benchmark" not in known_input, "ORIGINAL_04_REPORT_SCOPE_CHANGED")
        result[factor] = {"three_month_target_receipts": selected, "native_event_snapshots": len(native),
                          "observed_fill_count": len(fills), "overlaps": overlaps,
                          "standalone_order_journal": "not present in original strategy artifact; target is intent and native fills/positions are the observed execution scope",
                          "formal_report_id": report["report_id"],
                          "formal_report_same_pool": report["benchmarks"]["eligible_universe_equal_weight"],
                          "source_refs": [refs["report_ref"], refs["source_book_ref"], refs["04_input_ref"],
                                          ref(packet_path), ref(sqlite_path)]}
    return result


def from_source_time(value):
    if len(value) == 10:
        return datetime.combine(date.fromisoformat(value), time.max, timezone.utc)
    if len(value) > 10 and "T" in value:
        return datetime.fromisoformat(value)
    return datetime.max.replace(tzinfo=timezone.utc)


def audit_subject(seats, evidence, metadata, memberships):
    rows = []
    for old in seats:
        key = old["security_id"]
        if key not in evidence:
            continue
        e, month = evidence[key], old["score_month"]
        m = memberships[month][key]
        require(e["cusip"] in metadata[key]["cusips"].split(), f"LICENSE_CUSIP_MISMATCH:{key}")
        require(old["membership_cutoff_utc"] == m["eligibility_asof_utc"] and old["category_snapshot"] == m["category_snapshot"], "SEAT_CUTOFF_MISMATCH")
        decision = model.clock(old["decision_at"])
        days = [decision.date(), model.clock(old["entry_at"]).date(), model.clock(old["exit_at"]).date()]
        require(all(e["review_start"] <= str(day) <= e["review_end_inclusive"] for day in days), "EVENT_INTERVAL_COVERAGE_MISMATCH")
        before = [s[2] for s in e["sources"] if from_source_time(s[0]) <= decision]
        after = [s[2] for s in e["sources"] if from_source_time(s[0]) > decision]
        require(before and old["frozen_label_status"] == "valid", "PRE_DECISION_SOURCE_OR_FROZEN_LABEL_MISSING")
        rows.append({**old, "historical_symbol": e["symbol"], "historical_cusip": e["cusip"],
                     "historical_legal_class": e["class"], "historical_venue": e["venue"],
                     "date_interval_start": e["review_start"], "date_interval_end_inclusive": e["review_end_inclusive"],
                     "decision_day": str(days[0]), "entry_day": str(days[1]), "exit_day": str(days[2]),
                     "venue_class_at_decision": e["venue"] + " / " + e["class"],
                     "venue_class_at_entry": e["venue"] + " / " + e["class"],
                     "venue_class_at_exit": e["venue"] + " / " + e["class"],
                     "affected_boundary_count": 3, "pre_decision_sources": " | ".join(before),
                     "sources_unavailable_by_decision": " | ".join(after),
                     "benchmark_slot_is_hypothetical": True, "original_target_overlap": False,
                     "original_observed_strategy_fill_or_position": False,
                     "semantic_exclusion_basis": "OTC venue outside Nasdaq exchange" if e["venue"] == "OTC Pink" else "separately listed unit outside scope",
                     "frozen_membership_changed": False})
    require(len(rows) == 21 and sum(bool(r["modeled_return"]) for r in rows) == 6, "SUBJECT_SEAT_PARTITION_CHANGED")
    return rows


def run_sample(month, times, row_members, label_ref, quotes):
    period, per_seat = model.census_one(month, times, row_members, label_ref, quotes, details=True)
    records = [model.flatten(month, times, row_members, r) for r in per_seat]
    return model.result_period(period, records), records


def sensitivity(comparison, seats, evidence, schedule, members, quotes, overlay):
    overlay_n = {month: sum(v is None for v in q["member_gross_returns"].values())
                 for month, q in zip(MONTHS, overlay["periods"], strict=True)}
    results = []
    for month, original in zip(MONTHS, comparison["periods"], strict=True):
        removed = [r for r in seats if r["score_month"] == month]
        removed_priced = [r for r in removed if r["modeled_return"]]
        removed_unknown = len(removed) - len(removed_priced)
        refs = comparison["selected_label_refs"][month]
        baseline, _ = run_sample(month, schedule[month], members[month], refs, quotes)
        require(baseline == original, f"ORIGINAL_PERIOD_REPLAY_MISMATCH:{[(key, baseline.get(key), original.get(key)) for key in (baseline.keys() | original.keys()) if baseline.get(key) != original.get(key)]}")
        reduced = {key: val for key, val in members[month].items() if key not in evidence}
        # Keep the frozen label set and filter only by prior type/venue evidence.
        # The native reader checks exact label membership so replay the cached raw plan with the original label checks.
        label_rows = model.label_rows(month, schedule[month], members[month], refs)
        calendar = schedule[month]
        budget = model.CAPITAL / len(reduced)
        withheld = [r["security_id"] for r in removed]
        priced, no_entry, unknown, balance_delta, rounded_fees, distribution = 0, 0, 0, D(0), D(0), D(0)
        for key, member in reduced.items():
            entry = quotes.get((member["permaticker"], calendar[2].date()))
            exit_ = quotes.get((member["permaticker"], calendar[3].date()))
            entry_status, qty = model.opening_outcome(member, entry, calendar[2], budget)
            value_status, income = model.value_status(label_rows[key], entry, exit_)
            if entry_status.startswith("DEMONSTRATED_"):
                no_entry += 1
            elif entry_status == "MODELED_ENTRY_PASSES" and value_status == "FULLY_PRICED":
                stats = model.settled(qty, D(str(entry["open"])), D(str(exit_["open"])), income, budget)
                priced += 1
                balance_delta += stats["sell_notional"] - stats["buy_notional"] - stats["buy_fee"] - stats["sell_fee"] + stats["economic_income"]
                rounded_fees += stats["buy_fee"] + stats["sell_fee"]
                distribution += stats["economic_income"]
            else:
                unknown += 1
        full_n = original["frozen_mother_n"]
        source = original["slot_states"]
        current = balance_delta / model.CAPITAL
        old_return = D(original["known_net_contribution_at_mother_denominator"])
        removed_pnl = sum((D(r["ending_value"])-D(r["starting_slot_usd"]) for r in removed_priced), D(0))
        require(priced + no_entry + unknown == len(reduced) and original["research_model_full_return"] is None,
                "COUNTERFACTUAL_PARTITION_MISMATCH")
        require(set(withheld) == set(evidence), "MONTH_DOES_NOT_REMOVE_SEVEN")
        results.append({"score_month": month, "frozen_n": full_n, "research_n": len(reduced),
                        "removed_priced": len(removed_priced), "removed_unknown": removed_unknown,
                        "removed_original_priced_pnl_usd": removed_pnl,
                        "original_priced": source["COMPLETE_MODELED_SLOT"], "research_priced": priced,
                        "original_cash": source["MODEL_CASH_RETAINED"], "research_cash": no_entry,
                        "original_unknown": source["UNKNOWN_SLOT"], "research_unknown": unknown,
                        "wave33_isolated_unknown_before": overlay_n[month],
                        "wave33_isolated_unknown_after_membership_only": overlay_n[month]-removed_unknown,
                        "original_budget_usd": model.CAPITAL/full_n, "research_budget_usd": budget,
                        "original_known_contribution_decimal": old_return,
                        "research_known_contribution_decimal": current,
                        "change_known_partial_basis_points": (current - old_return) * 10000,
                        "diagnostic_cash_and_priced_only_mean": current*len(reduced)/(priced+no_entry),
                        "known_model_fee_usd": rounded_fees, "known_model_distribution_usd": distribution,
                        "formal_full_period_return": None, "research_full_period_return": None})
    return results


def read_sec_13f():
    sources, per_cusip = {}, {}
    for quarter, (asof, run_date, digest) in QUARTERS.items():
        raw = HERE / f"sec_13f_{quarter}.pdf"
        info = ref(raw, digest)
        info.update({"source": f"https://www.sec.gov/files/divisions/investment/13f/13flist{quarter}.pdf",
                     "coverage_asof": asof, "printed_run_date_lower_bound_of_availability": run_date})
        src = subprocess.run(["pdftotext", "-layout", str(raw), "-"], check=True, capture_output=True, text=True).stdout
        rows, unknown_format = 0, []
        for line in src.splitlines():
            hit = SEC_COLUMNS.match(line)
            if not hit:
                continue
            columns = re.split(r"\s{2,}", hit[4].strip())
            if len(columns) < 2:
                unknown_format.append(line)
                continue
            cusip = "".join(hit.group(i) for i in (1, 2, 3))
            if columns[1].startswith(("UNIT", "UNITS")):
                per_cusip.setdefault(cusip, []).append((quarter, columns[0], columns[1], columns[2] if len(columns) > 2 else ""))
            rows += 1
        require(rows > 15_000 and len(unknown_format) < 30, "SEC_13F_PARSE_INCOMPLETE")
        info.update({"rows": rows, "unparsed_line_after_cusip_pattern": len(unknown_format)})
        sources[quarter] = info
    return sources, per_cusip


def broad_census(members, meta, eligibility, known, per_cusip):
    output = []
    for month, monthly in members.items():
        for key, r in monthly.items():
            m, e = meta[key], eligibility[(month, key)]
            hits = [(code, quarter, issuer, detail, status) for code in m["cusips"].split()
                    for quarter, issuer, detail, status in per_cusip.get(code, ())]
            direct_unit = any(row[4] != "DELETED" and row[0] in m["cusips"].split() for row in hits)
            venue_pending = e["venue_evidence_basis"] == "LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION"
            hint = (
                "vendor marked unit-like symbol or alias; check issuer"
                if r["category_snapshot"].endswith(" Secondary Class") and
                any(re.fullmatch(r"[A-Z]{4,8}U[0-9]*", t) for t in [m["ticker"], *m["relatedtickers"].split()])
                else ""
            )
            cutoff = str(e["last_month_session"])
            output.append({"score_month": month, "security_id": key, "frozen_ticker": r["ticker_canonical"],
                           "category": r["category_snapshot"], "decision_session": cutoff,
                           "known_reviewed_case": key in known,
                           "sec_13f_unit_cusip_corroboration": direct_unit,
                           "sec_unit_hit_before_cutoff_run_date": any(QUARTERS[row[1]][1] < cutoff and row[4] != "DELETED" for row in hits),
                           "sec_unit_rows": " | ".join(":".join(row) for row in hits),
                           "unit_alias_hint": hint, "vendor_venue_basis": e["venue_evidence_basis"],
                           "weak_venue_source_followup": venue_pending})
    return output


def main():
    inputs = {name: ref(path, digest) for name, (path, digest) in PINS.items()}
    inputs.update({"approved_spec": ref(SPEC), "approved_config": ref(CONFIG), "frozen_membership_builder": ref(BUILD),
                   "public_subject_evidence": ref(HERE / "SECURITY_EVIDENCE.json")})
    require("历史Nasdaq普通股，排除ETF、优先股、权证、unit、ADR、REIT" in SPEC.read_text()
            and "EXCLUDED_EXPLICIT_UNIT_SECURITY" in BUILD.read_text(), "RULE_BASIS_NOT_FOUND")
    comparison, inventory, overlay = [model.load_json(inputs[name]) for name in ("comparison", "archive_inventory", "wave33")]
    links = comparison["input_refs"]
    for ref_name in ("eligibility", "quotes", "calendar", "target_scan", "contract", "source_rights"):
        model.check_ref(links[ref_name])
    inputs.update({ref_name: links[ref_name] for ref_name in ("eligibility", "quotes", "calendar", "target_scan", "contract", "source_rights")})
    inputs["selected_label_refs"] = comparison["selected_label_refs"]
    security_master = model.check_ref(inventory["inputs"]["security_master"])
    inputs["security_master"] = inventory["inputs"]["security_master"]
    evidence = read(HERE / "SECURITY_EVIDENCE.json")
    schedule = model.schedule([{"score_months": MONTHS}], links)
    members = model.read_membership(schedule, links)
    quotes = model.read_quotes(schedule, members, links["quotes"])
    active = {key for monthly in members.values() for key in monthly}
    with security_master.open() as f:
        metadata = {row["security_id"]: row for row in csv.DictReader(f) if row["security_id"] in active}
    require(active == metadata.keys(), "LICENSED_SECURITY_IDENTITIES_MISSING")
    with model.check_ref(inputs["seats"]).open() as f:
        series = list(csv.DictReader(f))
    require(len(series) == 7899 and {(r["score_month"], r["security_id"]) for r in series} ==
            {(month, key) for month, monthly in members.items() for key in monthly}, "ORIGINAL_COMPARATOR_MOTHER_MISMATCH")
    subject = audit_subject(series, evidence, metadata, members)
    by = {"decision": set(), "entry": set(), "exit": set()}
    for subject_row in subject:
        for phase in by:
            by[phase].add((subject_row["security_id"], subject_row[f"{phase}_day"]))
    result = sensitivity(comparison, subject, evidence, schedule, members, quotes, overlay)
    original = strategy_audit(comparison, schedule, set(evidence))
    cols = ["score_month", "security_id", "last_month_session", "venue_evidence_basis"]
    native = model.group_table(links["eligibility"], [("score_month", "in", list(map(int, MONTHS))),
                                                    ("eligible", "==", True)], cols)
    eligibility = {(str(row["score_month"]), row["security_id"]): row for row in native}
    require(len(eligibility) == len(series), "VENUE_CENSUS_MEMBERSHIP_MISMATCH")
    public_13f, hits = read_sec_13f()
    census = broad_census(members, metadata, eligibility, evidence, hits)
    candidate_rows = [row for row in census if row["sec_13f_unit_cusip_corroboration"]]
    candidate_summary = {month: {"seat_count": sum(row["score_month"] == month for row in candidate_rows),
                                  "not_yet_subject_seat_count": sum(row["score_month"] == month and not row["known_reviewed_case"] for row in candidate_rows)}
                         for month in MONTHS}
    write_csv("AUDITED_SEATS.csv", subject)
    write_csv("SENSITIVITY.csv", result)
    write_csv("WINDOW_CENSUS.csv", census)
    write_json("RESULT.json", {
        "status": "READ_ONLY_RESEARCH_MEMBERSHIP_SENSITIVITY_AND_FULL_WINDOW_CANDIDATE_SCAN",
        "inputs": inputs, "seven_id_seats": len(subject), "known_original_valued_seats": 6,
        "frozen_model_unknown_among_seven": 15, "frozen_mother_total": len(series),
        "unique_frozen_security_ids": len(active),
        "day_level_checks": {phase: len(keys) for phase, keys in by.items()},
        "unique_day_security_pairs": len(set.union(*by.values())),
        "original_strategies": original, "period_sensitivity": result,
        "policy": "Source-approved historical Nasdaq ordinary common excludes units. Native freeze conditionally reconstructed vendor common categories with explicit unit events and NASDAQ intervals; it admitted these seven. All three OTC names' OTC status contests Nasdaq eligibility, with issuer documents and event intervals rather than continuous daily exchange tape. Frozen positive volume is a daily observation, not verified execution at 09:30. Different security classes and old/late aliases cannot be interchanged.",
        "research_arithmetic": "Screen does not access returns. Set 1/eligible-N weight and USD 1000/N budget for every retained seat, rerun 1e-6 shares and round-half-up notional/fees/distributions, report only known P&L divided by 1000 and retain null if any unsolved. No post-result redistribution or synthesized cash.",
        "broader_sec_type_scan": {"quarter_refs": public_13f, "covered_member_months": len(census), "by_month": candidate_summary,
                                 "candidate_unit_ids": len({row["security_id"] for row in candidate_rows}),
                                 "additional_candidate_unit_ids": len({row["security_id"] for row in candidate_rows} - set(evidence)),
                                 "type_scope": "Exact CUSIP 13F UNIT signal across all member-months. Static vendor CUSIP lists and quarterly timing can require dated alias/identity confirmation. No inference from absence. No automatic exclusion in seven-ID sensitivity.",
                                 "availability": "Printed SEC file run date is a lower bound for public availability. 2020q4 run Jan 8 2021 postdates Dec 31 decision. 2021q1 run Apr 2 postdates all dates.",
                                 "venue_scope": "Per-member vendor venue evidence basis recorded as triage only. 13F is a security type list, not venue or all-market coverage. No exhaustive independent OTC listing history.",
                                 "venue_basis_counts": dict(Counter(row["vendor_venue_basis"] for row in census))},
        "frozen_eligibility_report_or_ledger_modified": False,
        "official_strategy_top10_certified_by_this_research": False,
        "full_window_formal_benchmark_return": None,
        "output_refs": [ref(HERE / name) for name in ("AUDITED_SEATS.csv", "SENSITIVITY.csv", "WINDOW_CENSUS.csv")],
    })


if __name__ == "__main__":
    with localcontext() as ctx:
        ctx.prec = 48
        main()
