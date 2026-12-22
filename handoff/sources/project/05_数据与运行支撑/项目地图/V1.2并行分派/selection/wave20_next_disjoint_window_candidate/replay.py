"""Replay the original disjoint window and gate a separately labeled common-score comparison."""
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
SELECT = HERE.parent
OLDER = SELECT / "next_same_pool_full_overlap_202106_candidate/replay.py"
SCOPE = ("202108", "202109", "202110")
FACTORS = ("Mom12m", "AssetGrowth")
BLEND = "blend:Mom12m+AssetGrowth"
BENCH = "eligible_universe_equal_weight"
CHOICE = HERE / "SCOPE_SELECTION.json"
CHOICE_SHA = "c1a7c870f4008eeaf6e69a787f03a59254f6e77551a247de7a53f305e81fcf6e"
CENSUS = SELECT / "wave21/coverage_census.json"
sys.dont_write_bytecode = True
for name in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
spec = spec_from_file_location("_frozen_prior_overlap_runner", OLDER)
originals = module_from_spec(spec)
spec.loader.exec_module(originals)
prior, native, pool = originals.prior, originals.native, originals.pool


def need(ok, why):
    if not ok:
        raise ValueError(why)


def fence(private):
    def guard(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("NO_NETWORK_OR_PRODUCTION_LEASE")
        if event == "sqlite3.connect":
            path = str(args[0])
            if not path.endswith("?mode=ro"):
                need(Path(path).resolve().is_relative_to(private), "PRIVATE_SQLITE_ONLY")
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            flags = args[2] or 0
            need(path.suffix != ".lock" and (not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC)
                                          or path.is_relative_to(private)), "NO_SHARED_SCOPE_WRITES")
    return guard


def pinned_scope():
    chosen = native.bind(CHOICE, CHOICE_SHA)
    scope = pool.load_json(chosen)
    note = scope["selected"]
    for ref in (scope["matrix"], scope["earlier_strict_replay"]):
        pool.check_ref(ref)
    need(note["order"] == "44" and note["score_months"].split("/") == list(SCOPE)
         and datetime.fromisoformat(note["from"]) >= datetime.fromisoformat(scope["prior_replay_window_41"]["time"][1]),
         "ORIGINAL_FROZEN_CHOICE_DRIFT")
    return chosen, note


def rank_and_account(out, row, compare, refs):
    scans = [r for r in pool.load_json(refs["target_scan"])
             if r["receipt"]["factor_id"] in FACTORS and r["receipt"]["period_id"] in SCOPE]
    by = {(r["receipt"]["factor_id"], r["receipt"]["period_id"]): r for r in scans}
    need(set(by) == {(factor, month) for factor in FACTORS for month in SCOPE}, "EXACT_SIX_ARCHIVED_02_TARGETS_MISSING")
    pin = prior.write(out / "targets.json", scans)
    count, lines = native.ensure_rankings(out)
    need(count == 6, "ARCHIVED_RANKING_REPLAY_COUNT_DRIFT")
    result = {"exact_original_targets": pin, "verified_original_ranking_rows": lines, "positions": {}}
    monthly_intersections = {}
    for month in SCOPE:
        left, right = ({r["security_id"] for r in by[factor, month]["envelope"]["target"]["positions"]} for factor in FACTORS)
        monthly_intersections[month] = {"common_selected": len(left & right), "union": len(left | right),
                                        "jaccard": str(Fraction(len(left & right), len(left | right))),
                                        "common_selected_permanent_ids": sorted(left & right),
                                        "original_valid_scores": {f: by[f, month]["receipt"]["valid_score_count"] for f in FACTORS}}
    for name in FACTORS:
        files = row["strategies"][name]["files"]
        packet, book, report = (pool.load_json(files[key]) for key in ("03_packet.json", "03_book.json", "04_report.json"))
        for period, original in zip(SCOPE, packet["periods"], strict=True):
            need(original["target"] == by[name, period]["envelope"], "EXACT_ARCHIVED_02_TARGET_OR_03_RECEIPT_DRIFT")
        checked = prior.read_account(pool.check_ref(files["ledger.sqlite3"]), book, packet, report)
        need(checked["terminal_event"] == compare[name]["source_ledger_id"]
             and compare[name]["net_window_return_pct"] is not None
             and all(not value["target_unknown_intersection"] for value in compare[name]["positions_from_original_02_targets"].values()),
             "TERMINAL_SOURCE_OR_TARGET_UNKNOWN_SCOPE_DRIFT")
        result["positions"][name] = {"read_only_native_fee_and_nav_reconciliation": checked,
              "original_03_configuration": {key: packet["config"][key] for key in ("starting_cash", "fee_bps")},
              "actual_first_and_last_snapshot": [book["events"][0]["ledger_id"], book["events"][-1]["ledger_id"]],
              "archived_execution_price_units": packet["config"].get("share_unit")}
    return result | {"selection_overlap": monthly_intersections}


def diagnostics(out, entry, labels, label_refs, members, grid, timeline, valuation, market):
    sel = prior.sel
    contract, _, sessions, batches, score_clock = sel.load_source()
    prior.MONTHS = SCOPE
    selected, metrics, source = prior.selected_targets(contract, timeline, sessions, batches, score_clock, members, labels)
    plan = {"initial_usd_per_strategy": "1000.00", "one_way_fee_bps": 10}
    window = {}
    opens = {month: [dt.isoformat() for dt in timeline[month][2:]] for month in SCOPE}
    opens_by_id = {(f"SHARADAR:{number}", date.isoformat()): item for (number, date), item in grid.items()}
    for name in (*FACTORS, BLEND):
        gaps = []
        for month in SCOPE:
            for row in selected[name, month]["target"]["positions"]:
                sec = row["security_id"]
                from_, to = opens[month]
                observed = [pool.open_status(opens_by_id.get((sec, day[:10]))) for day in (from_, to)]
                action = labels[month].get(sec, {}).get("label_status", "missing_frozen_label")
                bad = action != "valid" or any(item != "POSITIVE_FROZEN_DAILY_OPEN" for item in observed)
                if bad:
                    gaps.append({"score_month": month, "security_id": sec, "model_open_clocks": [from_, to],
                                 "open_proof": observed, "frozen_label": action})
        targets = [selected[name, month] for month in SCOPE]
        if gaps:
            try:
                request = native.source.make_packet(name, SCOPE, selected, labels, label_refs, entry["quotes"],
                                                   opens_by_id, plan, opens)
                native.events_for(request)
            except (ValueError, KeyError, ArithmeticError) as error:
                reason = str(error)
            else:
                raise ValueError("FROZEN_COMPARISON_WOULD_TRADE_WITH_UNPROVED_OPEN_OR_ACTION")
            window[name] = {"status": "rejected", "original_native_reason": reason, "precise_missing_seats": gaps, "targets": targets}
            continue
        request = native.source.make_packet(name, SCOPE, selected, labels, label_refs, entry["quotes"],
                                           opens_by_id, plan, opens)
        folder = out / name.replace(":", "_").replace("+", "_")
        folder.mkdir()
        packet_ref = prior.write(folder / "03_packet.json", request)
        db = folder / "ledger.sqlite3"
        try:
            native.events_for(request)
        except (ValueError, KeyError, ArithmeticError) as error:
            window[name] = {"status": "rejected", "original_native_reason": str(error), "precise_missing_seats": [],
                            "targets": targets, "03_packet": packet_ref}
            continue
        book = native.persist(db, request)
        digest = native.bind(db)
        need(native.load_book(db, book["run_id"]) == book and native.persist(db, request) == book
             and native.bind(db) == digest, "DIAGNOSTIC_03_IDEMPOTENCE_OR_REOPEN_CHANGED")
        ledger = native.report_inputs(book, datetime.now(timezone.utc).isoformat())
        report = native.build_report(ledger, market | {BENCH: valuation})
        need(report["benchmarks"][BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
             and report["benchmarks"]["market"]["status"] == "comparable", "DIAGNOSTIC_04_BENCHMARK_SCOPE_DRIFT")
        window[name] = {"status": "model_replayed", "targets": targets, "03_packet": packet_ref, "private_ledger": digest,
                        "04_report": prior.write(folder / "04_report.json", report),
                        "04_input": prior.write(folder / "04_input.json", ledger),
                        "read_only_native_fee_and_nav_reconciliation": prior.read_account(db, book, request, report)}
    def net(name):
        return Decimal(window[name]["read_only_native_fee_and_nav_reconciliation"]["net_total_return_pct"])

    contrasts = {factor: str(net(BLEND) - net(factor)) for factor in FACTORS
                 if window[BLEND]["status"] == window[factor]["status"] == "model_replayed"}
    existing_rows = {month: metrics[month]["comparison"] for month in SCOPE}
    return {"research_rule": "exact existing 50/50 normalized score on common names, no alternative if missing",
            "original_metric_template": source, "frozen_increment_by_period": existing_rows,
            "candidate_private_accounts": window, "blend_minus_each_comparable_single_net_pp": contrasts}


def replay(out):
    seen = datetime.now(timezone.utc).isoformat()
    frozen_selection, choice = pinned_scope()
    _, label_refs, refs, _, _ = pool.load_inputs()
    matrix_ref = native.bind(*pool.PINS["window_matrix"])
    archive = pool.load_json(matrix_ref)
    row, = [r for r in archive if r["order"] == int(choice["order"])]
    need(row["score_months"] == list(SCOPE) and all(row[k] == choice[k] for k in ("from", "to", "state")),
         "ARCHIVED_WINDOW_AFTER_SELECTION_MISMATCH")
    census_ref = native.bind(CENSUS)
    common_census = pool.load_json(census_ref)["periods"]
    timeline = pool.schedule([row], refs)
    members = pool.read_membership(timeline, refs)
    quotes = pool.read_quotes(timeline, members, refs["quotes"])
    labels, outcomes, missing, described = {}, {}, {}, {}
    for month in SCOPE:
        stats, raw = pool.census_one(month, timeline[month], members[month], label_refs[month], quotes, details=True)
        need(stats == common_census[month], "ORIGINAL_FROZEN_FULL_POOL_COUNTS_CHANGED")
        outcomes[month] = [pool.flatten(month, timeline[month], members[month], line) for line in raw]
        labels[month] = pool.label_rows(month, timeline[month], members[month], label_refs[month])
        unknown = [line for line in outcomes[month] if line["outcome"] == "UNKNOWN_SLOT"]
        missing[month] = {line["security_id"] for line in unknown}
        described[month] = {"counts": stats, "unresolved": unknown,
                            "reason_total": dict(Counter(line["exit_valuation_status"] for line in unknown))}
    valuation = prior.pool_packet(SCOPE, timeline, outcomes, seen, common_census, refs)
    originals.SCOPE = SCOPE
    compare = originals.originals(row, out, valuation, timeline, missing)
    exact = rank_and_account(out, row, compare, refs)
    market = pool.load_json(row["market_input"])["benchmark_04_input"]
    joint = diagnostics(out, refs, labels, label_refs, members, quotes, timeline, valuation, market)
    for month in SCOPE:
        item = exact["selection_overlap"][month]
        common = joint["frozen_increment_by_period"][month][BLEND]["n"]
        union = sum(item["original_valid_scores"].values()) - common
        item["exact_score_overlap"] = {"intersection": common, "union": union, "jaccard": str(Fraction(common, union))}
    return {"status": "DISJOINT_ORIGINAL_02_03_04_REPLAYED_STRICT_EQUAL_POOL_REMAINS_UNRESOLVED", "at": seen,
            "chosen_pre_return_policy": frozen_selection, "original_matrix": matrix_ref, "original_pool_census": census_ref,
            "exact_original_accounts_and_positions": exact, "strict_original_04_and_strategy": compare,
            "existing_fixed_design_comparison": joint, "eligible_pool": {m: len(members[m]) for m in SCOPE},
            "unknown_pool_slots": {m: len(missing[m]) for m in SCOPE}, "true_complete_equal_pool_return": None,
            "raw_05_quotes": refs["quotes"], "license": refs["source_rights"],
            "full_pool_refusal_and_seats": prior.write(out / "UNRESOLVED_SEATS.json", described),
            "exact_same_pool_benchmark_input": prior.write(out / "STRICT_SAME_POOL_BENCHMARK_INPUT.json", valuation),
            "raw_frozen_label_refs": {m: label_refs[m] for m in SCOPE},
            "network_requests": 0, "production_lease_opened": False, "canonical_writes": 0, "broker_calls": 0}


if __name__ == "__main__":
    label, = sys.argv[1:]
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and re.fullmatch(r"run-[0-9a-zA-Z_-]+", label),
         "NEW_PRIVATE_REPLAY_LABEL_REQUIRED")
    private = HERE / label
    private.mkdir()
    sys.addaudithook(fence(private))
    print(json.dumps(prior.write(private / "RESULT.json", replay(private)), ensure_ascii=False))
