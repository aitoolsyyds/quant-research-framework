"""Read-only merge of verified research seats for the 2021Q1 04 benchmark preview."""
from collections import Counter
from contextlib import closing
from copy import deepcopy
import csv
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SELECTION = HERE.parent
W21 = SELECTION / "wave21/moderator_readback_1559"
W22 = SELECTION / "wave22"
W23 = SELECTION / "wave23"
EXEC = SELECTION.parent / "execution"
PORTAL = SELECTION.parent / "portal/performance.py"
BASE = "reconstructed_clock_unknowns_retained"
ARCHIVE = "attested_archival_readback_clock"
ECONOMIC = "research_cash_receivables_and_smtx"
UNIFIED = "research_cash_receivables_smtx_and_unopened_cash_counterfactual"
KIND = "eligible_universe_equal_weight"
MONTHS = ("202012", "202101", "202102")
DENOMS = dict(zip(MONTHS, (2590, 2629, 2680)))
MERGER = "MERGER_ECONOMIC_RECEIVABLE_RESEARCH"
OPEN_EXIT = "ORIGINAL_OPEN_EXIT_SIMULATED"
NO_BUY = "UNOPENED_EQUAL_WEIGHT_CASH_POLICY_PENDING"
NO_SELL = "ORIGINAL_UNIT_EXIT_BLOCKED_TERMINAL_UNKNOWN"
UNKNOWN = "UNRESOLVED"
SEEDS = {
    W23 / "RESULT.json": "df2e05ba5ff38754c4e95bf6ddf2d1f0157d5ccf730fab3f64324f5c28fb9672",
    W21 / "comparison.json": "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7",
    EXEC / "wave25/RESULT.json": "ef540500a40b41a1762842a73e48873114fbb4ece202abd0e12d6601063be0e0",
    EXEC / "wave26/RESULT.json": "1900eb20a233c15e34b9177c426041ba4401bdc19e50450598df170911126318",
    EXEC / "wave27/RESULT.json": "53abdfa3ae3f491f66e7736424e6e91747fd6adb5c2e736b242d27105e276c04",
    EXEC / "wave25/moderator_canonical_1615/CANONICAL_READBACK.json":
        "8996fa896e393a2be2c76b4e50308df384a8ac38b961bcd054e30b91c745854d",
    EXEC / "wave26/moderator_canonical/canonical/verification.json":
        "1d0353f82bd9d8e5977c92c785c61cc676d339e539763e3d873346ff868c9d77",
    EXEC / "wave26/moderator_canonical/canonical/ledger.sqlite3":
        "9dccd1b53257477179ef9a950b2fe33d700a283e63732b50c475fd6909261eb9",
    PORTAL: "aeff7e7c279c1f82dfcc9b066190f91abb9fff9791cb59e5e92c0a0ce2c97e90",
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(name, payload):
    (HERE / name).write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                             encoding="utf-8")


def fingerprint(path):
    return {"path": str(path.relative_to(ROOT)), "sha256": sha256(path.read_bytes()).hexdigest(),
            "bytes": path.stat().st_size}


def load_module(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Sources:
    def __init__(self):
        self.checked = {}

    def bind(self, path, digest, size=None):
        current = fingerprint(path)
        require(current["sha256"] == digest and (size is None or current["bytes"] == size),
                f"SOURCE_BINDING_MISMATCH:{current['path']}")
        self.checked[path] = current
        return path

    def ref(self, reference):
        return self.bind(ROOT / reference["path"], reference["sha256"], reference.get("bytes"))


def case_seat(source, original, stamp):
    for field in ("score_month", "security_id", "membership_ticker", "parent_denominator", "slot_weight_exact",
                  "starting_slot_usd", "frozen_label_status", "frozen_label_return"):
        require(source.get(field) == original[field], f"FROZEN_SEAT_FIELD_MISMATCH:{field}")
    for field in ("membership_cutoff_utc", "decision_at", "entry_at", "exit_at"):
        require(stamp(source[field]) == stamp(original[field]), f"FROZEN_SEAT_CLOCK_MISMATCH:{field}")
    require(original["outcome"] == "UNKNOWN_SLOT", "CANDIDATE_WOULD_OVERWRITE_KNOWN_MODEL_SLOT")


def read_only_book(path, run_id):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
        require(conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "SOURCE_SQLITE_INTEGRITY")
        header = conn.execute("select config from portfolio_runs where run_id = ?", (run_id,)).fetchone()
        events = conn.execute("select seq, snapshot from portfolio_events where run_id = ? order by seq",
                              (run_id,)).fetchall()
    require(header is not None and [seq for seq, _ in events] == list(range(4)), "BOUND_RUN_EVENT_RANGE_MISMATCH")
    return json.loads(header[0]), [json.loads(document) for _, document in events]


def dec_string(value):
    with localcontext() as ctx:
        ctx.prec = 45
        return str(Decimal(value.numerator) / Decimal(value.denominator))


def execution_overlay(group, ticker, run_id, report_id, output, db, pin, seats, stamp, native, packet_sha):
    prefix = f"accepted/{ticker}/" if group != "wave27" else "accepted/SMTX_"
    file = {name: pin.ref(output[prefix + name + ".json"]) for name in
            ("03_packet", "03_book", "04_input", "04_report")}
    packet = read(file["03_packet"])
    book = read(file["03_book"])
    ledger = read(file["04_input"])
    saved = read(file["04_report"])
    require(pin.checked[file["03_packet"]]["sha256"] == packet_sha, "ORIGINAL_NATIVE_CLI_PACKET_SHA_MISMATCH")
    subject = packet["seat"]
    month, security = subject["score_month"], subject["security_id"]
    require(month in seats and security in seats[month], "PROVIDER_SEAT_OUTSIDE_FROZEN_MEMBERSHIP")
    original = seats[month][security]
    case_seat(subject, original, stamp)
    config, events = read_only_book(db, run_id)
    require(book["run_id"] == run_id and book["events"] == events and book["config"] == config == packet["config"],
            "ORIGINAL_03_BOOK_REREAD_MISMATCH")
    require(saved["report_id"] == report_id and native.build_report(ledger) == saved
            and saved["benchmarks"][KIND] == {"status": "missing", "reason": "BENCHMARK_NOT_SUPPLIED"},
            "ORIGINAL_04_REPORT_RERUN_MISMATCH")
    evidence = packet["evidence"]
    start, end = events[0], events[-1]
    require(evidence["security_id"] == security and config["scope"] == "historical_research_only"
            and config["fee_bps"] == 10 and config["starting_cash"] == original["starting_slot_usd"] == start["cash"]
            and stamp(start["as_of"]) == stamp(original["entry_at"]) == stamp(ledger["valuations"][0]["as_of"])
            and stamp(end["as_of"]) == stamp(original["exit_at"]) == stamp(ledger["valuations"][-1]["as_of"])
            and ledger["source_ledger_id"] == end["ledger_id"] and not end["positions"]
            and ledger["execution_assumptions"]["actual_broker_orders"] is False,
            "FROZEN_BUDGET_CUTOFF_OR_04_SOURCE_MISMATCH")

    opening_nav, terminal = Fraction(start["cash"]), Fraction(end["nav_exact"])
    fees = Fraction(end["fees_to_date"])
    fills = [fill for event in events for fill in event.get("fills", [])]
    require(sum(Fraction(fill["fee"]) for fill in fills) == fees and
            all(fill["security_id"] == security for fill in fills), "ORIGINAL_MODEL_FILL_BINDING_MISMATCH")
    if group == "wave27":
        require(ticker == original["membership_ticker"] == "SMTX" and evidence["no_merger_cash_or_right_at_exit"]
                and evidence["actual_broker_cash_at"] is None and evidence["original_system_intake_at"] is None
                and stamp(evidence["last_day_halt_confirmed_at"]) > stamp(end["as_of"])
                and [fill["side"] for fill in fills] == ["buy", "sell"]
                and fills[0]["quantity"] == fills[1]["quantity"] == original["modeled_quantity"]
                and terminal == Fraction(end["cash"]) == opening_nav + Fraction(fills[1]["notional"])
                - Fraction(fills[0]["notional"]) - fees, "SMTX_OPEN_EXIT_OR_CASH_MISMATCH")
        outcome, disclosure, receivable = OPEN_EXIT, None, Fraction(0)
    else:
        posting = events[2]["merger_posting"]
        disclosure = evidence["completion_evidence_available_by"]
        receivable = Fraction(fills[0]["quantity"]) * Fraction(evidence["usd_per_share"])
        require(tuple(evidence["seat"]) == (month, security) and posting["security_id"] == security
                and stamp(start["as_of"]) < stamp(disclosure) <= stamp(end["as_of"])
                and stamp(events[2]["as_of"]) == stamp(disclosure)
                and evidence["broker_cash_available_at"] is None and posting["actual_payment_at"] is None
                and evidence.get("actual_project_intake_at") is None and evidence.get("actual_historical_intake_at") is None
                and [fill["side"] for fill in fills] == ["buy"] and fills[0]["quantity"] == original["modeled_quantity"]
                and Fraction(posting["cash_credit"]) == 0 and Fraction(posting["receivable_change"]) == receivable
                and Fraction(end["cash_receivables_total"]) == receivable
                and terminal == Fraction(end["cash"]) + receivable
                and Fraction(end["cash"]) == opening_nav - Fraction(fills[0]["notional"]) - fees,
                "CASH_RECEIVABLE_OR_ITS_DISCLOSURE_MISMATCH")
        outcome = MERGER
    model_net = terminal / opening_nav - 1
    expected_pct = Fraction(saved["net_return_pct"]) / 100
    require(abs(model_net - expected_pct) <= Fraction(1, 2 * 10**10), "NATIVE_04_SLOT_RETURN_ARITHMETIC_DIFFERS")
    return {
        "key": f"{month}/{security}", "status": outcome, "source_group": group, "case": ticker,
        "actual_account_cash_or_settlement_at": None, "actual_historical_project_intake_at": None,
        "legal_completion_public_bound_at": disclosure,
        "cash_policy_status": None, "model_budget_usd": start["cash"], "model_ending_cash_usd": end["cash"],
        "model_receivable_usd": dec_string(receivable), "model_fee_usd": end["fees_to_date"],
        "model_net_return_exact": dec_string(model_net),
        "benchmark_model_gross_return": dec_string((terminal + fees) / opening_nav - 1),
        "source_sqlite_run_id": run_id, "source_04_report_id": report_id,
        "source_refs": [pin.checked[db], *(pin.checked[p] for p in file.values())],
        "close_requirement": ("Actual broker credit time and settled amount remain unknown."
                              if group != "wave27" else "Original opening auction liquidity and actual broker fills/settlement remain unknown."),
    }


def add_without_overlap(overlay, row):
    require(row["key"] not in overlay, f"DUPLICATE_EXACT_SEAT:{row['key']}")
    overlay[row["key"]] = row


def read_execution_sources(pin, receipts, seats, w23, native):
    data26 = EXEC / "wave26/moderator_canonical/canonical"
    data25 = EXEC / "wave25/moderator_canonical_1615"
    can25 = read(data25 / "CANONICAL_READBACK.json")
    can26 = read(data26 / "verification.json")
    w27 = read(pin.ref(receipts["wave27"]["outputs"]["accepted/verification.json"]))
    bound25 = read(pin.ref(can25["active_native_cli"]))
    db25 = pin.ref(bound25["sqlite_ref"])
    original_checks = {row["name"]: row["packet_sha256"] for row in bound25["receipts"]
                       if row["returncode"] == 0 and row["argv"][3] == "replay" and " duplicate" not in row["name"]}
    checked26 = {row["case"]: row["packet_sha256"] for row in can26["native_calls"]
                 if row["exit"] == 0 and row["operation"] == "replay" and row["packet_sha256"]}
    by_group = [
        ("wave25", db25, [(row["case"], row["run_id"], row["report_id"], original_checks[row["case"]])
                          for row in can25["registrations"]]),
        ("wave26", data26 / "ledger.sqlite3",
         [(row["ticker"], row["run"], row["report"], checked26[row["ticker"]]) for row in can26["additional_cases"]]),
        ("wave27", pin.ref(receipts["wave27"]["outputs"]["accepted/ledger.sqlite3"]),
         [("SMTX", w27["sm_tx"]["run_id"], w27["sm_tx"]["report_id"],
           receipts["wave27"]["outputs"]["accepted/SMTX_03_packet.json"]["sha256"])]),
    ]
    require(tuple(len(cases) for _, _, cases in by_group) == (6, 9, 1)
            and can25["formal_same_pool_added"] == can26["formal_same_pool_added"] == w27["formal_labels_added"] == 0
            and sorted(w27["merger_reports_revalidated"]) == sorted(t for group, _, cases in by_group
                                                                    if group != "wave27" for t, *_ in cases),
            "EXECUTION_DELIVERY_CASE_SET_MISMATCH")
    overlay = {}
    for group, db, cases in by_group:
        for ticker, run_id, report_id, digest in cases:
            add_without_overlap(overlay, execution_overlay(
                group, ticker, run_id, report_id, receipts[group]["outputs"], db, pin, seats, w23.stamp, native, digest))
    return overlay


def merge_no_fill(states, seats, overlay, w23):
    cash_keys, terminal_unknown = set(), set()
    for state in states:
        month, security = w23.key(state)
        frozen = seats[month][security]
        key = f"{month}/{security}"
        side = state["side"]
        require(side in ("entry", "exit") and state["frozen_denominator"] == int(frozen["parent_denominator"])
                and state["frozen_label_status"] == frozen["frozen_label_status"]
                and frozen["frozen_label_return"] == ""
                and w23.stamp(state["opening_utc"]) == w23.stamp(frozen[f"{side}_at"])
                and state["opening_price"] is state["opening_executable_size"] is state["observed_security_return"] is None
                and state["modeled_fill_units"] == "0" and state["frozen_ticker"] == frozen["membership_ticker"],
                "WAVE23_FROZEN_DENOMINATOR_CLOCK_OR_IDENTITY_MISMATCH")
        require(key not in overlay, f"DUPLICATE_EXACT_SEAT:{key}")
        if side == "exit":
            require(state["cash_counterfactual"] is state["terminal_wealth_observed"] is None
                    and Fraction(frozen["modeled_quantity"]) > 0
                    and frozen["modeled_quantity"] == state["modeled_units_held_at_exit_attempt"],
                    "HELD_EXIT_CASH_OR_QUANTITY_CONFLICT")
            terminal_unknown.add(key)
            continue
        cash = state["cash_counterfactual"]
        budget = Fraction(1000, DENOMS[month])
        require(not frozen["modeled_quantity"] and frozen["outcome"] == "UNKNOWN_SLOT"
                and Fraction(cash["same_unopened_budget_usd_exact"]) == budget
                and Fraction(cash["terminal_cash_usd_exact"]) == budget
                and cash["accrual"] == cash["trade_fees"] == cash["net_cash_return"] == "0",
                "UNOPENED_CASH_BUDGET_OR_HOLDING_MISMATCH")
        add_without_overlap(overlay, {
            "key": key, "status": NO_BUY, "source_group": "selection/wave23",
            "case": state["historical_ticker"], "cash_policy_status": "pending_formal_decision",
            "model_budget_usd_exact": str(budget), "model_ending_cash_usd_exact": str(budget),
            "model_fee_usd": "0", "benchmark_model_gross_return": "0", "model_net_return_exact": "0",
            "actual_account_cash_or_settlement_at": None, "actual_historical_project_intake_at": None,
            "official_sources": state["official_sources"],
            "close_requirement": state["minimum_remaining_evidence"],
        })
        cash_keys.add(key)
    require((len(cash_keys), len(terminal_unknown)) == (5, 3), "WAVE23_CASE_COUNTS_DIFFER")
    return cash_keys, terminal_unknown


def build_dispositions(provider, audit, model, overlay, held, seats, stamp):
    cases = {row["key"]: row for row in provider}
    old_quoting = {f"{row['score_month']}/{row['security_id']}": row for row in audit["cases"]}
    old_unknown = {f"{m}/{s}" for m, group in seats.items() for s, row in group.items()
                   if row["outcome"] == "UNKNOWN_SLOT"}
    require(len(provider) == len(cases) == len(old_unknown) == 68 and cases.keys() == old_unknown
            and overlay.keys() <= old_unknown and held <= old_unknown, "BENCHMARK_68_SEAT_KEY_SET_CHANGED")
    source_actions = {key for key, row in cases.items() if row["resolution"] in (
        "ISOLATED_GROSS_RECEIVABLE_REPLAY", "WAVE26_GROSS_RECEIVABLE_CALCULATED", "WAVE27_PRE_MERGER_ORDINARY_EXIT")}
    require(source_actions == {key for key, row in overlay.items() if row["status"] in (MERGER, OPEN_EXIT)},
            "SOURCE_DISPOSITION_AUTHORIZED_16_SEATS_MISMATCH")
    modeled_states = {f"{s['score_month']}/{s['security_id']}": s for s in model}
    result = {}
    for key, row in sorted(cases.items()):
        month, security = key.split("/")
        frozen = seats[month][security]
        require(stamp(row["opening"]) == stamp(frozen["entry_at"]) and stamp(row["ending"]) == stamp(frozen["exit_at"])
                and row["frozen_status"] == frozen["frozen_label_status"] and row["ticker"] == frozen["membership_ticker"],
                "PROVIDER_CASE_DISPOSITION_WINDOW_OR_SUBJECT_MISMATCH")
        detail = overlay.get(key)
        wave22 = old_quoting.get(key)
        no_fill = modeled_states.get(key)
        status = detail["status"] if detail else NO_SELL if key in held else UNKNOWN
        reason = detail["close_requirement"] if detail else (
            no_fill["minimum_remaining_evidence"] if key in held else row["reason"])
        result[key] = {
            "score_month": month, "security_id": security, "frozen_ticker": row["ticker"],
            "frozen_denominator": DENOMS[month], "frozen_membership_cutoff_at": frozen["membership_cutoff_utc"],
            "entry_at": frozen["entry_at"], "exit_at": frozen["exit_at"],
            "original_label_status": frozen["frozen_label_status"],
            "scenario_disposition": status, "formal_benchmark_contribution": None,
            "original_frozen_label_modified": False, "actual_account_cash_or_settlement_at": None,
            "research_value_available": detail is not None, "official_no_execution": no_fill is not None,
            "existing_open_status": {
                "entry": frozen["entry_proof"], "exit": frozen["exit_proof"],
                "audit_side": wave22["audited_side"] if wave22 else None,
                "audit_disposition": wave22["case_state"] if wave22 else None,
            },
            "original_action_pending": row["action_scope"], "action_codes": row["action_codes"],
            "remaining_closure_evidence": reason,
            "sources": sorted(set(row["sources"] + (no_fill["official_sources"] if no_fill else []))),
            "overlay": detail,
        }
    return result


def packet_with_overlay(template, name, overlay, seats, clocks, available, w23):
    require(name in (ECONOMIC, UNIFIED), "FORMAL_OR_UNKNOWN_PROJECTION_FORBIDDEN")
    packet = deepcopy(template)
    packet.update(
        benchmark_id=f"wave24-{name}",
        source="Wave21 exact frozen-02 keys; verified original 03 SQLite and 04 (Wave25/26/27); Wave23.",
        version="wave24-isolated-research-v1",
        cost_policy="10 bps per side as originally modeled; only known model fees, unpriced slots retained unknown.",
    )
    for month, period in zip(MONTHS, packet["periods"]):
        period["available_at"] = available
        returns = period["member_gross_returns"]
        additional_fees = Fraction(0)
        for key, row in overlay.items():
            score_month, security = key.split("/")
            if score_month != month or (row["status"] == NO_BUY and name == ECONOMIC):
                continue
            require(security in returns and returns[security] is None, "OVERLAY_WOULD_REPLACE_KNOWN_OR_ADD_MEMBER")
            returns[security] = row["benchmark_model_gross_return"]
            additional_fees += Fraction(row["model_fee_usd"])
        period["cost_fraction"] = dec_string(Fraction(period["cost_fraction"]) + additional_fees / 1000)
    w23.validate_population(packet, seats, clocks)
    return packet


def exercise_rejections(source_seat, overlay, template, seats, clocks, available, w23):
    duplicate = next(iter(overlay.values()))
    tests = {
        "duplicate_exact_seat": w23.reject(lambda: add_without_overlap(dict(overlay), duplicate),
                                           f"DUPLICATE_EXACT_SEAT:{duplicate['key']}"),
        "formal_promotion": w23.reject(
            lambda: packet_with_overlay(template, "formal", overlay, seats, clocks, available, w23),
            "FORMAL_OR_UNKNOWN_PROJECTION_FORBIDDEN"),
    }
    for field, value, reason in (
        ("parent_denominator", "2681", "FROZEN_SEAT_FIELD_MISMATCH:parent_denominator"),
        ("membership_cutoff_utc", "2021-02-26T21:00:01+00:00", "FROZEN_SEAT_CLOCK_MISMATCH:membership_cutoff_utc"),
        ("exit_at", "2021-04-01T13:30:01+00:00", "FROZEN_SEAT_CLOCK_MISMATCH:exit_at"),
    ):
        corrupted = {**source_seat, field: value}
        original = seats[source_seat["score_month"]][source_seat["security_id"]]
        tests[field] = w23.reject(lambda: case_seat(corrupted, original, w23.stamp), reason)
    omitted = deepcopy(template)
    omitted["periods"][0]["eligibility"]["members"].pop()
    tests["dropped_frozen_member"] = w23.reject(
        lambda: w23.validate_population(omitted, seats, clocks), "FROZEN_MOTHER_MEMBERSHIP_CHANGED")
    return tests


def preview_04(native, pin, strategy_refs, packets, market, dispositions):
    reports, monthly_results = {}, {}
    for strategy, binding in strategy_refs.items():
        ledger = read(pin.ref(binding["04_input_ref"]))
        original = read(pin.ref(binding["report_ref"]))
        baseline = native.build_report(ledger, market)
        require(baseline == original and original["benchmarks"][KIND]["status"] == "missing",
                "NATIVE_04_ORIGINAL_STRATEGY_REPORT_DIFFERENCE")
        reports[strategy] = {"original": baseline}
        monthly_results[strategy] = {}
        for lane, source in packets.items():
            combined = native.build_report(ledger, {**market, KIND: source})
            require(set(k for k, value in combined.items() if value != baseline[k])
                    == {"report_id", "benchmark_input_sha256", "benchmarks"}
                    and combined["benchmarks"]["market"] == original["benchmarks"]["market"],
                    "NATIVE_04_CHANGED_STRATEGY_OR_MARKET")
            expected = "ELIGIBILITY_NOT_POINT_IN_TIME" if lane == ARCHIVE else "ELIGIBLE_MEMBER_RETURN_MISSING"
            require(combined["benchmarks"][KIND]["reason"] == expected, "UNEXPECTED_NATIVE_BENCHMARK_STATUS")
            reports[strategy][lane] = combined
            monthly_results[strategy][lane] = []
            for i, (month, period) in enumerate(zip(MONTHS, source["periods"])):
                singleton = {**source, "periods": [period]}
                native_result = native.benchmark_result(KIND, singleton, ledger, baseline["valuations"][i:i + 2])
                require(native_result["reason"] == expected and "cumulative_net_return_pct" not in native_result,
                        "NATIVE_04_PERIOD_PROMOTED_INCOMPLETE_BENCHMARK")
                if lane != ARCHIVE:
                    known = () if lane == BASE else (MERGER, OPEN_EXIT) if lane == ECONOMIC else (MERGER, OPEN_EXIT, NO_BUY)
                    wanted = {key.split("/")[1] for key, row in dispositions.items()
                              if row["score_month"] == month and row["scenario_disposition"] not in known}
                    require(set(native_result["missing_members"]) == wanted, "NATIVE_04_REMAINING_SEATS_DIFFER")
                monthly_results[strategy][lane].append(native_result)
    return reports, monthly_results


def coverage(dispositions):
    result = []
    for month in MONTHS:
        cases = [case for case in dispositions.values() if case["score_month"] == month]
        categories = Counter(case["scenario_disposition"] for case in cases)
        new_economic = categories[MERGER] + categories[OPEN_EXIT]
        known = [case["overlay"] for case in cases if case["scenario_disposition"] in (MERGER, OPEN_EXIT)]
        partial = sum((Fraction(row["model_net_return_exact"]) for row in known), Fraction(0)) / DENOMS[month]
        result.append({
            "score_month": month, "frozen_n": DENOMS[month], "frozen_strict_benchmark_unknown": len(cases),
            "economic_receivable_research": categories[MERGER], "ordinary_simulated_exit": categories[OPEN_EXIT],
            "pending_cash_policy_only": categories[NO_BUY], "held_exit_unknown": categories[NO_SELL],
            "other_unresolved": categories[UNKNOWN],
            "unknown_after_economic_and_smtx": len(cases) - new_economic,
            "unknown_after_unopened_cash_counterfactual": len(cases) - new_economic - categories[NO_BUY],
            "partial_known_overlay_net_contribution_fraction_of_mother_return": dec_string(partial),
            "formal_mother_period_return": None, "research_mother_period_return": None,
        })
    require([p["unknown_after_unopened_cash_counterfactual"] for p in result] == [16, 18, 13]
            and sum(p["unknown_after_economic_and_smtx"] for p in result) == 52,
            "UNEXPECTED_COMBINED_UNKNOWN_COUNTS")
    return result


def write_residual_csv(rows):
    fields = ("score_month", "security_id", "frozen_ticker", "frozen_denominator", "entry_at", "exit_at",
              "original_label_status", "scenario_disposition", "formal_benchmark_contribution",
              "remaining_closure_evidence", "audit_side", "audit_disposition")
    with (HERE / "UNRESOLVED_SEATS.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            detail = {**row, **row["existing_open_status"]}
            writer.writerow({k: detail[k] for k in fields})


def main():
    pin = Sources()
    for path, digest in SEEDS.items():
        pin.bind(path, digest)
    w23_receipt = read(W23 / "RESULT.json")
    w23_ref = w23_receipt["delivery"]
    w23_verified = read(pin.ref(w23_ref["verification.json"]))
    pin.ref(w23_ref["readback.json"])
    w23 = load_module("selection_wave23", pin.ref(w23_ref["replay.py"]))
    native = load_module("wave24_native_04", PORTAL)
    comparison = read(W21 / "comparison.json")
    for binding in w23_verified["source_pins"]:
        pin.ref(binding)
    members, clocks, labels = w23.read_frozen_inputs(comparison)
    seats = w23.get_seats(members, clocks, labels)
    receipt = {wave: read(EXEC / wave / "RESULT.json") for wave in ("wave25", "wave26", "wave27")}
    cases = read(pin.ref(receipt["wave27"]["outputs"]["accepted/seat_dispositions.json"]))
    for binding in read(pin.ref(receipt["wave27"]["outputs"]["accepted/verification.json"]))["source_refs"][:2]:
        pin.ref(binding)
        require(binding["sha256"] in (SEEDS[W21 / "comparison.json"],
                "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
                "EXECUTION_BASELINE_POPULATION_SOURCE_MISMATCH")
    overlay = read_execution_sources(pin, receipt, seats, w23, native)
    states = read(pin.ref(w23_ref["seat_states.json"]))
    cash, held = merge_no_fill(states, seats, overlay, w23)
    dispositions = build_dispositions(cases, read(W22 / "review.json"), states, overlay, held, seats, w23.stamp)
    totals = coverage(dispositions)
    packets23 = read(pin.ref(w23_ref["packets.json"]))
    w23.validate_population(packets23[BASE], seats, clocks)
    available = max([w23_receipt["completed_at"], *(r["recorded_at"] for r in receipt.values())], key=w23.stamp)
    for overlay_row in overlay.values():
        if overlay_row["source_group"] == "selection/wave23":
            continue
        overlay_row["source_04_only_isolated_research"] = True
    packets = {BASE: packets23[BASE]}
    for lane in (ECONOMIC, UNIFIED):
        packets[lane] = packet_with_overlay(packets23[BASE], lane, overlay, seats, clocks, available, w23)
    packets[ARCHIVE] = deepcopy(packets[UNIFIED])
    packets[ARCHIVE]["benchmark_id"] = "wave24-unified-actual-archival-clock"
    for combined, archived in zip(packets[ARCHIVE]["periods"], packets23[ARCHIVE]["periods"]):
        combined["eligibility"]["available_at"] = archived["eligibility"]["available_at"]
    source_smtx = read(pin.ref(receipt["wave27"]["outputs"]["accepted/SMTX_03_packet.json"]))["seat"]
    negative = exercise_rejections(source_smtx, overlay, packets23[BASE], seats, clocks, available, w23)
    market = read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    reports, monthly = preview_04(native, pin, comparison["original_strategy_reports"], packets, market, dispositions)
    same_id_other_month = {
        security: sorted(key for key in overlay if key.split("/")[1] == security)
        for security in ("SHARADAR:124358", "SHARADAR:195389")
    }
    require(all(len(keys) == 2 and keys[0].startswith("202101/") and keys[1] in cash
                for keys in same_id_other_month.values()), "CROSS_MONTH_DISTINCT_SEAT_PROOF_FAILED")
    remaining = [row for row in dispositions.values() if not row["research_value_available"]]
    write("seat_reconciliation.json", list(dispositions.values()))
    write_residual_csv(remaining)
    write("benchmark_packets.json", packets)
    write("reports_04.json", reports)
    write("verification.json", {
        "status": "PASS_ISOLATED_04_PREVIEW_FORMAL_SAME_POOL_STILL_EMPTY",
        "binding_inputs": list(pin.checked.values()),
        "n": sum(DENOMS.values()), "monthly": totals, "native_monthly": monthly,
        "cross_month_distinct_seats": same_id_other_month,
        "duplicate_exact_seats_across_overlay_sources": 0,
        "qualified_merged_research_case_count": len(overlay),
        "reviewed_cases": len(dispositions), "unresolved_research_cases": len(remaining),
        "unresolved_company_action_scope": sum(row["original_action_pending"] for row in remaining),
        "remaining_status_counts": dict(Counter(row["scenario_disposition"] for row in remaining)),
        "archival_clock_policy": "Actual historical intake unknown; later evidenced availability is preserved.",
        "latest_upstream_availability": available,
        "official_return": None, "official_labels_written": 0, "canonical_sources_written": 0,
        "rejection_controls": negative,
    })
    print("PASS: 7899 frozen seats, 68 exact gap keys matched, 15 receivables + 1 modeled exit + 5 pending-policy cash.")
    print("PASS: 16/18/13 remaining (47). Formal pool remains missing. Two original strategies and market replay exactly.")
    print("PASS: 16 original 03 SQLite runs reread and 16 original 04 reports reproduced; six rejection controls.")


if __name__ == "__main__":
    main()
