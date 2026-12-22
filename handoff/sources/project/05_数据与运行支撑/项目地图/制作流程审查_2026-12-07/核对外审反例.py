"""Run isolated quantitative design examples with invented securities and events."""

from contextlib import closing
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from statistics import StatisticsError, correlation
from tempfile import TemporaryDirectory
import json
import sqlite3

from 核对贯通样例 import one_record_per_fill, timestamp


def utc_minute(day, local_time):
    return int(timestamp(f"2026-12-{day:02d}T{local_time}:00Z").timestamp())


def verify_data_and_labels():
    cutoff = utc_minute(7, "21:06")
    late_cutoff = utc_minute(7, "21:13")
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(
            "CREATE TABLE revision (instrument TEXT, version INT, "
            "available INT, received INT, PRIMARY KEY (instrument, version))"
        )
        db.executemany("INSERT INTO revision VALUES (?, ?, ?, ?)", [
            ("SIM-A", 1, utc_minute(7, "21:05"), utc_minute(7, "21:12")),
            ("SIM-A", 2, utc_minute(7, "21:10"), utc_minute(7, "21:15")),
            ("SIM-B", 1, None, utc_minute(7, "20:00")),
        ])

        def version_as_of(instrument, as_of, live_replay):
            row = db.execute(
                "SELECT version FROM revision WHERE instrument = ? AND available <= ? "
                "AND (? = 0 OR received <= ?) ORDER BY version DESC LIMIT 1",
                (instrument, as_of, live_replay, as_of),
            ).fetchone()
            return row[0] if row else None

        assert version_as_of("SIM-A", cutoff, False) == 1
        assert version_as_of("SIM-A", cutoff, True) is None
        assert version_as_of("SIM-A", late_cutoff, False) == 2
        assert version_as_of("SIM-A", late_cutoff, True) == 1
        assert version_as_of("SIM-B", cutoff, False) is None

    raw = Decimal("10")
    split = {"known": utc_minute(7, "20:00"), "effective": utc_minute(11, "14:30"),
             "ratio": Decimal("2")}

    def adjusted_price(as_of):
        if max(split["known"], split["effective"]) <= as_of:
            return raw / split["ratio"]
        return raw

    assert adjusted_price(cutoff) == raw
    assert adjusted_price(utc_minute(12, "14:30")) == Decimal("5")
    assert adjusted_price(cutoff) == raw
    assert 4 * raw == (4 * split["ratio"]) * adjusted_price(utc_minute(12, "14:30"))

    historical_pool = {"SIM-A", "SIM-DELISTED", "SIM-UNMATCHED"}
    scored = {"SIM-A": 0.0, "SIM-DELISTED": -1.0, "SIM-UNMATCHED": 1.0}
    labels = {
        "SIM-A": Decimal("0.10"),
        "SIM-DELISTED": Decimal("0.20") / raw - 1,
    }
    possible_fills = {"SIM-A": "outside_limit", "SIM-DELISTED": "halted"}
    assert set(scored) == historical_pool and scored["SIM-A"] == 0
    assert "SIM-UNMATCHED" not in labels and "SIM-UNMATCHED" in scored
    assert labels["SIM-DELISTED"] == Decimal("-0.98")
    assert len(possible_fills) == 2 and len(scored) == 3
    assert sum(labels.values()) / len(labels) == Decimal("-0.44")
    assert historical_pool - labels.keys() == {"SIM-UNMATCHED"}
    return {
        "external_history_at_2106": "v1", "online_replay_at_2106": "missing",
        "external_history_at_2113": "v2", "online_replay_at_2113": "v1",
        "replayed_t_price": str(adjusted_price(cutoff)), "stored_scores": len(scored),
        "known_terminal_return": str(labels["SIM-DELISTED"]),
        "known_only_diagnostic_return": "-0.44", "complete_benchmark": "not_evaluable",
    }


def verify_research_split():
    fit_at = utc_minute(9, "21:00")
    test_start = utc_minute(10, "14:30")
    training = [
        ("before", utc_minute(9, "14:30"), utc_minute(9, "15:00")),
        ("boundary", test_start, utc_minute(10, "15:00")),
        ("crossing", utc_minute(11, "14:30"), utc_minute(11, "15:00")),
        ("late_label", utc_minute(9, "14:30"), utc_minute(10, "14:00")),
    ]
    permitted = [
        key for key, label_end, label_known in training
        if label_end < test_start and label_known <= fit_at
    ]
    assert permitted == ["before"]
    previous_close = [10, 10, 10]
    next_open = [9, 10, 11]
    exit_price = next_open[:]
    scores = [-1.0, 0.0, 1.0]
    overnight = [b / a - 1 for a, b in zip(previous_close, next_open)]
    executable = [b / a - 1 for a, b in zip(next_open, exit_price)]
    assert correlation(scores, overnight) > 0.9999
    try:
        correlation(scores, executable)
    except StatisticsError:
        result = "unavailable_constant_label"
    else:
        raise AssertionError("Correlation of a constant label has no numeric value")
    return {"training_rows_kept": permitted, "post_entry_ic": result}


def check_buy_target(target, current_decision, market):
    condition = target.get("limit")
    if condition is None:
        return "missing_price_condition"
    if current_decision != target["decision"]:
        return "superseded_target"
    if condition["instrument"] != market["instrument"] or condition["currency"] != market["currency"]:
        return "identity_or_currency_mismatch"
    if not target["earliest"] <= market["time"] < target["expires"]:
        return "outside_execution_window"
    if market["price"] > condition["maximum"]:
        return "outside_price_limit"
    return "eligible_for_further_checks"


def verify_execution():
    target = {
        "decision": "J1:1", "earliest": utc_minute(8, "14:30"),
        "expires": utc_minute(8, "21:00"),
        "limit": {"instrument": "SIM-A", "currency": "USD", "maximum": Decimal("10.50")},
    }
    quote = {"instrument": "SIM-A", "currency": "USD",
             "time": utc_minute(8, "14:30"), "price": Decimal("12")}
    assert check_buy_target(target, "J1:1", quote) == "outside_price_limit"
    assert check_buy_target({**target, "limit": None}, "J1:1", quote) == "missing_price_condition"
    assert check_buy_target(target, "J1:2", quote) == "superseded_target"
    assert check_buy_target(target, "J1:1", {**quote, "currency": "AUD"}) == "identity_or_currency_mismatch"
    assert check_buy_target(target, "J1:1", {**quote, "price": Decimal("10")}) == "eligible_for_further_checks"
    assert check_buy_target(target, "J1:1", {**quote, "time": target["expires"]}) == "outside_execution_window"

    def ledger(fill_payloads):
        events = one_record_per_fill(fill_payloads)
        cash = Decimal("1000")
        holdings = 20
        for event in events:
            holdings -= event["qty"]
            cash += event["qty"] * event["price"] - event["fee"]
        return cash, holdings, cash + 10 * holdings

    confirmed = {"fill_id": "SELL-4", "qty": 4, "price": Decimal("10"), "fee": Decimal("1")}
    assert ledger([]) == (1000, 20, 1200)
    cash, holdings, nav = ledger([confirmed, confirmed])
    assert (cash, holdings, nav) == (1039, 16, 1199)
    try:
        ledger([confirmed, {**confirmed, "qty": 5}])
    except ValueError:
        pass
    else:
        raise AssertionError("Conflicting execution receipt must be rejected")
    unconfirmed_order_remaining = 10 - confirmed["qty"]
    hypothetical_shortfall = (Decimal("10.25") - confirmed["price"]) * confirmed["qty"]
    assert unconfirmed_order_remaining == 6 and hypothetical_shortfall == 1
    return {
        "outside_price": "rejected", "superseded_unsubmitted_target": "rejected",
        "partial_sell_cash": str(cash), "partial_sell_qty": holdings, "partial_sell_nav": str(nav),
        "unconfirmed_remaining_qty": unconfirmed_order_remaining,
        "shortfall_reported_informationally": str(hypothetical_shortfall),
    }


def verify_configuration_readback():
    def canonical(settings):
        return json.dumps(settings, sort_keys=True, separators=(",", ":"))

    def digest(payload):
        return sha256(payload.encode("utf-8")).hexdigest()

    initial = canonical({"budget": "1000", "currency": "USD", "risk_profile": "SIM-01"})
    newer = canonical({"budget": "2500", "currency": "USD", "risk_profile": "SIM-02"})
    with TemporaryDirectory(prefix="v12-review-") as temp:
        path = Path(temp) / "fixture.sqlite3"
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE config (id TEXT PRIMARY KEY, state TEXT, contents TEXT);
                CREATE TABLE run (id TEXT PRIMARY KEY, version TEXT, digest TEXT);
            """)
            db.execute("INSERT INTO config VALUES (?, 'effective', ?)", ("C1", initial))
            db.execute("INSERT INTO run VALUES (?, ?, ?)", ("RUN-01", "C1", digest(initial)))
            db.execute("INSERT INTO config VALUES (?, 'draft', ?)", ("D2", newer))
            db.execute("INSERT INTO config VALUES (?, 'effective', ?)", ("C2", newer))
            db.execute("INSERT INTO run VALUES (?, ?, ?)", ("RUN-02", "C2", digest(newer)))

        def read_run(db, run_id):
            version, expected, contents = db.execute(
                "SELECT run.version, run.digest, config.contents FROM run "
                "JOIN config ON config.id = run.version WHERE run.id = ? "
                "AND config.state = 'effective'", (run_id,),
            ).fetchone()
            if digest(contents) != expected:
                raise ValueError("Configuration hash mismatch")
            return version, json.loads(contents)

        with closing(sqlite3.connect(path)) as db:
            assert read_run(db, "RUN-01") == ("C1", json.loads(initial))
            assert read_run(db, "RUN-02") == ("C2", json.loads(newer))
            db.execute("UPDATE config SET contents = ? WHERE id = 'C1'", (newer,))
            try:
                read_run(db, "RUN-01")
            except ValueError:
                pass
            else:
                raise AssertionError("Run must flag a mutated historical configuration")
    return {"prior_budget": "1000", "new_budget": "2500", "mutated_prior_config": "rejected"}


def verify_order_withdrawal():
    # This is an audit fixture for ordering and accounting, with no broker I/O.
    accepted_before_send = [("intent_saved", 1), ("withdrawal_accepted", 2)]
    accepted_after_claim = [("intent_saved", 1), ("send_claimed", 2), ("withdrawal_accepted", 3)]
    outcomes = []
    for events in (accepted_before_send, accepted_after_claim):
        history = dict(events)
        claimed = history.get("send_claimed")
        withdrawn = history["withdrawal_accepted"]
        outcomes.append("query_original" if claimed and claimed < withdrawn else "suppress_send")
    assert outcomes == ["suppress_send", "query_original"]

    fee = Decimal("1")
    unit_price = Decimal("10")
    reserved_qty = 10
    partial = {"fill_id": "BUY-4", "qty": 4, "price": unit_price, "fee": fee}
    fills = one_record_per_fill([partial, partial])
    qty = sum(event["qty"] for event in fills)
    cash = Decimal("1000") - sum(event["qty"] * event["price"] + event["fee"] for event in fills)
    unconfirmed_remainder = reserved_qty - qty
    assert (qty, cash, unconfirmed_remainder) == (4, Decimal("959"), 6)
    return {
        "withdrawal_before_send_claim": outcomes[0],
        "withdrawal_after_send_claim_before_ack": outcomes[1],
        "confirmed_shares": qty,
        "cash_after_confirmed_fill": str(cash),
        "remaining_shares_under_reconciliation": unconfirmed_remainder,
    }


def verify_feedback_and_ledger_watermark():
    decision_at = utc_minute(8, "14:00")
    feedback = [("F-early", utc_minute(8, "13:00")), ("F-late", utc_minute(8, "15:00"))]
    visible_feedback = [key for key, known_at in feedback if known_at <= decision_at]
    assert visible_feedback == ["F-early"]

    def snapshot(events, through_sequence):
        selected = [event for event in events if event[0] <= through_sequence]
        encoded = json.dumps(selected, separators=(",", ":")).encode()
        return sha256(encoded).hexdigest(), sum(event[1] for event in selected)

    events = [(1, 100_000), (2, -4_100)]  # amounts in USD cents
    sealed = snapshot(events, 2)
    events.append((3, -100))  # correction received after publication
    assert snapshot(events, 2) == sealed
    corrected = snapshot(events, 3)
    assert sealed[0] != corrected[0] and (sealed[1], corrected[1]) == (95_900, 95_800)
    return {
        "feedback_consumed": visible_feedback,
        "later_feedback_excluded": True,
        "old_account_watermark": 2,
        "corrected_account_watermark": 3,
        "cash_at_old_watermark_cents": sealed[1],
        "cash_at_new_watermark_cents": corrected[1],
    }


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("This verifier requires Python assertions")
    output = {
        "scope": "isolated_synthetic_design_acceptance",
        "as_of_and_labels": verify_data_and_labels(),
        "research_split": verify_research_split(),
        "execution_boundaries": verify_execution(),
        "configuration_readback": verify_configuration_readback(),
        "withdrawal_and_partial_fill": verify_order_withdrawal(),
        "feedback_visibility_and_ledger_watermark": verify_feedback_and_ledger_watermark(),
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
