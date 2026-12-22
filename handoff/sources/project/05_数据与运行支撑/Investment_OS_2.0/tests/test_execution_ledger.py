"""Small manual USD fixtures. No broker, file, service or simulation."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import sqlite3
from threading import Barrier
import unittest

from domains.control.contracts import digest
from domains.execution.ledger import MemoryLedger, ledger_view, reconcile, replay


SCOPE = dict(schema_version="1.0.0", run_id="run1", account_id="account1",
             mode="paper_simulation", config_id="config1", position_id="pos1", currency="USD")
A, B = "perm-001", "perm-002"


def at(minute):
    return f"2025-03-05T12:{minute:02d}:00-05:00"


def proof(source, minute):
    return dict(SCOPE, source_ref=source, source_version="v1", published_at=at(minute),
                available_at=at(minute), read_at=at(minute))


def lot(qty, cost, strategy="long"):
    return dict(strategy_id=strategy, instrument_id=A, qty=qty, cost_cents=cost)


def opening(*lots):
    return dict(proof("opening:1", 0), as_of=at(0), calendar_ref="cal:1", cost_method="FIFO",
                cash_cents=100000, instruments={A: "AAA", B: "BBB"},
                strategy_ids=["long", "short"], lots=list(lots), orders=[], unsettled=[])


def event(seq, kind, **payload):
    return dict(proof(f"receipt:{seq}", seq), seq=seq, occurred_at=at(seq),
                event_id=f"event{seq}", revision=1, kind=kind, payload=payload)


def order(qty=4, side="BUY", **changes):
    p = dict(instrument_id=A, order_id="o1", side=side, qty=qty, price_cents=1000,
             fee_cents=100, demands={"long": qty})
    return event(1, "reserve", **(p | changes))


def fill(qty=4, side="BUY", seq=2, **changes):
    p = dict(order_id="o1", instrument_id=A, side=side, fill_id="f1", qty=qty, price_cents=1000,
             fee_cents=100, fee_ref="fees:1", status="confirmed", price_basis="raw", settle_at=at(8))
    return event(seq, "fill", **(p | changes))


def action(kind="split", seq=1, **terms):
    return event(seq, "action", instrument_id=A, action_id=f"corp{seq}", action_type=kind,
                 effective_at=at(seq), policy_ref="policy:1", terms=terms)


def correction(seq, previous, revision, **payload):
    return dict(event(seq, "correction", replaces_id=f"event{previous}", reason="receipt correction",
                      replacement=payload), revision=revision, source_version=f"v{revision}")


def cut(start, events, minute=10):
    return replay(start, events, event_upper_seq=len(events), as_of=at(minute))


def statement(sell=False):
    return dict(proof("statement:1", 11), as_of=at(10), positions={A: 16 if sell else 4},
                cash_cents=103900 if sell else 95900, fees_cents=100, frozen_cents=0,
                unsettled_cents=3900 if sell else 0, nav_cents=119900 if sell else 99900,
                open_orders={}, fills={"f1": dict(order_id="o1", instrument_id=A,
                                                   side="SELL" if sell else "BUY", qty=4,
                                                   price_cents=1000, fee_cents=100)})


def quote():
    return dict(proof("quote:1", 10), instrument_id=A, as_of=at(10), price_basis="raw", price_cents=1000)


def audit(start=None, events=None, authority=None, marks=None, **changes):
    start = opening() if start is None else start
    events = [order(), fill()] if events is None else events
    authority = statement() if authority is None else authority
    marks = [quote()] if marks is None else marks
    pins = dict(history_digest=digest([start, events]), authority_digest=digest(authority),
                marks_digest=digest(marks))
    args = dict(snapshot=cut(start, events), authority=authority, marks=marks, checked_at=at(12),
                trusted=pins)
    return reconcile(start, events, **(args | changes))


def risk(result):
    return dict(proof("risk:1", 13), as_of=at(10), snapshot_digest=result["snapshot"]["digest"],
                status="breach", findings=[dict(instrument_id=A, reason="limit")])


class LedgerTests(unittest.TestCase):
    def journal(self, start=None):
        db = MemoryLedger(opening() if start is None else start)
        self.addCleanup(db.close)
        return db

    def test_X08_ok(self):
        start = opening(lot(3, 1500), lot(3, 2400))
        book = cut(start, [order(side="SELL"), fill(side="SELL")])
        self.assertEqual(book["positions"][A], dict(qty=2, cost_cents=1600, by_strategy={"long": 2}))
        self.assertEqual(book["realized_gross_cents"], 1700)
        self.assertEqual(book["event_upper_seq"], 2)
        self.assertEqual(book["digest"], digest({k: v for k, v in book.items() if k != "digest"}))
        self.assertEqual(start["lots"][0]["qty"], 3)

    def test_X08_error(self):
        with self.assertRaisesRegex(ValueError, "INSUFFICIENT_POSITION"):
            cut(opening(lot(3, 900)), [order(side="SELL")])
        with self.assertRaisesRegex(ValueError, "UNKNOWN_INSTRUMENT"):
            cut(opening(), [order(instrument_id="AAA")])

    def test_X08_acceptance(self):
        db = self.journal()
        lease = db.acquire("one", now=at(0), until=at(9))
        db.append(order(), lease=lease, expected_version=1, now=at(1))
        first = db.append(fill(), lease=lease, expected_version=2, now=at(2))
        self.assertEqual(db.append(fill(), lease=lease, expected_version=2, now=at(3)), first)
        self.assertEqual(db.snapshot()["positions"][A]["qty"], 4)
        self.assertEqual(db.snapshot()["account_version"], 3)
        self.assertEqual(db.snapshot(1)["positions"], {})

    def test_X09_ok(self):
        history = [order(10), fill(), event(3, "unknown", order_id="o1", status="unknown")]
        book = cut(opening(), history)
        self.assertEqual((book["cash_cents"], book["frozen_cents"], book["available_cents"]),
                         (95900, 6000, 89900))
        self.assertEqual(book["unknown_orders"], ["o1"])
        history.extend([event(4, "cancel", order_id="o1", status="confirmed"),
                        event(5, "deposit", amount_cents=2000), event(6, "withdraw", amount_cents=1000),
                        event(7, "fee", amount_cents=20)])
        final = cut(opening(), history)
        self.assertEqual((final["frozen_cents"], final["available_cents"], final["external_flow_cents"],
                          final["fees_cents"]), (0, 96880, 1000, 120))

    def test_X09_error(self):
        for name in ("calendar_ref", "currency"):
            start = opening()
            del start[name]
            with self.subTest(name=name), self.assertRaises(ValueError):
                cut(start, [])
        with self.assertRaisesRegex(ValueError, "AVAILABLE_CASH"):
            cut(opening(), [order(100)])

    def test_X09_acceptance(self):
        book = cut(opening(), [order(10), fill(10)])
        self.assertEqual((book["cash_cents"], book["available_cents"]), (89900, 89900))
        self.assertEqual(book["positions"][A]["cost_cents"], 10000)

    def test_X10_ok(self):
        history = [action("dividend", per_share_cents=25, pay_at=at(4)),
                   action("mapping", 2, alias="NEW"),
                   action("merger", 3, successor_id=B, numerator=1, denominator=2),
                   event(4, "settle", due_id="action:corp1", amount_cents=250, calendar_ref="cal:1")]
        book = cut(opening(lot(10, 8000)), history)
        self.assertEqual(book["positions"], {B: dict(qty=5, cost_cents=8000, by_strategy={"long": 5})})
        self.assertEqual(book["available_cents"], 100250)
        self.assertEqual(book["actions"]["corp1"]["source_ref"], "receipt:1")
        self.assertEqual(book["actions"]["corp2"]["terms"]["alias"], "NEW")
        self.assertNotIn(A, book["instruments"])

    def test_X10_error(self):
        start = opening(lot(3, 3000))
        for row in (action("delisting"), action(numerator=1, denominator=2), action("unknown")):
            book = cut(start, [row])
            self.assertEqual(book["status"], "pending")
            self.assertEqual(book["pending"][0]["action_id"], "corp1")
            self.assertEqual((book["positions"][A]["qty"], book["cash_cents"]), (3, 100000))

    def test_X10_acceptance(self):
        start = opening(lot(10, 9999))
        row = action(numerator=2, denominator=1)
        row["payload"]["effective_at"] = at(5)
        old = cut(start, [row], 4)
        self.assertEqual(old["positions"][A]["qty"], 10)
        self.assertEqual(old["actions"]["corp1"]["status"], "future")
        duplicate = dict(row, seq=2, event_id="redelivery")
        book = cut(start, [row, duplicate], 5)
        self.assertEqual((book["positions"][A]["qty"], book["positions"][A]["cost_cents"]), (20, 9999))
        self.assertEqual(len(book["actions"]), 1)

    def test_X11_ok(self):
        result = audit(authority=dict(statement(), cash_cents=95800, positions={A: 5}))
        self.assertEqual(result["status"], "differences")
        self.assertEqual({d["field"]: d["delta"] for d in result["differences"]},
                         {"cash_cents": 100, "positions." + A: -1})
        self.assertEqual(result["differences"][0]["source_ref"], "statement:1")
        self.assertTrue(any(check["match"] for check in result["checks"]))

    def test_X11_error(self):
        result = audit(authority=dict(statement(), as_of=at(9), cash_cents=0))
        self.assertEqual(result["status"], "incomparable")
        self.assertIsNone(result["differences"])

    def test_X11_acceptance(self):
        for sell in (False, True):
            start = opening(lot(20, 20000)) if sell else opening()
            side = "SELL" if sell else "BUY"
            row = fill(side=side)
            history = [order(side=side), row, dict(row, seq=3, event_id="retry")]
            result = audit(start, history, statement(sell))
            self.assertEqual(result["status"], "reconciled")
            self.assertEqual(result["snapshot"]["cash_cents"], 103900 if sell else 95900)
            self.assertEqual(result["snapshot"]["positions"][A]["qty"], 16 if sell else 4)
            self.assertEqual(result["nav_cents"], 119900 if sell else 99900)
            history[2]["payload"] = dict(row["payload"], fee_cents=50)
            with self.assertRaisesRegex(ValueError, "SOURCE_ID_CONFLICT"):
                cut(start, history)


    def test_X13_ok(self):
        db = self.journal()
        lease = db.acquire("one", now=at(0), until=at(5))
        self.assertEqual(db._db.execute("PRAGMA database_list").fetchall(), [(0, "main", "")])
        first = db.append(order(), lease=lease, expected_version=1, now=at(1))
        self.assertEqual((first["account_version"], first["frozen_cents"]), (2, 4100))
        with self.assertRaisesRegex(ValueError, "WRITER_BUSY"):
            db.acquire("two", now=at(1), until=at(6))
        self.assertEqual(first, db.snapshot())

    def test_X13_error(self):
        db = self.journal()
        one = db.acquire("one", now=at(0), until=at(1))
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            db.append(order(), lease=one, expected_version=1, now=at(1))
        two = db.acquire("two", now=at(1), until=at(5))
        old = db.append(order(), lease=two, expected_version=1, now=at(1))
        with self.assertRaisesRegex(ValueError, "VERSION_CONFLICT"):
            db.append(fill(), lease=two, expected_version=1, now=at(2))
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            db.append(fill(), lease=one, expected_version=2, now=at(2))
        self.assertEqual(db.snapshot(), old)

    def test_X13_acceptance(self):
        db = self.journal()
        lease = db.acquire("writer", now=at(0), until=at(6))
        barrier = Barrier(2)

        def submit(amount):
            version = db.snapshot()["account_version"]
            row = dict(event(1, "deposit", amount_cents=amount), event_id=str(amount))
            barrier.wait(timeout=5)
            try:
                return db.append(row, lease=lease, expected_version=version, now=at(1))["account_version"]
            except ValueError as exc:
                return str(exc)

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(submit, [100, 200]), [2, "VERSION_CONFLICT"])
        fresh = db.snapshot()
        self.assertIn(fresh["cash_cents"], [100100, 100200])
        third = db.append(event(2, "deposit", amount_cents=100300 - fresh["cash_cents"]),
                          lease=lease, expected_version=fresh["account_version"], now=at(2))
        self.assertEqual((third["account_version"], third["cash_cents"]), (3, 100300))

    def test_X14_ok(self):
        db = self.journal()
        lease = db.acquire("writer", now=at(0), until=at(9))
        db.append(order(), lease=lease, expected_version=1, now=at(1))
        old = db.append(fill(), lease=lease, expected_version=2, now=at(2))
        payload = fill(fee_cents=50)["payload"]
        revised = db.append(correction(3, 2, 2, **payload), lease=lease, expected_version=3, now=at(3))
        self.assertEqual(db.snapshot(3), old)
        self.assertEqual(old["cash_cents"], 95900)
        self.assertEqual(revised["cash_cents"], 95950)
        self.assertEqual(revised["corrections"][0]["replaces_id"], "event2")
        self.assertNotEqual(old["digest"], revised["digest"])
        self.assertEqual(revised["fills"]["f1"]["source_ref"], "receipt:3")

    def test_X14_error(self):
        for rows in ([order()], [fill(), order()], [order(), dict(fill(), seq=3)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                replay(opening(), rows, as_of=at(7), event_upper_seq=2)

    def test_X14_acceptance(self):
        rows = [order(), fill(), correction(3, 2, 2, **fill(fee_cents=20)["payload"])]
        before = deepcopy(rows)
        first = cut(opening(), rows)
        second = cut(opening(), rows)
        self.assertEqual(first, second)
        self.assertEqual(first["positions"][A]["qty"], 4)
        self.assertEqual(first["cash_cents"], 95980)
        self.assertEqual(before, rows)

    def test_X15_ok(self):
        result = audit()
        view = ledger_view(result, risk(result), now=at(13), max_age_seconds=180, instrument_id=A)
        self.assertFalse(view["stale"])
        self.assertEqual(view["orders"]["o1"]["last_ref"], "receipt:2")
        self.assertEqual(view["risk"]["source_ref"], "risk:1")
        self.assertEqual(view["authority_ref"], "statement:1")
        other = ledger_view(result, risk(result), now=at(13), max_age_seconds=180, instrument_id=B)
        self.assertEqual((other["orders"], other["positions"]), ({}, {}))
        self.assertEqual(other["account_nav_cents"], 99900)

    def test_X15_error(self):
        result = audit()
        self.assertTrue(ledger_view(result, risk(result), now=at(15), max_age_seconds=180)["stale"])
        for missing in ((None, None), (result, None)):
            view = ledger_view(*missing, now=at(13), max_age_seconds=180)
            self.assertEqual(view["status"], "unavailable")
            self.assertIsNone(view["positions"])

    def test_X15_acceptance(self):
        result = audit()
        source = deepcopy(result)
        first = ledger_view(result, risk(result), now=at(13), max_age_seconds=180)
        self.assertEqual(first["label"], "模拟交易")
        self.assertFalse(first["execution_eligible"])
        first["orders"].clear()
        second = ledger_view(result, risk(result), now=at(13), max_age_seconds=180)
        self.assertEqual(list(second["orders"]), ["o1"])
        self.assertEqual(source, result)

    def test_rollback_then_retry(self):
        db = self.journal()
        lease = db.acquire("w", now=at(0), until=at(5))
        db._db.execute("""CREATE TRIGGER fault BEFORE UPDATE OF version ON head
                          BEGIN SELECT RAISE(ABORT,'injected failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "injected failure"):
            db.append(order(), lease=lease, expected_version=1, now=at(1))
        self.assertEqual(db.snapshot()["account_version"], 1)
        self.assertEqual(db._db.execute("SELECT COUNT(*) FROM journal").fetchone()[0], 1)
        db._db.execute("DROP TRIGGER fault")
        self.assertEqual(db.append(order(), lease=lease, expected_version=1, now=at(1))["account_version"], 2)

    def test_conflict_keeps_original_and_checks_content_on_read(self):
        db = self.journal()
        lease = db.acquire("w", now=at(0), until=at(5))
        original = db.append(order(), lease=lease, expected_version=1, now=at(1))
        with self.assertRaisesRegex(ValueError, "EVENT_ID_CONFLICT"):
            db.append(order(9), lease=lease, expected_version=2, now=at(2))
        self.assertEqual(original, db.snapshot())
        db._db.execute("UPDATE journal SET checksum='corrupt' WHERE version=2")
        with self.assertRaisesRegex(ValueError, "CHECKSUM"):
            db.snapshot()
        with self.assertRaisesRegex(ValueError, "CHECKSUM"):
            db.append(fill(), lease=lease, expected_version=2, now=at(2))

    def test_reject_stale_revision_wrong_reference_or_empty_reason(self):
        second = correction(3, 2, 2, **fill(fee_cents=20)["payload"])
        rows = [order(), fill(), second]
        third = correction(4, 3, 3, **fill(fee_cents=10)["payload"])
        self.assertEqual(cut(opening(), rows + [third])["fees_cents"], 10)
        for changed in ({"replaces_id": "event2"}, {"replaces_id": "absent"}, {"reason": ""},
                        {"replacement": fill(fill_id="other")["payload"]}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                cut(opening(), rows + [dict(third, payload=third["payload"] | changed)])

    def test_actual_allocation_never_from_target_or_order(self):
        start = opening(lot(4, 4000), lot(3, 3000, "short"))
        rows = [order(1, "SELL", demands={"short": 1})]
        self.assertEqual(cut(start, rows)["positions"][A]["by_strategy"], {"long": 4, "short": 3})
        actual = cut(start, rows + [fill(1, "SELL")])
        self.assertEqual(actual["positions"][A]["by_strategy"], {"long": 4, "short": 2})
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_LEDGER_EVENT"):
            cut(start, [event(1, "transfer", qty=2)])
        with self.assertRaisesRegex(ValueError, "PENDING_ATTRIBUTION"):
            cut(start, [order(2, demands={})])

    def test_largest_remainder_for_whole_shares_and_fees(self):
        rows = [order(100, demands={"long": 80, "short": 20}), fill(50, fee_cents=7)]
        book = cut(dict(opening(), cash_cents=110000), rows)
        self.assertEqual(book["positions"][A]["by_strategy"], {"long": 40, "short": 10})
        self.assertEqual(book["fills"]["f1"]["allocations"],
                         [dict(strategy_id="long", qty=40, fee_cents=6),
                          dict(strategy_id="short", qty=10, fee_cents=1)])
        tied = cut(opening(), [order(4, demands={"short": 2, "long": 2}), fill(3, fee_cents=1)])
        self.assertEqual(tied["positions"][A]["by_strategy"], {"long": 2, "short": 1})
        self.assertEqual(tied["fills"]["f1"]["allocations"][0]["fee_cents"], 1)

    def test_late_fill_releases_only_confirmed_quantity(self):
        rows = [order(10), event(2, "unknown", order_id="o1", status="unknown"), fill(seq=3)]
        book = cut(opening(), rows)
        self.assertEqual((book["status"], book["orders"]["o1"]["remaining_qty"]), ("pending", 6))
        self.assertEqual(book["frozen_cents"], 6000)
        with self.assertRaisesRegex(ValueError, "UNCONFIRMED_TERMINAL"):
            cut(opening(), rows + [event(4, "cancel", order_id="o1", status="requested")])
        with self.assertRaisesRegex(ValueError, "RESERVATION"):
            cut(opening(), rows + [fill(7, seq=4, fee_cents=0, fill_id="f2")])

    def test_sell_settlement_once_and_only_after_due(self):
        start = opening(lot(4, 3700))
        rows = [order(side="SELL"), fill(side="SELL")]
        before = cut(start, rows)
        self.assertEqual((before["available_cents"], before["unsettled_cents"]), (100000, 3900))
        receipt = event(3, "settle", due_id="fill:f1", amount_cents=3900, calendar_ref="cal:1")
        with self.assertRaisesRegex(ValueError, "SETTLEMENT_MISMATCH"):
            cut(start, rows + [receipt])
        receipt.update(proof("settlement:1", 8), occurred_at=at(8))
        self.assertEqual(cut(start, rows + [receipt])["available_cents"], 103900)
        with self.assertRaisesRegex(ValueError, "SETTLEMENT_MISMATCH"):
            cut(start, rows + [receipt, dict(receipt, seq=4, event_id="again")])

    def test_eligibility_scope_timestamp_and_units(self):
        for change in (dict(mode="trial"), dict(currency="EUR"), dict(account_id="other"),
                       dict(config_id="other"), dict(position_id="other"), dict(source_ref=""),
                       dict(occurred_at="2025-03-05T12:00:00"), dict(read_at=at(11)), dict(revision=2)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                cut(opening(), [order(), dict(fill(), **change)])
        for change in (dict(qty=True), dict(qty=1.1), dict(qty=0), dict(fee_cents=-1),
                       dict(price_cents=1000.0), dict(status="target"), dict(price_basis="adjusted"),
                       dict(instrument_id=B), dict(extra_field="not allowed")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                cut(opening(), [order(), fill(**change)])

    def test_unreconciled_if_marks_missing_or_source_revised(self):
        for marks in ([], [quote(), quote()], [dict(quote(), price_basis="adjusted")],
                      [dict(quote(), as_of=at(9))]):
            with self.subTest(marks=marks), self.assertRaises(ValueError):
                audit(marks=marks)
        for value in (dict(statement(), fills={}), dict(statement(), fees_cents=0),
                      dict(statement(), nav_cents=0), dict(statement(), open_orders={"extra": 1})):
            self.assertEqual(audit(authority=value)["status"], "differences")
        with self.assertRaisesRegex(ValueError, "UNVERIFIED_OR_REVISED"):
            audit(authority=dict(statement(), cash_cents=0), trusted=audit()["evidence"])
        with self.assertRaisesRegex(ValueError, "SNAPSHOT_MISMATCH"):
            audit(snapshot=dict(audit()["snapshot"], cash_cents=0))

    def test_risk_scope_and_display_tampering(self):
        result = audit()
        for change in (dict(mode="trial"), dict(snapshot_digest="stale"), dict(available_at=at(16))):
            with self.subTest(change=change), self.assertRaises(ValueError):
                ledger_view(result, dict(risk(result), **change), now=at(14), max_age_seconds=300)
        result["snapshot"]["positions"].clear()
        with self.assertRaisesRegex(ValueError, "UNCHECKED_SNAPSHOT"):
            ledger_view(result, risk(result), now=at(14), max_age_seconds=300)


    def test_correction_cannot_hide_bad_fill_or_transfer_attribution(self):
        bad = fill(status="unconfirmed")
        with self.assertRaisesRegex(ValueError, "UNCONFIRMED"):
            cut(opening(), [order(), bad, correction(3, 2, 2, **fill()["payload"])])
        reassign = order(demands={"short": 4})["payload"]
        with self.assertRaisesRegex(ValueError, "REVISION_IDENTITY"):
            cut(opening(), [order(), fill(), correction(3, 1, 2, **reassign)])

    def test_sell_reservations_across_orders_and_release(self):
        start = opening(lot(10, 8000))
        second = dict(order(7, "SELL", order_id="o2"), seq=2, event_id="event2")
        with self.assertRaisesRegex(ValueError, "INSUFFICIENT_POSITION"):
            cut(start, [order(side="SELL"), second])
        rows = [order(side="SELL"), fill(2, "SELL")]
        self.assertEqual(cut(start, rows)["sellable"], {A: 6})
        rows.append(event(3, "cancel", order_id="o1", status="confirmed"))
        self.assertEqual(cut(start, rows)["sellable"], {A: 8})

    def test_delayed_redelivery_and_movement_evidence(self):
        repeated = dict(fill(), seq=4, event_id="redelivered", read_at=at(4))
        history = [order(), fill(), event(3, "deposit", amount_cents=100), repeated]
        book = cut(opening(), history)
        self.assertEqual(book["cash_cents"], 96000)
        self.assertEqual(len(book["movements"]), 3)
        trade = book["movements"][1]
        self.assertEqual(trade["qty_change"], {A: 4})
        self.assertEqual(trade["cost_change_cents"], 4000)
        self.assertEqual(trade["changes"], dict(cash_cents=-4100, frozen_cents=-4100,
                                                fees_cents=100, unsettled_cents=0))
        self.assertEqual(book["movements"][2]["source_ref"], "receipt:3")
        with self.assertRaisesRegex(ValueError, "EVENT_TIME"):
            cut(opening(), history[:3] + [dict(event(4, "fee", amount_cents=5), occurred_at=at(2))])

    def test_missing_policy_holds_only_affected_instrument_for_review(self):
        start = opening(lot(2, 2000))
        row = action("delisting", price_cents=100, pay_at=at(4))
        del row["payload"]["policy_ref"]
        book = cut(start, [row, event(2, "deposit", amount_cents=500)])
        self.assertEqual(book["cash_cents"], 100500)
        self.assertEqual(book["pending"][0]["instrument_id"], A)
        self.assertEqual(book["positions"][A]["qty"], 2)
        book["actions"]["corp1"]["terms"]["price_cents"] = 0
        self.assertEqual(row["payload"]["terms"]["price_cents"], 100)
        resolved = cut(start, [row, correction(2, 1, 2, **dict(row["payload"], policy_ref="policy:1"))])
        self.assertEqual(resolved["positions"], {})
        self.assertEqual(resolved["unsettled_cents"], 200)
        self.assertEqual(resolved["cash_cents"], 100200)

    def test_partial_unknown_remains_pending_despite_matching_totals(self):
        rows = [order(10), fill(), event(3, "unknown", order_id="o1", status="unknown")]
        auth = dict(statement(), frozen_cents=6000, open_orders={"o1": 6})
        result = audit(events=rows, authority=auth)
        self.assertEqual(result["status"], "pending")
        self.assertEqual(result["open_orders"], {"o1": 6})
        self.assertEqual(result["differences"], [])
        self.assertEqual(result["snapshot"]["unknown_orders"], ["o1"])

    def test_binding_clocks_and_cutoffs(self):
        auth = dict(statement(), as_of="2025-03-05T17:10:00Z")
        self.assertEqual(audit(authority=auth)["status"], "reconciled")
        with self.assertRaisesRegex(ValueError, "EVIDENCE_TIME"):
            cut(opening(), [order(), dict(fill(), available_at=at(3))])
        with self.assertRaisesRegex(ValueError, "UNKNOWN_VERSION"):
            self.journal().snapshot(2)

    def test_writer_renewal_fences_old_lease_and_no_time_travel(self):
        db = self.journal()
        old = db.acquire("w", now=at(0), until=at(5))
        lease = db.acquire("w", now=at(1), until=at(6))
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            db.append(order(), lease=old, expected_version=1, now=at(1))
        db.append(order(), lease=lease, expected_version=1, now=at(3))
        with self.assertRaisesRegex(ValueError, "CLOCK_REGRESSION"):
            db.append(fill(), lease=lease, expected_version=2, now=at(2))
        self.assertEqual(db.snapshot()["account_version"], 2)


    def test_journal_readback_replays_and_reconciles_without_original_inputs(self):
        db = self.journal()
        lease = db.acquire("one", now=at(0), until=at(15))
        db.append(order(), lease=lease, expected_version=1, now=at(1))
        db.append(fill(), lease=lease, expected_version=2, now=at(10))
        db.append(correction(3, 2, 2, **fill(fee_cents=50)["payload"]),
                  lease=lease, expected_version=3, now=at(11))
        prior, latest = db.history(3), db.history()
        self.assertEqual(latest["events"][1]["payload"]["fee_cents"], 100)
        self.assertEqual(latest["events"][2]["payload"]["replacement"]["fee_cents"], 50)
        self.assertEqual(cut(latest["opening"], latest["events"], 11), latest["snapshot"])
        pins = dict(history_digest=digest([opening(), [order(), fill()]]),
                    authority_digest=digest(statement()), marks_digest=digest([quote()]))
        result = reconcile(**prior, authority=statement(), marks=[quote()], checked_at=at(12), trusted=pins)
        self.assertEqual(result["status"], "reconciled")
        latest["events"].clear()
        latest["opening"]["cash_cents"] = 0
        self.assertEqual(len(db.history()["events"]), 3)
        self.assertEqual(db.snapshot()["cash_cents"], 95950)

    def test_inert_modes_are_distinct_and_cannot_share_one_stream(self):
        ids = set()
        for mode in ("trial", "paper_simulation", "actual_planning"):
            start = dict(opening(), mode=mode)
            result = cut(start, [dict(order(), mode=mode), dict(fill(), mode=mode)])
            self.assertFalse(result["execution_eligible"])
            ids.add(result["ledger_id"])
        self.assertEqual(len(ids), 3)
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_SCOPE"):
            cut(dict(opening(), mode="live"), [])

    def test_conflicting_action_and_invalid_settlement_cannot_erase_record(self):
        db = self.journal(opening(lot(10, 5000)))
        lease = db.acquire("w", now=at(0), until=at(9))
        row = action(numerator=2, denominator=1)
        first = db.append(row, lease=lease, expected_version=1, now=at(1))
        changed = dict(row, seq=2, event_id="changed",
                       payload=dict(row["payload"], terms=dict(numerator=3, denominator=1)))
        with self.assertRaisesRegex(ValueError, "SOURCE_ID_CONFLICT"):
            db.append(changed, lease=lease, expected_version=2, now=at(2))
        with self.assertRaisesRegex(ValueError, "SETTLEMENT_MISMATCH"):
            db.append(event(2, "settle", due_id="action:corp1", amount_cents=100, calendar_ref="cal:1"),
                      lease=lease, expected_version=2, now=at(2))
        self.assertEqual(db.snapshot(), first)
