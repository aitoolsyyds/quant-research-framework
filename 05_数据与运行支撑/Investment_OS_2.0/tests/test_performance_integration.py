"""Real ledger and reporting functions on fixed, entirely in-memory evidence."""
import unittest
from copy import deepcopy
from decimal import Decimal

from domains.control.contracts import digest
from domains.performance.service import review_account
from test_performance_returns import benchmark, convention, limit, rates
from test_performance_valuation import ID, at, manifest, purchase, value


def inputs():
    start, events, cuts = purchase()
    source = manifest(cuts)
    book = value(start, events, cuts)
    common = dict(run_id="R1", ledger_id=book["ledger_id"], event_upper_seq=2,
                  account_digest=book["digest"], source_version="v1")
    def packet(i, **data):
        return dict(common, source_ref=f"receipt-{i}", published_at=at(i),
                    available_at=at(i), read_at=at(i), **data)

    holding = dict(instrument_id=ID, gross_pnl_cents=0, fee_cents=100, source_ref="pnl",
                   sector=dict(name="A", effective_at=at(0), available_at=at(0), source_ref="sector"))
    raw = packet(22, securities=[holding], unallocated_fee_cents=0, cash_pnl_cents=0)
    frozen = dict(path="value", strategy_ids=["long"], config_id="C1", frozen_at=at(0),
                  start_at=at(0), end_at=at(2), benchmark_ref="bench-v1",
                  eligibility_ref="rosters-v1", cost_policy="cost-v1", source_ref="basis",
                  source_version="1", conditions=["observed"])
    chain, prev = {}, None
    for k, when in (("score", 0), ("target", 0), ("risk", 1), ("execution", 2)):
        chain[k] = dict(common, source_ref=k, record_id=k, stage=k, parent_id=prev,
                        available_at=at(when), status="sealed")
        prev = k
    chain["execution"]["fill_ids"] = ["trade"]
    bases = {k: benchmark(book, k) for k in ("market", "eligible_universe_equal_weight")}
    comparison = packet(23, benchmarks=bases, frozen=frozen, chain=chain)
    cfg = dict(config_id="C1", source_version="1", source_ref="policy", available_at=at(0))
    rules = dict(cfg, matching_rule="observed", price_basis="raw", cost_policy="cost-v1")
    metrics = dict(convention=convention(book), rates=rates(book), policy=limit(500))
    report = packet(24, config=cfg, execution_assumptions=rules, metric_inputs=metrics,
                    issues=[], steps=["reconcile", "verify"], code_ref="fixture",
                    refresh_failure=None, last_verified_at=at(23))
    raw_inputs = dict(valued_at=at(21), comparison=comparison, report=report,
                      attribution=dict(contributions=raw))
    trusted = dict(series=digest(book), manifest=digest(source), evidence=digest(raw_inputs))
    permissions = {}
    for kind, item in bases.items():
        fields = ["gross_return"] if kind == "market" else ["eligibility", "member_returns"]
        request = dict(source_id="index-series", dataset_id=item["benchmark_id"],
                       fields=fields + ["cost_fraction"], start_date="2025-01-01",
                       end_date="2025-01-03", frequency="daily", partitions=[])
        card = dict(scope=deepcopy(request), terms_ref="permit", subscription="active",
                    valid_from=at(0), valid_until=at(30), research=True, retention=False,
                    redistribution=False, model_use=False)
        permissions[kind] = dict(packet_digest=digest(item), version="v1", available_at=at(0),
                                 request=request, license=card)
    trusted["benchmark_permissions"] = digest(permissions)
    return dict(benchmark_permissions=permissions, opening=start, events=events, audits=cuts, manifest=source,
                evidence=raw_inputs, trusted=trusted, as_of=at(25))


class LedgerToReport(unittest.TestCase):
    def test_no_double_fee_and_no_unearned_complete_status(self):
        req = inputs()
        before = digest(req)
        report = review_account(**req)
        self.assertEqual(before, digest(req))
        self.assertEqual((report["nav_cents"], report["fees_cents"]), (99900, 100))
        self.assertEqual(Decimal(report["gross_return"]), 0)
        self.assertEqual(Decimal(report["net_return"]), Decimal("-0.001"))
        self.assertEqual(report["metrics"]["fees_cents"], 100)
        comp = report["comparison"]
        stocks = comp["attribution"]["contributions"]
        self.assertEqual((stocks["sector_net_cents"], stocks["residual_cents"]), ({"A": -100}, 0))
        self.assertEqual(comp["chain"]["execution"]["fill_ids"], ["trade"])
        self.assertEqual({b["status"] for b in comp["benchmarks"].values()}, {"comparable"})
        self.assertIn("missing:shortfall", report["missing"])
        self.assertFalse(report["execution_eligible"] or report["reproducible"])
        self.assertEqual(report, review_account(**req))

    def test_cannot_import_metrics_from_other_ledger_or_future(self):
        for changes in (dict(ledger_id="wrong"), dict(event_upper_seq=3), dict(read_at=at(24))):
            req = inputs()
            req["evidence"]["attribution"]["contributions"].update(changes)
            req["trusted"]["evidence"] = digest(req["evidence"])
            with self.subTest(changes), self.assertRaises(ValueError):
                review_account(**req)

    def test_corrections_and_feedback_survive_reread_without_mutating_prior_consumption(self):
        import sqlite3
        from domains.performance import service
        from test_performance_reports import account, correction, run, build_report, report_packet, at as hour
        book = account(True)
        first = run(build_report, book, report_packet(book))
        second = correction(book, first)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        service.install(db)
        def store(row, history):
            pins = dict(report=digest(row), history=digest(history))
            return service.save_version(db, row, trusted=pins, as_of=hour(18))
        with self.assertRaisesRegex(ValueError, "TRANSACTION"):
            store(first, [])
        db.execute("BEGIN")
        window = store(first, [])["window"]
        db.commit()
        db.execute("BEGIN")
        self.assertFalse(store(first, [first])["appended"])
        with self.assertRaisesRegex(ValueError, "HISTORY_CHANGED"):
            store(second, [])
        self.assertEqual(store(second, [first])["revisions"], 2)
        both = digest([first, second])
        self.assertEqual(service.load_versions(db, window, expected=both), [first, second])
        def consume(i, key="D1"):
            return service.record_use(db, window, trusted={"history": both}, decision_at=hour(i),
                                      consumer_run_id="next", record_id=key, purpose="tuning")
        self.assertEqual(consume(15), consume(15))
        self.assertEqual(consume(15)["report_id"], first["report_id"])
        self.assertEqual(consume(16, "D2")["status"], "not_yet_available")
        self.assertEqual(consume(17, "D2")["report_id"], second["report_id"])
        with self.assertRaisesRegex(ValueError, "USE_CONFLICT"):
            consume(17)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM performance_uses").fetchone()[0], 2)
        db.rollback()
        self.assertEqual(service.load_versions(db, window, expected=digest([first])), [first])
        self.assertEqual(db.execute("SELECT COUNT(*) FROM performance_uses").fetchone()[0], 0)

    def test_pinned_input_rejects_amendment_and_precomputed_comparison(self):
        req = inputs()
        req["evidence"]["report"]["comparison"] = {}
        with self.assertRaisesRegex(ValueError, "EVIDENCE_UNVERIFIED"):
            review_account(**req)
        req["trusted"]["evidence"] = digest(req["evidence"])
        with self.assertRaisesRegex(ValueError, "PRECOMPUTED_VIEW"):
            review_account(**req)

    def test_history_changed_after_statement(self):
        req = inputs()
        req["events"][1]["payload"]["price_cents"] += 1
        with self.assertRaises(ValueError):
            review_account(**req)


class BenchmarkAdmission(unittest.TestCase):
    @staticmethod
    def review(r):
        r["trusted"]["benchmark_permissions"] = digest(r["benchmark_permissions"])
        r["trusted"]["evidence"] = digest(r["evidence"])
        return review_account(**r)

    def denied(self, report, kind="market"):
        rows = report["comparison"]["benchmarks"]
        self.assertEqual(rows[kind]["status"], "limited")
        self.assertIsNone(rows[kind]["cumulative_excess"])
        self.assertIsNone(rows[kind]["tracking_error"])
        self.assertIn(kind + ":UNVERIFIED_BENCHMARK_SOURCE_OR_LICENSE", report["missing"])
        self.assertTrue(all(v["status"] == "comparable" for k, v in rows.items() if k != kind))
        self.assertFalse(report["execution_eligible"])

    def test_independent_research_only_grants(self):
        r = inputs()
        before = digest(r)
        report = review_account(**r)
        self.assertEqual(before, digest(r))
        self.assertEqual([v["status"] for v in report["comparison"]["benchmarks"].values()],
                         ["comparable", "comparable"])
        self.assertFalse(report["execution_eligible"])

    def test_unverified_source_cannot_self_authorize(self):
        r = inputs()
        del r["benchmark_permissions"]
        del r["trusted"]["benchmark_permissions"]
        report = review_account(**r)
        for value in report["comparison"]["benchmarks"].values():
            self.assertEqual(value["status"], "limited")
            self.assertIsNone(value["cumulative_excess"])

    def test_no_implicit_grant_for_second_benchmark(self):
        r = inputs()
        del r["benchmark_permissions"]["eligible_universe_equal_weight"]
        self.denied(self.review(r), "eligible_universe_equal_weight")

    def test_missing_pinned_bundle_is_not_a_downgrade(self):
        r = inputs()
        del r["benchmark_permissions"]
        with self.assertRaisesRegex(ValueError, "MISSING_BENCHMARK_PERMISSIONS"):
            review_account(**r)

    def test_expiry_exclusive_all_three_clocks(self):
        for i in (23, 24, 25):
            with self.subTest(i=i):
                r = inputs()
                r["benchmark_permissions"]["market"]["license"]["valid_until"] = at(i)
                self.denied(self.review(r))

    def test_denied_unknown_and_inactive(self):
        for change in (dict(research=False), dict(research=None), dict(subscription="inactive"),
                       dict(valid_from=at(24)), dict(valid_until=None)):
            with self.subTest(change=change):
                r = inputs()
                r["benchmark_permissions"]["market"]["license"].update(change)
                self.denied(self.review(r))

    def test_grant_cannot_override_packet_denial(self):
        r = inputs()
        packet = r["evidence"]["comparison"]["benchmarks"]["market"]
        packet["permitted"] = False
        r["benchmark_permissions"]["market"]["packet_digest"] = digest(packet)
        self.denied(self.review(r))

    def test_late_permission_card(self):
        r = inputs()
        r["benchmark_permissions"]["market"]["available_at"] = at(24)
        with self.assertRaisesRegex(ValueError, "LATE_BENCHMARK_LICENSE"):
            self.review(r)

    def test_field_partition_frequency_and_date_boundaries(self):
        for change in (dict(fields=["gross_return"]), dict(frequency="monthly"),
                       dict(end_date="2025-01-02"), dict(partitions=["other"])):
            with self.subTest(change=change):
                r = inputs()
                r["benchmark_permissions"]["market"]["license"]["scope"].update(change)
                self.denied(self.review(r))

    def test_source_and_terms_identity(self):
        for field in ("source_id", "dataset_id", "terms_ref"):
            with self.subTest(field=field):
                r = inputs()
                proof = r["benchmark_permissions"]["market"]
                proof["license" if field == "terms_ref" else "request"][field] = "other"
                with self.assertRaisesRegex(ValueError, "BENCHMARK_LICENSE_BINDING"):
                    self.review(r)

    def test_revised_packet_with_old_grant(self):
        for field in ("source_version", "source_ref", "license_ref"):
            with self.subTest(field=field):
                r = inputs()
                r["evidence"]["comparison"]["benchmarks"]["market"][field] = "other"
                with self.assertRaisesRegex(ValueError, "BENCHMARK_RECEIPT"):
                    self.review(r)

    def test_tamper_cannot_repin_only_comparison(self):
        r = inputs()
        r["benchmark_permissions"]["market"]["license"]["valid_until"] = at(29)
        with self.assertRaisesRegex(ValueError, "BENCHMARK_PERMISSIONS_UNVERIFIED_OR_REVISED"):
            review_account(**r)

    def test_incomplete_request_range(self):
        r = inputs()
        r["benchmark_permissions"]["market"]["request"]["start_date"] = "2025-01-02"
        with self.assertRaisesRegex(ValueError, "BENCHMARK_LICENSE_DATES"):
            self.review(r)

    def test_omitted_required_fields(self):
        r = inputs()
        r["benchmark_permissions"]["market"]["request"]["fields"] = ["cost_fraction"]
        with self.assertRaisesRegex(ValueError, "BENCHMARK_FIELDS"):
            self.review(r)

    def test_permission_for_wrong_packet(self):
        r = inputs()
        r["benchmark_permissions"]["market"] = r["benchmark_permissions"]["eligible_universe_equal_weight"]
        with self.assertRaisesRegex(ValueError, "BENCHMARK_RECEIPT"):
            self.review(r)

def attributed():
    r = inputs()
    quote = lambda i, price: dict(as_of=at(i), available_at=at(i), price_cents=price,
                                  price_basis="raw", source_ref="quote")
    order = dict(order_id="order", instrument_id=ID, side="BUY", qty=4, decision_at=at(0),
                 decision=quote(0, 995), arrival=quote(1, 997), opportunity=None,
                 end_at=at(2), status="filled", source_ref="source-1")
    packets = r["evidence"]["attribution"]
    peers = {k: v for k, v in packets["contributions"].items()
             if k not in ("securities", "unallocated_fee_cents", "cash_pnl_cents")}
    packets["shortfall"] = dict(peers, source_ref="orders", orders_complete=True, orders=[order])
    r["trusted"]["evidence"] = digest(r["evidence"])
    return r

def with_periods():
    r = attributed()
    first, last = r["audits"]
    fill = last["snapshot"]["fills"]["trade"]
    cost = {k: fill[k] for k in ("fill_id", "instrument_id", "qty", "price_cents", "fee_cents",
                                 "side", "cash_change_cents", "fee_ref", "occurred_at")}
    cost.update(fee_version=1, commission_cents=100, tax_cents=0, as_of=at(3), currency="USD",
                reference_price_cents=995, notional_cents=4000, embedded_spread_cents=12,
                slippage_cents=8, deviation_cents=20)
    statement = dict(source_ref="independent", published_at=at(3),
                     fill_sha256=digest(fill), cost_sha256=digest(cost))
    cost["input_sha256"] = digest(statement)
    order = dict(target_id="target", risk_sha256=digest("risk"), qty=4, side="BUY", instrument_id=ID)
    frame = dict(period_id="one", strategy_id="long", strategy_version=1, available_at=at(4),
                 target_sha256=digest("target"), quote_sha256=digest("quote"), risk_sha256=digest("risk"),
                 license_sha256=digest("terms"), rules_sha256=digest("rules"), data_version="v1",
                 policy_id="policy", target_id="target", run_id="R1", opening_audit=first, audit=last,
                 target_qty={ID:4}, orders={"order":order}, costs={"trade":cost},
                 fill_cost_inputs={"trade":statement})
    slot = dict(account_id="A1", mode="trial", config_id="C1", strategy_id="long", strategy_version=1,
                period_id="one", start=at(0), end=at(2), sha256=digest(frame),
                cost_inputs_sha256=digest(frame["fill_cost_inputs"]))
    chain = r["evidence"]["comparison"]["chain"]
    chain["target"]["source_sha256"] = frame["target_sha256"]
    chain["risk"]["source_sha256"] = frame["risk_sha256"]
    chain["execution"]["source_sha256"] = last["snapshot"]["history_digest"]
    r["trusted"]["evidence"] = digest(r["evidence"])
    r["execution_periods"] = dict(schedule=[slot], records={"one":deepcopy(frame)})
    r["trusted"]["execution_periods"] = digest(r["execution_periods"])
    return r


class ExecutionAttribution(unittest.TestCase):
    def setUp(self):
        self.r = with_periods()
        self.periods = self.r["execution_periods"]
        self.frame = self.periods["records"]["one"]
        self.slot = self.periods["schedule"][0]
        self.orders = self.r["evidence"]["attribution"]["shortfall"]["orders"]
        self.order = self.orders[0]
        self.mark = dict(self.order["decision"], as_of=at(2), available_at=at(2), price_cents=1200)

    def repin(self):
        self.slot.update(sha256=digest(self.frame), cost_inputs_sha256=digest(self.frame["fill_cost_inputs"]))
        self.r["trusted"]["execution_periods"] = digest(self.periods)

    def review(self):
        self.r["trusted"]["evidence"] = digest(self.r["evidence"])
        return review_account(**self.r)

    def rejects(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            self.review()

    def test_verified_shortfall_window(self):
        before = digest(self.r)
        report = review_account(**self.r)
        c = report["comparison"]
        shortfall = c["attribution"]["shortfall"]
        order = shortfall["orders"]["order"]
        self.assertEqual(c["coverage"], "complete_window")
        self.assertEqual(c["chain"]["execution"]["periods_sha256"], digest(self.periods))
        self.assertEqual((order["delay_cents"], order["execution_cents"], order["fee_cents"]), (8,12,100))
        self.assertEqual((shortfall["total_cost_cents"], shortfall["nav_adjustment_cents"]), (120,0))
        self.assertEqual(report["nav_cents"], 99900)
        self.assertFalse(report["execution_eligible"])
        self.assertEqual(digest(self.r), before)

    def test_missing_periods_cannot_earn_complete_view(self):
        with self.assertRaisesRegex(ValueError, "EXECUTION_PERIODS_REQUIRED"):
            review_account(**attributed())

    def test_pinned_window_cannot_disappear(self):
        self.r.pop("execution_periods")
        self.rejects("EXECUTION_PERIODS_REQUIRED")

    def test_period_document_is_independently_pinned(self):
        self.frame["target_qty"][ID] = 99
        self.rejects("EXECUTION_PERIODS_UNVERIFIED_OR_REVISED")

    def test_revised_slot(self):
        self.frame["orders"]["order"]["qty"] = 5
        self.r["trusted"]["execution_periods"] = digest(self.periods)
        self.rejects("EXECUTION_PERIOD_GAP")

    def test_resealed_period_wrong_order(self):
        self.frame["orders"]["order"]["qty"] = 14
        self.repin()
        self.rejects("EXECUTION_PERIOD_GAP")

    def test_late_frame_cannot_explain_prior_attribution(self):
        self.frame["available_at"] = at(23)
        self.repin()
        self.rejects("EXECUTION_PERIOD_GAP")

    def test_unreferenced_period(self):
        self.periods["records"]["extra"] = self.frame
        self.repin()
        self.rejects("EXECUTION_PERIOD_KEYS")

    def test_inflated_unfilled_balance(self):
        self.order.update(qty=14, status="cancelled", opportunity=self.mark)
        self.rejects("EXECUTION_ORDER_CONFLICT")

    def test_fictional_rejected_order(self):
        self.orders.append(dict(self.order, order_id="extra", status="rejected", opportunity=self.mark))
        self.rejects("EXECUTION_ORDER_COVERAGE")

    def test_ledger_order_absent(self):
        self.orders.clear()
        self.rejects("EXECUTION_ORDER_COVERAGE")

    def test_ledger_order_alias(self):
        self.order["order_id"] = "alias"
        self.rejects("EXECUTION_ORDER_COVERAGE")

    def test_duplicate_attribution_order(self):
        self.orders.append(deepcopy(self.order))
        self.rejects("EXECUTION_ORDER_COVERAGE")

    def test_decision_after_reservation(self):
        late = "2025-01-02T17:00:00-05:00"
        self.order["decision_at"] = late
        self.order["decision"].update(as_of=late, available_at=late)
        self.order["arrival"] = None
        self.rejects("EXECUTION_ORDER_CLOCK")

    def test_terminal_before_fill(self):
        self.order["end_at"] = at(1)
        self.rejects("EXECUTION_ORDER_CLOCK")

    def test_arrival_before_reservation(self):
        self.order["arrival"] = self.order["decision"]
        self.rejects("EXECUTION_ARRIVAL_CLOCK")

    def test_missing_quote_keeps_limited_view(self):
        self.order["arrival"] = None
        c = self.review()["comparison"]
        self.assertEqual(c["coverage"], "local_only")
        self.assertIn("partial:shortfall", c["gaps"])
        self.assertIsNone(c["attribution"]["shortfall"]["orders"]["order"]["delay_cents"])

    def test_period_reference_conflict(self):
        self.r["evidence"]["comparison"]["chain"]["execution"]["periods_sha256"] = digest("elsewhere")
        self.rejects("EXECUTION_REVISION")

    def test_same_fee_different_split(self):
        cost = self.frame["costs"]["trade"]
        cost.update(commission_cents=30, tax_cents=70)
        cost.pop("input_sha256")
        statement = self.frame["fill_cost_inputs"]["trade"]
        statement["cost_sha256"] = digest(cost)
        cost["input_sha256"] = digest(statement)
        self.repin()
        self.rejects("EXECUTION_FEE_CONFLICT")

    def test_distinct_closing_audit(self):
        cut = self.frame["audit"]
        cut["checked_at"] = at(3)
        del cut["digest"]
        cut["digest"] = digest(cut)
        self.repin()
        self.rejects("EXECUTION_CUT_CONFLICT")

    def test_replay_same_immutable_period(self):
        self.assertEqual(self.review(), self.review())

    def test_revised_target_with_same_ledger(self):
        self.frame["target_sha256"] = digest("changed")
        self.repin()
        self.rejects("EXECUTION_DECISION_REVISION")

    def test_revised_risk_receipt_with_same_ledger(self):
        self.r["evidence"]["comparison"]["chain"]["risk"]["source_sha256"] = digest("other")
        self.rejects("EXECUTION_DECISION_REVISION")

    def test_execution_history_must_match_even_with_identical_fills(self):
        self.r["evidence"]["comparison"]["chain"]["execution"]["source_sha256"] = digest("other")
        self.rejects("EXECUTION_HISTORY_REVISION")

    def test_incomplete_target_keeps_only_partial_coverage(self):
        self.r["evidence"]["comparison"]["chain"].pop("target")
        report = self.review()
        self.assertEqual(report["comparison"]["coverage"], "local_only")
        self.assertIn("missing:target", report["comparison"]["gaps"])

    def test_unsupported_reference_cannot_claim_a_review(self):
        r = inputs()
        r["evidence"]["comparison"]["chain"]["execution"]["periods_sha256"] = digest(self.periods)
        r["trusted"]["evidence"] = digest(r["evidence"])
        with self.assertRaisesRegex(ValueError, "EXECUTION_PERIODS_REQUIRED"):
            review_account(**r)

def pooled_receipt(r, sid):
    first,last = r["audits"]
    book = last["snapshot"]
    chain = r["evidence"]["comparison"]["chain"]
    costs, statements, orders = {}, {}, {}
    for fid,fill in book["fills"].items():
        c = {k: fill[k] for k in ("fill_id", "instrument_id", "qty", "price_cents", "fee_cents",
                                 "side", "cash_change_cents", "fee_ref", "occurred_at")}
        c.update(fee_version=1, commission_cents=fill["fee_cents"], tax_cents=0, as_of=book["as_of"],
                 currency="USD", reference_price_cents=fill["price_cents"],
                 notional_cents=fill["qty"]*fill["price_cents"], embedded_spread_cents=0,
                 slippage_cents=0, deviation_cents=0)
        s = dict(source_ref="independent/"+fid, published_at=book["as_of"], fill_sha256=digest(fill),
                 cost_sha256=digest(c))
        c["input_sha256"] = digest(s)
        costs[fid], statements[fid] = c,s
    target = chain["target"]["source_sha256"]
    risk = chain["risk"]["source_sha256"]
    for oid,row in book["orders"].items():
        orders[oid] = dict(instrument_id=row["instrument_id"], side=row["side"], qty=row["qty"],
                           target_id=target, risk_sha256=risk)
    frame = dict(period_id="a", strategy_id=sid, strategy_version=1, available_at=book["as_of"],
                 target_sha256=target, quote_sha256=digest("quote"), risk_sha256=risk,
                 license_sha256=digest("terms"), rules_sha256=digest("rules"), data_version="v1",
                 policy_id="policy", target_id=target, run_id=book["run_id"], opening_audit=first, audit=last,
                 target_qty={"sec1":6,"sec2":5}, orders=orders, costs=costs, fill_cost_inputs=statements)
    slot = dict(account_id=book["account_id"], mode="trial", config_id=book["config_id"],
                strategy_id=sid, strategy_version=1, period_id="a", start=first["snapshot"]["as_of"],
                end=book["as_of"], sha256=digest(frame), cost_inputs_sha256=digest(statements))
    return dict(schedule=[slot], records={"a":deepcopy(frame)})

class JointAttribution(unittest.TestCase):
    def setUp(self):
        from test_acceptance_portfolio import setup
        self.req = setup(False, None, False)["inputs"]
        self.groups = {sid: pooled_receipt(self.req, sid) for sid in ("L","S")}
        self.req["execution_periods"] = {"by_strategy": self.groups}

    def run_report(self):
        self.req["trusted"]["execution_periods"] = digest(self.req["execution_periods"])
        return review_account(**self.req)

    def test_verify_both_execution_owners(self):
        report = self.run_report()
        view = report["comparison"]
        splits = view["attribution"]["strategies"]
        self.assertEqual(splits["execution_coverage"], "reconciled")
        self.assertEqual(splits["periods_sha256"], digest(self.req["execution_periods"]))
        self.assertEqual(splits["status"], "ok")
        self.assertEqual(view["coverage"], "local_only")
        self.assertEqual(view["fees_cents"], 13)
        self.assertEqual(splits["net_pnl_cents"], -13)
        self.assertEqual(splits["residual_cents"], 0)
        self.assertEqual({k:v["fee_cents"] for k,v in splits["strategies"].items()}, {"L":4,"S":9})
        self.assertEqual(len(splits["fill_ids"]), 4)

    def test_ledger_only_preserves_numbers_and_reports_gap(self):
        self.req.pop("execution_periods")
        comp = review_account(**self.req)["comparison"]
        attr = comp["attribution"]["strategies"]
        self.assertEqual((attr["status"], attr["net_pnl_cents"]), ("partial", -13))
        self.assertIn("missing:execution_periods", attr["gaps"])
        self.assertIn("partial:strategies", comp["gaps"])
        self.assertEqual(attr["execution_coverage"], "ledger_only")

    def test_reject_lone_receipt_for_combined(self):
        for k in self.groups:
            with self.subTest(owner=k), self.assertRaisesRegex(ValueError, "by_strategy"):
                self.req["execution_periods"] = self.groups[k]
                self.run_report()

    def test_missing_owner(self):
        del self.groups["S"]
        with self.assertRaisesRegex(ValueError, "EXECUTION_OWNERS"):
            self.run_report()

    def test_extra_owner(self):
        self.groups["other"] = self.groups["S"]
        with self.assertRaisesRegex(ValueError, "EXECUTION_OWNERS"):
            self.run_report()

    def test_alias_is_not_independent_evidence(self):
        self.groups["S"] = self.groups["L"]
        with self.assertRaisesRegex(ValueError, "EXECUTION_STRATEGY"):
            self.run_report()

    def test_mutated_account_target(self):
        group = self.groups["S"]
        frame = group["records"]["a"]
        frame["target_qty"]["sec1"] += 1
        group["schedule"][0]["sha256"] = digest(frame)
        with self.assertRaisesRegex(ValueError, "EXECUTION_SHARED_CONFLICT"):
            self.run_report()

def add_second_holding(r):
    from test_acceptance_portfolio import statement, START, CLOSE, A, B
    from domains.performance.valuation import value_account
    start = r["opening"]
    start["cash_cents"] -= 2000
    start["lots"].append(dict(strategy_id="L",instrument_id=B,qty=2,cost_cents=2000))
    fills = {k:{field:v[field] for field in ("instrument_id","order_id","side","qty","price_cents","fee_cents")}
             for k,v in r["audits"][-1]["snapshot"]["fills"].items()}
    r["audits"] = [statement(start,[],START,{A:7,B:2},11000,20000,0,{},0),
                   statement(start,r["events"],CLOSE,{A:6,B:7},6987,19987,13,fills,997)]
    for cut, audit in zip(r["manifest"]["cuts"],r["audits"],strict=True):
        cut["audit_digest"] = audit["digest"]
    pins = r["trusted"]
    pins["manifest"] = digest(r["manifest"])
    e = r["evidence"]
    series = value_account(start,r["events"],r["audits"],manifest=r["manifest"],trusted=pins,as_of=e["valued_at"])
    pins["series"] = digest(series)
    strategy = e["attribution"]["strategies"]
    strategy["opening_cash_cents"]["L"] -= 2000
    strategy["closing_cash_cents"]["L"] -= 2000
    strategy["closing_positions"]["L"][B] += 2
    c = e["comparison"]
    c["chain"]["execution"]["source_sha256"] = r["audits"][-1]["snapshot"]["history_digest"]
    for row in [strategy,c,e["report"],*c["chain"].values()]:
        row["account_digest"] = series["digest"]
    return r



def factor_case(wide=False):
    from test_acceptance_portfolio import setup
    import test_quant_evaluation as sample
    from domains.quant.evaluation import review_holdout

    r = setup(False, None, False)["inputs"]
    if wide:
        add_second_holding(r)
    src = r["evidence"]["attribution"]["strategies"]
    first, last = (a["snapshot"] for a in r["audits"])
    exposure = [dict(instrument_id=k, as_of=first["as_of"], available_at=first["as_of"],
                     source_ref="fixed", values={"F":"0.4" if k=="sec1" else "-0.2"}) for k in first["positions"]]
    factor = dict(factor_id="F", definition_ref="test-definition", source_ref="observed",
                  start_at=first["as_of"], end_at=last["as_of"], available_at=last["as_of"],
                  simple_return="0.02")
    packet = {k:src[k] for k in ("account_digest","run_id","ledger_id","event_upper_seq",
                                 "source_version","published_at","available_at","read_at")}
    packet.update(model="opening_holdings", source_ref="exposures", min_samples=2,
                  max_abs_correlation="0.8", frozen_at=first["as_of"], factors=[factor], exposures=exposure)
    rows = [sample.period(6),sample.period(13)]
    split = sample.split(rows[0])
    attempts = sample.attempts()
    audit = review_holdout(rows,split,attempts,as_of=sample.NOW)
    f = dict(factor_id="F", definition_ref="test-definition", research_run_id=rows[0]["run_id"],
             locked_split_sha256=digest(split), locked_at=split["frozen_at"], periods=rows,
             split=split, attempts=attempts, reviewed_at=sample.NOW, available_at=sample.NOW,
             result_sha256=audit["sha256"])
    r["evidence"]["attribution"]["factors"] = packet
    r["factor_reviews"] = dict(packet_sha256=digest(packet), factors={"F":f})
    r["trusted"]["factor_protocols"] = digest({"F": dict(definition_ref="test-definition",
        research_run_id=rows[0]["run_id"], locked_split_sha256=digest(split), locked_at=split["frozen_at"])})
    r["trusted"].update(factor_reviews=digest(r["factor_reviews"]), evidence=digest(r["evidence"]))
    return r


class FactorAttributionHandoff(unittest.TestCase):
    def setUp(self):
        self.r = factor_case()
        self.source = self.r["factor_reviews"]
        self.f = self.source["factors"]["F"]
        self.packet = self.r["evidence"]["attribution"]["factors"]

    def revised(self):
        self.r["trusted"]["factor_reviews"] = digest(self.source)
        self.r["trusted"]["evidence"] = digest(self.r["evidence"])
        return review_account(**self.r)

    def test_original_exposure_remains_limited(self):
        before = digest(self.r)
        report = review_account(**self.r)
        attr = report["comparison"]["attribution"]["factors"]
        self.assertEqual(digest(self.r),before)
        self.assertEqual(attr["research"]["F"]["status"], "held_out")
        self.assertEqual(attr["research_sha256"], digest(self.source))
        self.assertIn("insufficient_sample", attr["gaps"])
        self.assertEqual(attr["sample_size"], 1)
        self.assertEqual(attr["exposure"], {"F":"0.14"})
        self.assertIsNone(attr["contribution"])
        self.assertFalse(attr["causal"])
        self.assertIn("partial:factors", report["comparison"]["gaps"])

    def test_precomputed_unreviewed_factor_result(self):
        r = with_periods()
        report = review_account(**r)
        v = deepcopy(report["comparison"]["attribution"]["contributions"])
        v.update(feature="S07-12", net_return=report["net_return"], causal=False,
                 contribution={"unreviewed":"1234"}, residual_return="0")
        del v["digest"]
        v["digest"] = digest(v)
        r["evidence"]["comparison"]["factors"] = v
        r["trusted"]["evidence"] = digest(r["evidence"])
        with self.assertRaisesRegex(ValueError,"PRECOMPUTED_VIEW"):
            review_account(**r)

    def test_missing_raw_review(self):
        self.r.pop("factor_reviews")
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_MISSING"):
            review_account(**self.r)

    def test_cross_definition_rejected(self):
        self.f["definition_ref"] = "other"
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_IDENTITY"):
            self.revised()

    def test_unannounced_rewrite(self):
        self.f["definition_ref"] = "other"
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEWS_UNVERIFIED_OR_REVISED"):
            review_account(**self.r)

    def test_revised_scorecard(self):
        self.f["result_sha256"] = digest("unrelated")
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_REVISION"):
            self.revised()

    def test_review_after_opening(self):
        self.f["available_at"] = self.packet["published_at"]
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_CLOCK"):
            self.revised()

    def test_mixed_research_runs(self):
        self.f["research_run_id"] = "other"
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_RUN"):
            self.revised()

    def test_modified_protocol(self):
        self.f["split"]["version"] = "late"
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_IDENTITY"):
            self.revised()

    def test_changed_factor_return(self):
        self.packet["factors"][0]["simple_return"] = "0.5"
        with self.assertRaisesRegex(ValueError,"FACTOR_PACKET_REVISION"):
            self.revised()

    def test_exploration_cannot_be_reported_as_held_out(self):
        from domains.quant.evaluation import review_holdout
        f = self.f
        f["attempts"].append(dict(f["attempts"][-1], trial_id="tuned", tuned=True))
        audit = review_holdout(f["periods"], f["split"], f["attempts"], as_of=f["reviewed_at"])
        f["result_sha256"] = audit["sha256"]
        out = self.revised()["comparison"]["attribution"]["factors"]
        self.assertIn("exploratory:F",out["gaps"])
        self.assertIsNone(out["contribution"])
        self.assertEqual(out["research"]["F"]["status"], "exploratory")


    def test_verified_frozen_factor_receipt(self):
        r = factor_case(True)
        before = digest(r)
        report = review_account(**r)
        item = report["comparison"]["attribution"]["factors"]
        self.assertEqual(before, digest(r))
        self.assertFalse(item["gaps"])
        self.assertEqual(item["weights"], {"sec1":"0.35","sec2":"0.1"})
        self.assertEqual(item["exposure"], {"F":"0.12"})
        self.assertEqual(item["contribution"], {"F":"0.0024"})
        self.assertEqual(item["residual_return"], "-0.00305")
        self.assertEqual(Decimal(item["contribution"]["F"]) + Decimal(item["residual_return"]),
                         Decimal(report["net_return"]))
        self.assertEqual(item["research"]["F"]["status"], "held_out")
        self.assertEqual(item["protocols_sha256"], r["trusted"]["factor_protocols"])
        self.assertFalse(item["causal"])

    def test_unmatched_research_key(self):
        self.source["factors"]["G"] = deepcopy(self.f)
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_COVERAGE"):
            self.revised()

    def test_renamed_definition_and_receipt(self):
        self.f["definition_ref"] = self.packet["factors"][0]["definition_ref"] = "rewritten"
        self.source["packet_sha256"] = digest(self.packet)
        with self.assertRaisesRegex(ValueError,"FACTOR_PROTOCOLS_UNVERIFIED_OR_REVISED"):
            self.revised()

    def test_late_protocol(self):
        self.f["locked_at"] = self.f["split"]["fit_at"]
        with self.assertRaisesRegex(ValueError,"FACTOR_REVIEW_CLOCK"):
            self.revised()

    def test_exposure_after_opening(self):
        self.packet["exposures"][0]["available_at"] = self.packet["published_at"]
        self.source["packet_sha256"] = digest(self.packet)
        with self.assertRaisesRegex(ValueError,"EXPOSURE_LOOKAHEAD"):
            self.revised()

    def test_orphaned_research_pin(self):
        r = with_periods()
        r["trusted"]["factor_protocols"] = self.r["trusted"]["factor_protocols"]
        with self.assertRaisesRegex(ValueError,"UNBOUND_FACTOR_REVIEW"):
            review_account(**r)

    def test_valid_sample_still_requires_untouched_research(self):
        from domains.quant.evaluation import review_holdout
        r = factor_case(True)
        f = r["factor_reviews"]["factors"]["F"]
        f["attempts"].append(dict(f["attempts"][-1],trial_id="retuned",tuned=True))
        f["result_sha256"] = review_holdout(f["periods"],f["split"],f["attempts"],
                                             as_of=f["reviewed_at"])["sha256"]
        r["trusted"]["factor_reviews"] = digest(r["factor_reviews"])
        item = review_account(**r)["comparison"]["attribution"]["factors"]
        self.assertEqual(item["gaps"], ["exploratory:F"])
        self.assertIsNone(item["contribution"])
        self.assertIsNone(item["residual_return"])


def register_experiment(r):
    """A separate fixture registry. Tamper tests never recompute this pin."""
    from hashlib import sha256
    pins = r["trusted"]
    for role, group, key, rows in (("method_origins","methods","entry_id",r["entries"]),
                                    ("reference_answers","cases","case_id",r["cases"])):
        pins[role] = {}
        for row in rows:
            ref = row[key]
            doc = r["originals"][group].get(ref)
            proof = (dict(row=row, unverified=True) if doc is None else
                     dict(row=row, license_ref=doc["license_ref"],
                          original_sha256=sha256(doc["content"]).hexdigest()))
            pins[role][ref] = digest(proof)
    pins["experiment_grants"] = {k:digest(v) for k,v in r["grants"].items()}
    pins["experiment_snapshots"] = {
        ref:digest(dict(plan=item["plan"], licenses=item["licenses"],
                        packet_sha256=sha256(item["packet"].encode()).hexdigest()))
        for ref,item in r["deliveries"].items()}
    pins["experiment_protocol"] = digest(dict(
        catalog=r["catalog_ctx"], benchmark=r["benchmark_ctx"], selected=r["entry_id"], plan=r["plan"],
        entries=[x["entry_id"] for x in r["entries"]], cases=[x["case_id"] for x in r["cases"]],
        snapshots=pins["experiment_snapshots"], origins=pins["method_origins"], answers=pins["reference_answers"]))
    return r


def experiment_case():
    import test_performance_experiments as base
    from test_support_snapshots import SnapshotTests
    sample = SnapshotTests()
    sample.setUp()
    source = sample.plan
    source.update(purpose="experiment_review", snapshot_id="sample-1")
    source["versions"].update(config="config-1", universe_version="members-v1")
    sample.licenses["fixture"].update(purpose=source["purpose"], receivers=["05","04"],
                                       valid_until=base.at(9))
    package = dict(packet=sample.build(), plan=source, sources=sample.sources, licenses=sample.licenses)
    plan = base.plan()
    plan["basis"]["end"] = "2025-02-01T00:00:00Z"
    plan["holdout"]["start"] = plan["basis"]["end"]
    cases = base.cases()
    answer_docs = {row["case_id"]:dict(content=str(row).encode(),license_ref="allowed") for row in cases}
    grants = {"allowed":dict(receiver="04", purpose="experiment_review",active=True,
                references=[x["source_ref"] for x in cases]+["paper:v1","paper:v2"],
                valid_from=base.at(1), valid_until=base.at(9))}
    article = dict(content=b"first edition",license_ref="allowed")
    return register_experiment(dict(catalog_ctx=base.ctx(1), benchmark_ctx=base.ctx(3),
        entries=[base.entry()], entry_id="e1", plan=plan, cases=cases, grants=grants,
        deliveries={"sample-1":package}, originals=dict(methods={"e1":article}, cases=answer_docs),
        trusted={}, as_of=base.at(5)))


class ExperimentReview(unittest.TestCase):
    def setUp(self):
        self.r = experiment_case()
        self.package = self.r["deliveries"]["sample-1"]
        self.grant = self.r["grants"]["allowed"]

    def review(self):
        from domains.performance.service import review_experiment_inputs
        return review_experiment_inputs(**self.r)

    def reject(self, reason):
        with self.assertRaisesRegex(ValueError,reason):
            self.review()

    def test_verified_snapshot_and_fixed_answers(self):
        original = deepcopy(self.r)
        item = self.review()
        self.assertEqual(item["catalog"]["latest"],{"article":"e1"})
        self.assertEqual(item["benchmark"]["known"], {"ok":9,"bad":"deny"})
        self.assertEqual(item["benchmark"]["disputed"], ["unclear"])
        self.assertEqual(item["datasets"]["sample-1"]["versions"],self.package["plan"]["versions"])
        self.assertEqual(item["methods"],self.r["trusted"]["method_origins"])
        self.assertEqual(item["answers"],self.r["trusted"]["reference_answers"])
        self.assertFalse(item["execution_eligible"])
        self.assertEqual(item.pop("digest"),digest(item))
        item["datasets"]["sample-1"]["versions"].clear()
        self.assertEqual(self.r,original)

    def revision(self):
        self.r["entries"].append(dict(self.r["entries"][0],entry_id="e2",version="v2",
            origin_ref="paper:v2",replaces="e1",change_reason="correction"))
        self.r["originals"]["methods"]["e2"]=dict(content=b"second edition",license_ref="allowed")
        self.r["entry_id"]="e2"
        self.r["plan"]["candidate"]["version"]="v2"

    def test_method_versions_retained(self):
        self.revision()
        register_experiment(self.r)
        out = self.review()
        self.assertEqual(out["catalog"]["entries"]["e2"]["replaces"],"e1")
        self.assertEqual(out["benchmark"]["candidate"]["version"],"v2")
        self.assertNotEqual(out["methods"]["e1"],out["methods"]["e2"])

    def test_previous_version_cannot_return(self):
        self.revision()
        self.r["entry_id"]="e1"
        register_experiment(self.r)
        self.reject("SUPERSEDED_CANDIDATE")

    def test_missing_reference_remains_pending(self):
        row = dict(self.r["entries"][0],method_id="lead",entry_id="e2")
        row.pop("origin_ref")
        self.r["entries"].append(row)
        register_experiment(self.r)
        self.assertEqual(self.review()["catalog"]["pending"],{"e2":["origin_ref"]})
        self.r["entry_id"]="e2"
        register_experiment(self.r)
        self.reject("UNVERIFIED_CANDIDATE")

    def test_relabelled_article(self):
        self.r["entries"][0]["origin_ref"]="paper:v2"
        self.reject("METHOD_ORIGINS_UNVERIFIED_OR_REVISED")

    def test_altered_original(self):
        self.r["originals"]["methods"]["e1"]["content"]=b"substitute"
        self.reject("METHOD_ORIGINS_UNVERIFIED_OR_REVISED")

    def test_article_missing(self):
        self.r["originals"]["methods"].clear()
        self.reject("EXPERIMENT_ORIGINAL_COVERAGE")

    def test_answer_changed(self):
        self.r["cases"][0]["expected"]=999
        self.reject("REFERENCE_ANSWERS_UNVERIFIED_OR_REVISED")

    def test_dispute_laundering(self):
        self.r["cases"][2].update(review="verified",expected=1)
        self.reject("REFERENCE_ANSWERS_UNVERIFIED_OR_REVISED")

    def test_answer_material_changed(self):
        self.r["originals"]["cases"]["ok"]["content"]=b"corrected"
        self.reject("REFERENCE_ANSWERS_UNVERIFIED_OR_REVISED")

    def test_resealed_answer_without_protocol(self):
        old = self.r["trusted"]["experiment_protocol"]
        self.r["cases"][0]["expected"]=999
        register_experiment(self.r)
        self.r["trusted"]["experiment_protocol"]=old
        self.reject("EXPERIMENT_PROTOCOL_UNVERIFIED_OR_REVISED")

    def test_substituted_license(self):
        self.r["cases"][0]["license_ref"]="other"
        self.reject("EXPERIMENT_CASE_LICENSE")

    def test_unregistered_license(self):
        self.r["grants"].clear()
        self.reject("EXPERIMENT_LICENSE_MISSING")

    def test_revoked_license(self):
        self.grant["active"]=False
        register_experiment(self.r)
        self.reject("EXPERIMENT_LICENSE_SCOPE")

    def test_end_exclusive_on_review(self):
        self.grant["valid_until"]=self.r["as_of"]
        register_experiment(self.r)
        self.reject("EXPERIMENT_LICENSE_CLOCK")

    def test_grant_not_covering_answer(self):
        self.grant["references"].remove("sample:bad")
        register_experiment(self.r)
        self.reject("EXPERIMENT_LICENSE_SCOPE")

    def test_revised_scope(self):
        self.r["benchmark_ctx"]["strategy_id"]="other"
        self.reject("EXPERIMENT_PROTOCOL_UNVERIFIED_OR_REVISED")

    def test_snapshot_batch_changed(self):
        self.package["sources"]["raw-1"]=b"changed"
        self.reject("unreproducible:changed")

    def test_wrong_receiver(self):
        self.package["licenses"]["fixture"]["receivers"]=["05","01"]
        register_experiment(self.r)
        self.reject("license_scope")

    def test_dataset_license_expired_at_review(self):
        self.package["licenses"]["fixture"]["valid_until"]=self.r["as_of"]
        register_experiment(self.r)
        self.reject("license_expired")

    def test_dataset_license_absent_at_freeze(self):
        self.package["licenses"]["fixture"]["valid_from"]=self.r["as_of"]
        register_experiment(self.r)
        self.reject("license_expired")

    def test_other_universe(self):
        self.package["plan"]["versions"]["universe_version"]="other"
        register_experiment(self.r)
        self.reject("EXPERIMENT_SNAPSHOT_SCOPE")

    def test_missing_snapshot(self):
        self.r["deliveries"].clear()
        self.reject("EXPERIMENT_SNAPSHOT_COVERAGE")

    def test_future_snapshot(self):
        self.package["plan"]["as_of"]=self.r["as_of"]
        register_experiment(self.r)
        self.reject("EXPERIMENT_SNAPSHOT_CLOCK")

    def test_after_review(self):
        self.r["as_of"]=self.r["catalog_ctx"]["as_of"]
        self.reject("EXPERIMENT_CLOCK")


class RestoredEvidence(unittest.TestCase):
    """Use real backups in fresh T7 fixture stores. Never touch an active project store."""

    def setUp(self):
        import tempfile
        from pathlib import Path
        from domains.data_support import storage
        from test_performance_lifecycle import drill, ctx
        self.ctx = ctx(13)
        self.d = drill()
        storage.guard.require_external_output(storage.TEMP)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=storage.TEMP, prefix="proof-")))
        self.source = storage.IsolatedStore(self.root / "origin")
        self.active = self.source.publish("current", "v0", "acct", {"unchanged": 1}, writer="test")
        self.d["active_before"] = self.d["active_after"] = digest(self.source.read(self.active))
        self.index = {}
        for part, name, body in (("files", "state", storage.fixed_input()),
                                 ("dependencies", "policy", {"threshold": 2})):
            ref = self.source.publish(name, "v0", "saved", body, writer="test")
            self.index[part] = {name: self.source.backup(ref)}
            self.d["backup"][part][name] = self.d["restored"][part][name] = digest(body)
        self.pins = self.register()

    def register(self):
        return dict(drill=digest(self.d), recovery_inputs=digest([self.ctx, self.d, self.active, self.index]))

    def verify(self):
        from domains.performance import service
        return service.review_restored_copy(self.ctx, self.d, store=self.source, active=self.active,
                                            indices=self.index, trusted=self.pins)

    def backup_path(self, part="files", name="state"):
        key = self.index[part][name]["reference"]["key"]
        return self.root / "origin" / f"backup-{key}.json"

    def test_recheck_each_backup_and_query_without_overwrite(self):
        from domains.data_support import storage
        original = {p: p.read_bytes() for p in (self.root / "origin").iterdir()}
        from unittest.mock import patch
        observed = []
        restore = storage.IsolatedStore.restore

        def checked(source, index, target):
            result = restore(source, index, target)
            ref = index["reference"]
            if ref["name"] == "state":
                self.assertIsNot(source, target)
                observed.append(storage.fixed_query(target.read(ref)))
            return result

        with patch.object(storage.IsolatedStore, "restore", checked):
            first = self.verify()
            self.assertEqual(first, self.verify())
        self.assertEqual(observed, [5, 5])
        self.assertTrue(first["review"]["rollback_verified"])
        self.assertFalse(first["execution_eligible"])
        self.assertEqual(first["manifest"], self.d["backup"])
        self.assertEqual(storage.fixed_query(self.source.read(self.index["files"]["state"]["reference"])), 5)
        self.assertEqual(original, {p: p.read_bytes() for p in (self.root / "origin").iterdir()})

    def test_valid_report_does_not_replace_backup(self):
        self.verify()
        self.backup_path().unlink()
        with self.assertRaisesRegex(ValueError, "missing backup"):
            self.verify()

    def test_reject_corrupt_dependency(self):
        p = self.backup_path("dependencies", "policy")
        p.unlink()
        p.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "corrupt backup"):
            self.verify()

    def test_reject_missing_index_and_extra(self):
        part = self.index["dependencies"]
        ref = part.pop("policy")
        for name in (None, "unrelated"):
            if name:
                part[name] = ref
            self.pins = self.register()
            with self.assertRaisesRegex(ValueError, "RECOVERY_COVERAGE"):
                self.verify()

    def test_index_must_match_independent_registration(self):
        self.index["files"]["state"]["bytes"] += 1
        with self.assertRaisesRegex(ValueError, "RECOVERY_INPUTS_UNVERIFIED"):
            self.verify()

    def test_reject_wrong_archive_size_even_with_new_pin(self):
        self.index["files"]["state"]["bytes"] += 1
        self.pins = self.register()
        with self.assertRaisesRegex(ValueError, "bytes"):
            self.verify()

    def test_reject_wrong_source_version_or_copy(self):
        for key in ("old_version", "backup_id"):
            old = self.d[key]
            self.d[key] = "wrong"
            self.pins = self.register()
            with self.assertRaisesRegex(ValueError, "RECOVERY_VERSION"):
                self.verify()
            self.d[key] = old

    def test_reject_relabelled_active_state(self):
        self.d["active_before"] = self.d["active_after"] = digest("wrong")
        self.pins = self.register()
        with self.assertRaisesRegex(ValueError, "RECOVERY_ACTIVE"):
            self.verify()

    def test_reject_consistent_but_false_manifests(self):
        for k in ("backup", "restored"):
            self.d[k]["files"]["state"] = digest("not in copy")
        self.pins = self.register()
        with self.assertRaisesRegex(ValueError, "RECOVERY_CONTENT"):
            self.verify()

    def test_reject_wrong_account(self):
        self.ctx["account_id"] = "other"
        self.pins = self.register()
        with self.assertRaisesRegex(ValueError, "DRILL_BINDING"):
            self.verify()

    def test_preserve_disable_only_and_failed_migration(self):
        self.d["irreversible"] = ["layout"]
        self.pins = self.register()
        self.assertEqual(self.verify()["review"]["status"], "disable_only")
        self.d["migration_passed"] = False
        self.pins = self.register()
        self.assertEqual(self.verify()["review"]["status"], "failed")


class CheckedDrift(unittest.TestCase):
    def setUp(self):
        from test_performance_returns import series
        from test_performance_lifecycle import drift, ctx
        self.ctx = dict(ctx(5), account_id="A1", config_id="C1", as_of=at(23))
        self.data = series(10000, 11000, 9900, 9999, 9999)
        self.calendar = convention(self.data)
        self.policy, self.past, self.current = drift()
        self.policy.update(frozen_at=at(2), net_delta_bps=50)
        for offset, window in ((0, self.past), (2, self.current)):
            window["scope"].update(account_id="A1", config_id="C1")
            window.update(start=at(offset), end=at(offset + 2))
            for i, obs in enumerate(window["observations"], offset):
                obs.update(at=at(i), available_at=at(i), net_bps=None)
        self.register()

    def register(self):
        self.pins = dict(series=digest(self.data), convention=digest(self.calendar),
                         drift_protocol=digest([self.ctx, self.policy, self.past, self.current,
                                                digest(self.data), digest(self.calendar)]))

    def verify(self):
        from domains.performance import service
        return service.review_return_drift(self.ctx, self.policy, self.past, self.current,
                                           series=self.data, convention=self.calendar, trusted=self.pins)

    def test_uses_period_net_returns_and_keeps_signals_separate(self):
        self.current["observations"][0]["missing"] = ["gp"]
        self.register()
        row = self.verify()
        self.assertFalse(row["execution_eligible"])
        self.assertEqual(row["review"]["alerts"], ["missing.gp", "net_bps"])
        self.assertEqual(row["review"]["metrics"]["net_bps"]["delta"], {"numerator": 50, "denominator": 1})
        self.assertFalse(row["review"]["factor_invalidated"])
        self.assertIsNone(self.current["observations"][0]["net_bps"])

    def test_no_repetition_of_account_returns_per_security(self):
        self.current["observations"].append(dict(self.current["observations"][0],
                                                 observation_id="more", instrument_id="other"))
        self.register()
        out = self.verify()["review"]["metrics"]
        self.assertEqual(out["score"]["current_count"], 3)
        self.assertEqual(out["net_bps"]["current_count"], 2)
        self.assertEqual(out["net_bps"]["delta"]["numerator"], 50)

    def test_sub_basis_point_not_rounded_to_alert(self):
        from test_performance_returns import series
        self.data = series(1000000, 1000000, 1000000, 1009999, 1009999)
        self.register()
        out = self.verify()["review"]
        self.assertEqual(out["metrics"]["net_bps"]["delta"], dict(numerator=9999, denominator=200))
        self.assertEqual(out["alerts"], [])

    def test_reject_second_source_of_returns(self):
        self.current["observations"][0]["net_bps"] = 0
        self.register()
        with self.assertRaisesRegex(ValueError, "DRIFT_RETURN_CONFLICT"):
            self.verify()

    def test_no_signals_keeps_return_coverage(self):
        self.current["observations"] = []
        self.register()
        out = self.verify()["review"]
        self.assertEqual(out["alerts"], ["net_bps"])
        self.assertIn("score", out["insufficient"])

    def test_reject_wrong_strategy(self):
        self.ctx["strategy_id"] = "other"
        self.register()
        with self.assertRaisesRegex(ValueError, "DRIFT_ACCOUNT"):
            self.verify()

    def test_reject_different_scope(self):
        self.past["scope"]["mode"] = "actual_planning"
        self.register()
        with self.assertRaisesRegex(ValueError, "WINDOW_SCOPE"):
            self.verify()

    def test_reject_unpinned_policy(self):
        self.policy["min_samples"] += 1
        with self.assertRaisesRegex(ValueError, "DRIFT_PROTOCOL_UNVERIFIED"):
            self.verify()

    def test_reject_period_cut_in_half(self):
        self.current["start"] = self.past["end"] = at(2).replace("16:00", "12:00")
        self.policy["frozen_at"] = at(1)
        self.register()
        with self.assertRaisesRegex(ValueError, "DRIFT_PERIOD"):
            self.verify()

    def test_reject_missing_current_period(self):
        self.current["end"] = at(5)
        self.register()
        with self.assertRaisesRegex(ValueError, "DRIFT_PERIOD"):
            self.verify()

    def test_reject_changed_calendar(self):
        self.calendar["boundaries"].pop()
        self.register()
        with self.assertRaisesRegex(ValueError, "DRIFT_CALENDAR"):
            self.verify()

    def test_reject_tampered_series_even_with_fresh_pin(self):
        self.data["periods"][0]["net_return"] = "0.2"
        self.register()
        with self.assertRaisesRegex(ValueError, "REVISED_VALUATION"):
            self.verify()

    def test_reject_future_valuation(self):
        self.ctx["as_of"] = at(5)
        self.register()
        with self.assertRaisesRegex(ValueError, "FUTURE_SERIES"):
            self.verify()

    def test_insufficient_periods_do_not_invalidate_factor(self):
        self.policy["min_samples"] = 3
        self.register()
        row = self.verify()["review"]
        self.assertIn("net_bps", row["insufficient"])
        self.assertEqual(row["status"], "insufficient")
        self.assertFalse(row["factor_invalidated"])
