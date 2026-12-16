"""Whole-module contracts using only hand-built isolated cases."""
import hashlib
import json
import sqlite3
import unittest
from copy import deepcopy
from decimal import Decimal

import test_investment_integration as inv
import test_quant_allocation as books
import test_quant_factors as factor_cases
import test_quant_netting as nets
import test_quant_ranking as ranks
import test_quant_strategy_budget as budgets
from domains.control import contracts
from domains.control.contracts import digest
from domains.data_support import snapshots
from domains.quant import factors, ranking, service, targets


def bundle(values, *, held=None, route="quant", prices=None, k=2, **policy):
    source = books.fixture(values,held=held,route=route,prices=prices,k=k,**policy)
    source.pop("ranking")
    source["inputs"] = ranks.case(values, held=list(held or {}), route=route, k=k)
    return source


def rerank(source):
    inputs = ranks.pin(source["inputs"])
    source["expected"]["ranking_sha256"] = digest(ranking.rank_candidates(**inputs))
    return source


def factor_inputs(batch):
    stamp = factor_cases.T
    scores = factors.score_manifest(batch, expected_sha256=batch["sha256"], period_id="p1",
                                    published_at=stamp, received_at=stamp, excluded_symbols={})
    inputs = ranks.case(dict.fromkeys(factor_cases.IDS,1))
    market = inputs["market"]
    early = factor_cases.BEFORE
    for r in [market["scope"],market["calendar"],*market["mappings"],*market["history"]["records"]]:
        r.update(available_at=early, received_at=early, processed_at=early)
        if "valid_from" in r:
            r.update(valid_from=early)
    market["scope"]["version"] = scores["scope_version"]
    for r in market["mappings"]:
        r["symbol"] = "S" + r["security_id"]
    market["calendar"].update(coverage_start="2025-01-06", coverage_end="2025-01-07",
                              closed_dates=[], sessions=[
        dict(date=f"2025-01-0{day}", open=f"2025-01-0{day}T09:30:00-05:00",
             close=f"2025-01-0{day}T16:00:00-05:00", half_day=False) for day in (6,7)])
    inputs["plan"].update(as_of=stamp, configured_at=early, horizon=scores["horizon"],
                          valid_until=scores["valid_until"],factors=[ranks.factor(scores)])
    inputs["batches"] = [scores]
    return ranks.pin(inputs)


def bind_members(db, planning):
    """Independently registered fictional portfolios. Both have the same display name."""
    from domains.investment import policy
    policy.install(db)
    pins = {}
    for sid in ("L", "S"):
        record = policy.register_portfolio(db, "p" + sid, display_name="Growth",
            purpose="long horizon" if sid == "L" else "short horizon", owner="owner-A",
            strategy_id=sid, mode=planning["request"]["mode"], account_alias=planning["request"]["account_id"],
            capacity_ref="cap-A", recorded_at="2024-01-02T09:00:00-05:00")
        pins[sid] = record["sha256"]
    planning["portal"]["membership_sha256"] = digest(pins)


def net_originals(db, planning, sources=None):
    """Independent fictional 03 cuts. The earlier fills are 4 and 3, even for a changed planning row."""
    from datetime import datetime, timedelta
    request = planning["request"]
    decision = request["decision_at"]
    account = planning["account"]
    cut = account["available_at"]
    def ago(minutes):
        return (datetime.fromisoformat(cut) - timedelta(minutes=minutes)).isoformat()

    def leg(symbol, qty, reason):
        return dict(instrument_id=symbol, action="set_target" if qty else "exit_to_zero",
                    weight=str(qty * 1000) + "/10000", price="10.00", buy_price_cap=None,
                    judgment_ref=None, score_ref=digest(symbol), reason=reason)

    records = {}
    for row in planning["strategies"]:
        sid = row["strategy_id"]
        held, cash = {"L": (4, 6000), "S": (3, 7000)}[sid]
        carried = deepcopy(account["pending"]) if sid == "L" else []
        base = dict(account_id=request["account_id"], strategy_id=sid, currency="USD",
                    mode=request["mode"], route="quant", constraint_ref=digest("rule"),
                    universe_sha256=digest(["sec1", "sec2"]), config_id=request["policy_ref"],
                    data_snapshot=digest("source"), nav="100.00")
        pieces = [("sec1", 8 if carried else 10, held, "previous-" + sid)]
        if carried:
            pieces.append(("sec2", 2, 0, "order-L-sec2"))
        previous = dict(base, decision_id="before-" + request["request_id"], position_id="opening",
                        decision_at=ago(30), earliest_execution_at=ago(20), valid_until=account["expires_at"],
                        holdings={}, cash_weight="0", legs=[leg(i, n, "start") for i, n, _, _ in pieces])
        packet = targets.build(previous)
        checks = {}
        for symbol, ordered, filled, oid in pieces:
            def part(kind, **body):
                return dict(body, kind=kind, account_id=request["account_id"], instrument_id=symbol,
                            source_ref=kind + "-" + oid, target_sha256=packet["sha256"])
            closed = ordered - filled if symbol == "sec1" else 0
            checks[symbol] = dict(
                receipt=part("receipt", prior_qty=0, position_id="opening", at=ago(29), accepted=True),
                order=part("order", quantity=ordered, side="buy", intent_id=oid, at=ago(25)),
                fills=part("fills", quantity=filled, price="10.00" if filled else None, fees="0.00",
                           reason="partial" if filled else "pending", intent_id=oid, at=ago(10)),
                book=part("book", quantity=filled, intent_id=oid, fees="0.00", as_of=cut),
                released_qty=closed, release=dict(status="confirmed", intent_id=oid, quantity=closed,
                                                  source_ref="cancel-" + oid, at=ago(5)) if closed else None)
        prior = dict(expected=previous, packet=packet, checks=checks)
        statement = dict(account_id=request["account_id"], currency="USD", mode=request["mode"],
                         strategy_id=sid, portfolio_id="p" + sid, snapshot_id=request["snapshot_id"],
                         version=account["version"], source_ref="statement-" + sid, status="reconciled",
                         positions={"sec1": held}, cash_cents=cash, pending=carried,
                         frozen_cents=2004 if carried else 0, as_of=cut, available_at=cut)
        if sources is not None:
            current = service.propose(**sources[sid]["proposal"])["packet"]
            receipt = sources[sid]["receipt"]
        else:
            qty = 6 if sid == "L" else 0
            target = dict(base, decision_id=request["request_id"], position_id=request["snapshot_id"],
                          decision_at=decision, earliest_execution_at=request["earliest_execution_at"],
                          valid_until=account["expires_at"], holdings={"sec1": held},
                          cash_weight=str(10000 - qty * 1000) + "/10000",
                          legs=[leg("sec1", qty, "review" if qty else "exit")])
            current = targets.build(target)
            snapshot = {k: target[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
            snapshot.update(prices={"sec1": "10.00"}, as_of=decision, active_refs=[digest("sec1")])
            receipt = targets.receive(db, current, expected=target, current=snapshot, at=decision)
            row.update(source_ref=current["sha256"], published_at=decision, available_at=decision, read_at=decision)
        records[sid] = dict(statement=statement, prior=prior, packet=current, receipt=receipt)
    request["inputs_sha256"] = digest([planning[k] for k in ("portal", "account", "strategies")])
    return dict(purpose="NET_REVIEW", allowed=True, grant_ref="fixture-net-" + request["request_id"],
                available_at=decision, valid_until=account["expires_at"], sources=records,
                source_sha256=digest(records), request_sha256=digest(request),
                portal_sha256=digest(planning["portal"]), account_sha256=digest(account))


def register_net(db, planning, sources=None):
    original = net_originals(db, planning, sources) if db.in_transaction else None
    return service.net_review(db, **planning, resolve=lambda *_: deepcopy(original))


class Review(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        service.install(self.db)
        self.db.execute("BEGIN")

    def test_paired_01_card_rechecked_at_02_after_withdrawal(self):
        origin = inv.HostTests()
        origin.setUp()
        self.addCleanup(origin.doCleanups)
        origin.issue()
        sent = origin.send()
        def observe(at):
            return service.research_snapshot(origin.db, portfolio_id="pf", references={"j":"in"},
                as_of=inv.time(at), read_at=inv.time(at), source_ref="fixture", **origin.host)
        self.assertEqual(observe("09:40")["cards"],[sent["packet"]["data"]])
        with self.assertRaises(ValueError):
            observe("09:30")
        origin.f.decision(origin.draft,action="withdraw",ref="r",at=inv.time("10:00"))
        with self.assertRaises(ValueError):
            observe("10:01")
        self.assertEqual(observe("09:40")["cards"],[sent["packet"]["data"]])

    def check_label_delivery(self, batch):
        from test_quant_labels import plan, quote
        fx = factor_cases
        days = [fx.t(day)[:10] for day in (6, 7, 8)]
        schedule = dict(market="XNAS", version="fixture1", source="fixture/days", timezone="America/New_York",
                        available_at=fx.BEFORE, received_at=fx.BEFORE, processed_at=fx.BEFORE,
                        coverage_start=days[0], coverage_end=days[-1], closed_dates=[],
                        sessions=[dict(date=d, open=d+"T09:30:00-05:00", close=d+"T16:00:00-05:00",
                                       half_day=False) for d in days])
        def price(day, amount):
            stamp = fx.t(day, "14:30:00")
            return dict(security_id="A", observed_at=stamp, available_at=stamp, event_id="auction-"+stamp,
                        field="official_opening_auction", value=amount, currency="USD", adjustment="raw",
                        unit="USD_per_unadjusted_share")

        def review(change):
            policy, rows, calendar = plan(), [quote("A")], deepcopy(schedule)
            record = dict(security_id="A", revision=1, data_version="d1", entry=price(7,100), exit=price(8,110),
                          events=[], events_complete=True, available_at=fx.t(8))
            if change == "closed":
                calendar["closed_dates"].append(calendar["sessions"].pop(1)["date"])
            elif change == "night":
                stamp = fx.t(7,"03:50:00")
                policy["allowed_entries"] = [stamp]
                rows[0]["data"]["entry_at"] = stamp
                record["entry"].update(observed_at=stamp, available_at=stamp)
            elif change == "price":
                record["entry"]["value"] = 98
            elif change == "adjusted":
                record["entry"]["field"] = "open"
            elif change == "missing":
                record["entry"] = rows[0]["data"]["entry_price"] = None
            originals = {"fixture/A":record}
            grant = dict(purpose="RETURN_LABELS", valid_from=fx.BEFORE, valid_until=fx.t(10), revoked=False,
                         batch_sha256=batch["sha256"], calendar=calendar, calendar_sha256=digest(calendar),
                         auction="open", sessions=1, originals=originals, originals_sha256=digest(originals),
                         records_sha256=digest(rows), data_version="d1", policy_id=policy["policy_id"],
                         plan_sha256=digest(policy))
            calls = []
            def resolve(key, stamp):
                self.assertEqual((key, stamp), (batch["batch_id"], fx.LATE))
                calls.append(key)
                return dict(grant, revoked=change=="withdrawn" and len(calls)==2)
            return service.review_return_labels(batch, policy, rows, as_of=fx.LATE, resolve=resolve)

        before = deepcopy(batch)
        result = review("ok")
        self.assertEqual(result["labels"]["rows"]["A"]["forward_return"], "0.1")
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(review("missing")["review"]["label_gaps"]["A"], "missing_entry_quote")
        for case, reason in (("closed","LABEL_FIRST_AUCTION"), ("night","LABEL_FIRST_AUCTION"),
                             ("price","LABEL_PRICE_MISMATCH"), ("adjusted","LABEL_OPEN_BASIS"),
                             ("withdrawn","LABEL_RIGHTS")):
            with self.subTest(case=case), self.assertRaisesRegex(ValueError, reason):
                review(case)
        self.assertEqual(before, batch)

    def test_factor_to_full_roster_ranking_without_forward_labels(self):
        raw = factor_cases.batch()
        self.check_label_delivery(raw)
        data = factor_inputs(raw)
        ranked = ranking.rank_candidates(**data)
        self.assertEqual(ranked["selected"], ["D","C"])
        self.assertFalse(ranked["execution_eligible"])
        data["batches"][0]["rows"][0]["score"]="99.000000"
        with self.assertRaisesRegex(ValueError, "BATCH_CONTENT"):
            ranking.rank_candidates(**data)

    def test_no_scores_are_not_a_missing_batch_or_an_empty_roster(self):
        raw = factor_cases.calculate([])["batch"]
        ranked = ranking.rank_candidates(**factor_inputs(raw))
        self.assertEqual(list(ranked["batches"].values()),["NO_SCORES"])
        self.assertEqual(len(ranked["missing"]),4)
        self.assertFalse(ranked["selected"])

    def test_three_routes_from_ranking_to_cent_balanced_packet(self):
        for route in ("quant","joint","research"):
            with self.subTest(route):
                p = service.propose(**bundle({"A":1,"B":2}, route=route, prices={"A":1234,"B":2345}))["packet"]
                self.assertEqual([q["target_qty"] for q in p["quantities"]],[40,21])
                self.assertEqual(Decimal(p["cash_after_rounding"]),Decimal("13.95"))
                for leg in p["request"]["legs"]:
                    self.assertEqual(leg["score_ref"] is None,route=="research")
                    self.assertEqual(leg["judgment_ref"] is None,route=="quant")
                self.assertFalse(p["execution_eligible"])

    def test_holding_exit_and_unfilled_cash(self):
        data = bundle({"A":1,"B":2},held={"A":2},k=1,budget_cents=50000)
        result = service.propose(**data)
        self.assertEqual([(r["action"],r["instrument_id"]) for r in result["packet"]["request"]["legs"]],
                          [("exit_to_zero","A"),("set_target","B")])
        self.assertEqual(Decimal(result["packet"]["cash_after_rounding"]),500)

    def test_joint_reranks_whole_universe_then_returns_only_one_leg(self):
        data = bundle({f"S{i}":i for i in range(1,12)},route="joint",k=10)
        data["inputs"]["research"]["cards"] = [ranks.card("S1")]
        report = service.propose(**rerank(data))
        self.assertEqual(report["ranking"]["ranked"][0]["instrument_id"], "S1")
        self.assertEqual(report["packet"]["quantities"][0]["target_qty"],10)
        self.assertEqual(Decimal(report["packet"]["cash_after_rounding"]),900)

    def test_missing_batch_cannot_generate_an_exit(self):
        data = bundle({"A":1},held={"A":10})
        data["inputs"]["batches"] = []
        report = service.propose(**rerank(data))
        self.assertEqual(report["allocation"]["status"],"MISSING_BATCH")
        self.assertIsNone(report["packet"])

    def test_no_seats_small_target_and_infeasible_limits(self):
        data = bundle({"A":1},k=1,budget_cents=100)
        packet = service.propose(**data)["packet"]
        self.assertFalse(packet["request"]["legs"])
        self.assertEqual(Decimal(packet["cash_after_rounding"]),1000)
        blocked = bundle({"A":1,"B":2},k=2,min_equity="0.9",max_single="0.4")
        self.assertIsNone(service.propose(**blocked)["packet"])

    def test_cannot_replace_allocation_inputs_after_pin(self):
        data = bundle({"A":2})
        data["quotes"]["rows"][0]["price_cents"]=500
        with self.assertRaisesRegex(ValueError,"QUOTES_REVISION"):
            service.propose(**data)

    def test_net_review_content_and_transaction_scope(self):
        changed = nets.inputs()
        bind_members(self.db, changed)
        for row, quantity in zip(changed["strategies"], (3, 4), strict=True):
            row["positions"]["sec1"]["actual"] = quantity
        changed["request"]["inputs_sha256"] = digest([changed[k] for k in ("portal", "account", "strategies")])
        with self.assertRaisesRegex(ValueError, "NET_ORIGINS_REQUIRED"):
            service.net_review(self.db, **changed)
        with self.assertRaisesRegex(ValueError, "NET_STRATEGY_POSITIONS"):
            register_net(self.db, changed)
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_net_reviews").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_net_origins").fetchone()[0], 0)
        clean = nets.inputs()
        bind_members(self.db, clean)
        grant = net_originals(self.db, clean)
        reads = iter([grant, dict(grant, allowed=False)])
        with self.assertRaisesRegex(ValueError, "NET_SOURCE_AUTHORITY"):
            service.net_review(self.db, **clean, resolve=lambda *_: next(reads))
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_net_reviews").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_net_origins").fetchone()[0], 0)
        def review(long):
            params = nets.inputs(long=long)
            if self.db.in_transaction:
                bind_members(self.db, params)
            params["request"]["inputs_sha256"] = digest([params[k] for k in ("portal","account","strategies")])
            return register_net(self.db, params)
        self.db.execute("CREATE TEMP TABLE quant_net_reviews (request_id TEXT PRIMARY KEY, "
                        "input_sha256 TEXT, payload TEXT, output_sha256 TEXT)")
        plan = review(6)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM main.quant_net_reviews").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM temp.quant_net_reviews").fetchone()[0], 0)
        self.assertEqual(plan,review(6))
        self.assertFalse(plan["execution_eligible"])
        with self.assertRaisesRegex(ValueError,"NET_REQUEST_CONFLICT"):
            review(5)
        params = nets.inputs()
        params["request"]["request_id"] = "new"
        def submit():
            params["request"]["inputs_sha256"] = digest([params[k] for k in ("portal","account","strategies")])
            return register_net(self.db, params)
        with self.assertRaisesRegex(ValueError, "MISSING_MEMBERSHIP_PIN"):
            submit()
        bind_members(self.db, params)
        pin = params["portal"]["membership_sha256"]
        params["portal"]["membership_sha256"] = digest("other account")
        with self.assertRaisesRegex(ValueError, "PORTFOLIO_REVISION"):
            submit()
        params["portal"]["membership_sha256"] = pin
        self.db.execute("CREATE TEMP TRIGGER drop_member AFTER INSERT ON main.quant_net_reviews "
                        "BEGIN DELETE FROM inv_policy_record WHERE key='pS'; END")
        with self.assertRaisesRegex(ValueError, "MISSING_PORTFOLIO"):
            submit()
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_net_reviews").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.inv_policy_record").fetchone()[0], 2)
        self.db.execute("DROP TRIGGER drop_member")
        self.assertEqual(submit()["status"], "ok")
        self.db.rollback()
        with self.assertRaisesRegex(ValueError,"TRANSACTION"):
            review(6)

    def test_pinned_fiscal_version_cannot_accept_an_annual_stub(self):
        spec = factor_cases.gp_definition(factor_id="JKP153:gp_at",
                               formula_version="SHARADAR_JKP_NATIVE_STRICT4Q_gp_at_V10")
        with self.assertRaisesRegex(ValueError, "four quarters"):
            factors.freeze_factor(spec)
        self.assertEqual(factors.freeze_factor(dict(spec,window=4))["min_inputs"],4)

    def test_paired_with_03_no_card_in_quant_path(self):
        from domains.execution import orders
        for route in ("research","joint","quant"):
            with self.subTest(route):
                packet = service.propose(**bundle({"A":1},route=route,held={"A":60},k=1))["packet"]
                r = packet["request"]
                leg = r["legs"][0]
                ref = leg["judgment_ref"]
                report = dict(strategy_version=1, judgment_id="j-A" if ref else None,
                              judgment_version=1 if ref else None, judgment_ref=ref, report_ref="proof")
                pending = dict(order_id="prior", instrument_id="A", account_id="acct", status="open",
                               side="BUY", remaining=20, available_at=ranks.AT, expires_at=ranks.END)
                snapshot = {k:r[k] for k in ("account_id","strategy_id","mode","currency",
                                             "config_id","position_id","decision_id")}
                snapshot.update(run_id="r1",source_ref="account",account_version=1,policy_id="policy",
                                as_of=ranks.AT,valid_until=ranks.END,holdings={"A":60},sellable={"A":60},
                                available_cash_cents=20000,pending=[pending],
                                active_refs={key:ranks.END for key in (ref,leg["score_ref"]) if key},
                                terms={"A":dict(price_cents=1000,limit_price_cents=1000,fee_cents=0)},
                                reports={"A":report})
                def check():
                    return orders.target_orders(packet,expected=r,snapshot=snapshot,as_of=ranks.AT)
                out = check()
                self.assertEqual(out["intents"][0]["qty"],20)
                self.assertEqual(out["required_cash_cents"],20000)
                self.assertFalse(out["execution_eligible"])
                self.assertEqual(out["intents"][0]["judgment_ref"],ref)
                snapshot["pending"][0]["side"]="SELL"
                with self.assertRaises(ValueError):
                    check()
                snapshot["pending"][0]["side"]="BUY"
                snapshot["active_refs"]={}
                with self.assertRaisesRegex(ValueError,"WITHDRAWN"):
                    check()

    def test_cross_year_seed_and_correction_replay(self):
        days = ["2024-12-27","2024-12-30","2024-12-31","2025-01-02","2025-01-03"]
        spec = factors.freeze_factor(factor_cases.definition(
            name="range", formula="natr", window=3, direction="risk",
            seed_date=days[0], variables={"high":"h","low":"l","close":"c"}))
        rows = [dict(instrument_id="A",date=day,basis="split",source_ref=day,
                     high="11",low="9",close="10",available_at=day+"T21:01:00Z") for day in days]
        rows[-1]["high"]="14"
        def advance(data, end, *, previous=None, revision="d1", axis=None):
            dates = (axis or days)[:end]
            cal = factor_cases.calendar(sessions=dates, observation_date=dates[-1],
                                       available_at="2024-12-26T21:00:00Z")
            scope = dict(instrument_id="A",data_version=revision,definition=spec["sha256"],
                         calendar_version=cal["version"])
            return factors.natr_segment(spec,instrument_id="A",data_version=revision,calendar=cal,
                        observations=data,as_of=dates[-1]+"T21:06:00Z",previous=previous,
                        expected_previous=previous["sha256"] if previous else None,
                        expected_input=digest([scope,cal,data]))
        checkpoint = advance(rows[:3],3)
        self.assertIsNone(checkpoint["natr"])
        next_state = advance(rows[3:],5,previous=checkpoint)
        self.assertEqual(Decimal(next_state["natr"]),30)
        self.assertEqual(next_state["natr"],advance(rows,5)["natr"])
        self.assertFalse(next_state["execution_eligible"])
        with self.assertRaisesRegex(ValueError,"checkpoint"):
            advance(rows[3:],5,previous=checkpoint,revision="d2")
        with self.assertRaisesRegex(ValueError,"checkpoint"):
            advance(rows[3:],5,previous=checkpoint,axis=["2024-12-27","2024-12-28",*days[2:]])
        with self.assertRaisesRegex(ValueError,"missing or repeated"):
            advance(rows[4:],5,previous=checkpoint)
        with self.assertRaisesRegex(ValueError,"digest"):
            advance(rows[3:],5,previous=dict(checkpoint,atr="999"))


def combined_sources(case, use, *, carry=False):
    """Prior 03 closes and independent 01/05 sources. No trade, factor job or live data."""
    from domains.investment import views

    db = case.db
    service.install(db)
    planning = nets.inputs()
    for row in [planning["request"], planning["portal"], planning["account"], *planning["strategies"]]:
        row.update(budgets.SCOPE)
        if "expires_at" in row:
            row.update(published_at=budgets.START, available_at=budgets.START,
                       read_at=budgets.START, expires_at=budgets.END)
    planning["request"].update(decision_at=budgets.DECISION, earliest_execution_at=budgets.LATER)
    if carry:
        planning["account"]["pending"] = [nets.pending(
            order_id="order-L-sec2", side="BUY", account_id="acct1", instrument_id="sec2",
            remaining=2, reserved_cents=2004, available_at=budgets.START, expires_at=budgets.END)]
    bind_members(db, planning)
    raw = net_originals(db, planning)
    books = dict(snapshot_id="book1", available_at=budgets.START, portal=planning["portal"], sources={})
    for sid, record in raw["sources"].items():
        prior = record["prior"]
        event = prior["expected"]
        snap = {k: event[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
        snap.update(prices={leg["instrument_id"]: leg["price"] for leg in event["legs"]},
                    as_of=event["decision_at"], active_refs=[leg["score_ref"] for leg in event["legs"]])
        receipt = targets.receive(db, prior["packet"], expected=event, current=snap, at=event["decision_at"])
        books["sources"][sid] = dict(prior=prior, statement=record["statement"], receipt=receipt)
    if use == "S04-X02":
        views.install(db)
        for item in budgets.fusion()["history"]:
            values = {k: item[k] for k in ("source", "instrument_id", "direction", "horizon", "available_at",
                                           "recorded_at", "expires_at", "evidence")}
            views.register_view(db, item["record_id"], 1, original="outlook", reason="documented reason",
                                uncertainty="one period", **values)
        original = budgets.view_grant(db)
        binding = dict(request=original["request"], input_sha256=digest(original), strategy_id="L")
    else:
        case.risk()
        case.make()
        original = case.grant
        binding = dict(request=case.using["request"], input_sha256=digest(case.using), inputs=case.using,
                       receipt_id=case.ref, snapshot_sha256=original["expected_sha256"])
    host = dict(binding, purpose=use, allowed=True, grant_ref="combined/" + use, book_ref="book1",
                available_at=budgets.START, valid_until=budgets.END, books_sha256=digest(books))
    return host, books, original


def combined_review(db, inputs, **changes):
    host, books, original = inputs
    args = dict(use=host["purpose"], request_id=host["request"]["request_id"], read_at=budgets.DECISION,
                resolve=lambda *_: deepcopy(host), read_books=lambda *_: deepcopy(books),
                resolve_input=lambda *_: deepcopy(original))
    return service.review_strategy_inputs(db, **dict(args, **changes))


class DeliveryTests(unittest.TestCase):
    """Synthetic D09-13 packet and an independently pinned 02 consumer."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        contracts.install(self.db)
        self.db.execute("BEGIN")
        self.at = factor_cases.T
        self.early = factor_cases.BEFORE
        self.later = factor_cases.LATE
        self.end = factor_cases.t(10)
        self.ids = ["A", "B"]
        self.ref = "in-1"
        self.kind = "pool"
        self.using = self.context()
        self.make()

    def context(self):
        times = dict(received_at=self.early, processed_at=self.early)
        return dict(
            scope=factor_cases.scope(self.ids, **times),
            records=[factor_cases.listing(sid, **times) for sid in self.ids],
        )

    def proposal(self):
        self.kind = "proposal"
        self.using = bundle({"A": 1, "B": 2}, k=1)
        self.at = ranks.AT
        self.early, self.end = ranks.SIGNAL, ranks.END
        self.later = ranks.OPEN
        self.ref = "in-2"

    def risk(self):
        self.kind = "risk"
        self.using = budgets.pinned(budgets.model())
        self.at = budgets.DECISION
        self.early, self.end = budgets.START, budgets.END
        self.later = budgets.LATER
        self.ref = "in-3"

    def make(self, *, receiver="02", receive=True, when=None, sent_at=None, change=None, source_edit=None):
        use = self.kind
        transfer = "t-" + self.ref
        stamp = self.early
        fields = {
            "pool": {"price": ("10.00", "per_share", "USD")},
            "proposal": {
                "raw_price_cents": ("1000", "cents_per_share", "USD"),
                "volume": ("1000", "shares", "none"),
            },
            "risk": {"trailing_return": ("0.02", "ratio", "none")},
        }[use]
        values = {k: dict(value=x, unit=u, currency=c) for k, (x, u, c) in fields.items()}
        rows = [
            dict(
                security_id=s,
                values=deepcopy(values),
                batch_ids=["b1"],
                published_at=stamp,
                available_at=stamp,
                ingested_at=stamp,
                processed_at=stamp,
            )
            for s in self.ids
        ]
        rules = dict(
            max_age_seconds=864000,
            fields={
                k: dict(unit=u, currency=c, min="-1", max="10000000") for k, (_, u, c) in fields.items()
            },
        )
        plan = dict(
            snapshot_id="snapshot-8",
            run_id="source-1",
            source_ref="fixture/provider",
            as_of=stamp,
            mode="replay",
            purpose="test-" + use,
            eligibility=dict.fromkeys(self.ids, "eligible"),
            allow_gaps=False,
            rules=rules,
            versions=dict(
                universe_version="s1" if use == "proposal" else "pool-1",
                dataset_commit="d1",
                transform="fixed",
                code_commit="v1",
                config="cfg1",
                rule_version="v1",
            ),
        )
        if change:
            change(plan, rows)
        originals = deepcopy(rows)
        if source_edit:
            source_edit(originals)
        raw = json.dumps(originals, sort_keys=True).encode()
        plan["inputs"] = {
            "b1": dict(
                source_ref="fixture/provider", license_id="l1", sha256=hashlib.sha256(raw).hexdigest()
            )
        }
        plan["records_digest"] = digest(rows)
        licenses = {
            "l1": dict(
                source_ref="fixture/provider",
                receivers=["05", "02", "01"],
                fields=list(rules["fields"]),
                purpose=plan["purpose"],
                valid_from=stamp,
                valid_until=self.end,
            )
        }
        packet = snapshots.build_snapshot(
            rows, plan=plan, sources={"b1": raw}, licenses=licenses, now=sent_at or stamp
        )
        sha = hashlib.sha256(packet.encode()).hexdigest()
        self.grant = dict(
            plan=plan,
            packet=packet,
            sources={"b1": raw},
            licenses=licenses,
            expected_sha256=sha,
            valid_until=self.end,
            purpose="test-" + use,
            projection_sha256=digest([use, self.ref, sha, self.at, self.using]),
        )
        wire = dict(
            transfer_id=transfer,
            sender="05",
            receiver=receiver,
            object_type="DataSnapshot",
            source_ref="sha256:" + sha,
            data=json.loads(packet)["data"],
            schema_version="1.0.0",
            run_id=plan["run_id"],
            as_of=plan["as_of"],
        )
        sent = contracts.handle(self.db, "send", wire, now=sent_at or stamp)
        if receive:
            receipt = dict(
                transfer_id=transfer, receipt_id=self.ref, receiver=receiver, packet=sent["packet"]
            )
            self.assertEqual(
                contracts.handle(self.db, "receive", receipt, now=when or stamp)["status"], "received"
            )

    def read(self, *, read_at=None, resolve=None):
        return service.review_delivery(
            self.db,
            use=self.kind,
            receipt_id=self.ref,
            as_of=self.at,
            read_at=read_at or self.at,
            inputs=self.using,
            resolve=resolve or (lambda *args: self.grant),
        )

    def test_withdrawn_outer_grant_blocks_both_reads(self):
        grant = self.grant
        before = self.db.total_changes
        for change in (dict(revoked=True), dict(revoked_at=self.at), dict(disposition="deny"),
                       dict(status="withdrawn"), dict(licensed=False), dict(eligible=False),
                       dict(valid_from=grant["valid_until"]), dict(withdrawn_at=self.at),
                       dict(revoked=0), dict(licensed=1), dict(unknown_restriction=True)):
            for step in (1, 2):
                seen = []

                def resolve(*args):
                    seen.append(args)
                    return grant if len(seen) < step else grant | change

                with self.subTest(change=change, step=step):
                    with self.assertRaisesRegex(ValueError, "DELIVERY_GRANT"):
                        self.read(resolve=resolve)
                    self.assertEqual(len(seen), step)
        self.assertEqual(self.db.total_changes, before)

    def test_active_terms_pinned_through_readback(self):
        grant = self.grant
        current = grant | dict(licensed=True, revoked=False, status="active", valid_from=self.at)

        def resolve(*args):
            return deepcopy(current)

        self.assertFalse(self.read(resolve=resolve)["execution_eligible"])
        for change in ("status", "licenses"):
            seen = []

            def resolve(*args):
                seen.append(args)
                copy = deepcopy(current)
                if len(seen) == 2:
                    if change == "status":
                        copy["status"] = "approved"
                    else:
                        next(iter(copy["licenses"].values()))["receivers"].append("Portal")
                return copy

            with self.subTest(change=change):
                with self.assertRaisesRegex(ValueError, "DELIVERY_CHANGED"):
                    self.read(resolve=resolve)
                self.assertEqual(len(seen), 2)

    def test_pool_from_paired_snapshot(self):
        before = self.db.total_changes
        proof = self.read()
        self.assertEqual(set(proof["result"]["members"]), set(self.ids))
        self.assertEqual(proof["snapshot_sha256"], self.grant["expected_sha256"])
        self.assertEqual(proof, self.read(read_at=self.later))
        self.assertFalse(proof["execution_eligible"])
        self.assertEqual(before, self.db.total_changes)

    def test_target_and_capacity_share_input(self):
        self.proposal()
        self.make()
        p = self.read()["result"]
        self.assertEqual(p["ranking"]["selected"], ["B"])
        self.assertEqual(p["packet"]["quantities"][0]["target_qty"], 100)
        self.assertFalse(p["packet"]["execution_eligible"])

    def test_optimizer_uses_bound_estimates(self):
        for use in ("S04-X02", "S04-X03"):
            with self.subTest(use=use):
                case = DeliveryTests()
                case.setUp()
                self.addCleanup(case.doCleanups)
                inputs = combined_sources(case, use)
                host, books, original = inputs
                count = case.db.total_changes
                verified = combined_review(case.db, inputs)
                self.assertFalse(verified["execution_eligible"])
                self.assertEqual(verified["prior"]["L"]["positions"], {"sec1": 4})
                self.assertEqual(verified["prior"]["S"]["positions"], {"sec1": 3})
                result = verified["review"]["result"]
                if use == "S04-X02":
                    self.assertEqual(result["after"], {"A": "0.40"})
                else:
                    self.assertEqual(Decimal(result["weights"]["L"]), Decimal("0.5"))
                changed = deepcopy(books)
                changed["sources"]["L"]["prior"]["checks"]["sec1"]["fills"]["quantity"] = 5
                with self.assertRaisesRegex(ValueError, "BOOK_MISMATCH"):
                    combined_review(case.db, (dict(host, books_sha256=digest(changed)), changed, original))
                reads = iter([books, changed])
                with self.assertRaisesRegex(ValueError, "STRATEGY_BOOK_VERSION"):
                    combined_review(case.db, inputs, read_books=lambda *_: next(reads))
                self.assertEqual(case.db.total_changes, count)
        self.risk()
        self.make()
        result = self.read()["result"]
        self.assertEqual(Decimal(result["weights"]["L"]), Decimal("0.5"))
        self.assertFalse(result["execution_eligible"])
        self.using["estimates"]["returns"]["L"] = "0.09"
        self.using = budgets.pinned(self.using)
        with self.assertRaisesRegex(ValueError, "PROJECTION"):
            self.read()

    def test_reject_other_receiver(self):
        self.ref = "wrong"
        self.make(receiver="01")
        with self.assertRaisesRegex(ValueError, "DELIVERY"):
            self.read()

    def test_send_is_not_receipt(self):
        self.ref = "not-delivered"
        self.make(receive=False)
        with self.assertRaisesRegex(ValueError, "EVIDENCE_MISSING"):
            self.read()

    def test_receipt_cannot_predate_send_or_postdate_decision(self):
        for i, (sent, received) in enumerate(((self.at, self.early), (self.early, self.later))):
            self.ref = "clock-" + str(i)
            self.make(sent_at=sent, when=received)
            with self.assertRaisesRegex(ValueError, "TIME"):
                self.read(read_at=self.later)

    def test_no_implicit_grant_or_future_read(self):
        with self.assertRaisesRegex(ValueError, "GRANT"):
            self.read(resolve=lambda *args: None)
        with self.assertRaisesRegex(ValueError, "TIME"):
            self.read(read_at=self.early)
        with self.assertRaisesRegex(ValueError, "GRANT"):
            self.read(read_at=self.end)

    def test_receipt_survives_but_license_does_not(self):
        self.assertTrue(self.read())
        self.grant["licenses"]["l1"]["receivers"].remove("02")
        with self.assertRaisesRegex(ValueError, "license_scope"):
            self.read()
        self.grant["licenses"]["l1"]["receivers"].append("02")
        self.grant["licenses"]["l1"]["valid_until"] = self.later
        with self.assertRaisesRegex(ValueError, "license_expired"):
            self.read(read_at=self.later)

    def test_missing_original_and_packet_changes(self):
        for k, v, reason in (
            ("packet", self.grant["packet"] + " ", "packet_digest"),
            ("sources", {}, "missing:b1"),
            ("sources", {"b1": b"substitute"}, "changed:b1"),
            ("purpose", "unrelated", "PURPOSE"),
        ):
            with self.subTest(field=k), self.assertRaisesRegex(ValueError, reason):
                self.read(resolve=lambda *args: dict(self.grant, **{k: v}))

    def test_identity_and_roster_rechecked(self):
        self.using["scope"]["candidate_ids"].append("C")
        self.ref = "incomplete"
        self.make()
        with self.assertRaisesRegex(ValueError, "POOL"):
            self.read()

    def test_full_coverage_and_version_required(self):
        for i, change in enumerate(
            (
                lambda p, r: p.update(allow_gaps=True),
                lambda p, r: p["versions"].update(universe_version="future"),
                lambda p, r: p["versions"].update(dataset_commit="future"),
                lambda p, r: p.update(mode="historical"),
            )
        ):
            self.ref = "v-" + str(i)
            self.make(change=change)
            with self.subTest(case=i), self.assertRaisesRegex(ValueError, "COVERAGE|VERSION"):
                self.read()


    def check_direct_quote_batches(self):
        def change_price(rows):
            rows[0]["values"]["raw_price_cents"]["value"] = "9900"

        def change_security(rows):
            rows[0]["security_id"] = "not-A"

        def drop_price(rows):
            del rows[0]["values"]["raw_price_cents"]

        def change_units(rows):
            rows[0]["values"]["raw_price_cents"]["unit"] = "adjusted"

        for i, edit in enumerate((change_price, change_security, drop_price, change_units)):
            self.ref = "source-row-" + str(i)
            self.make(source_edit=edit)
            with self.subTest(edit=edit.__name__), self.assertRaisesRegex(ValueError, "QUOTE_ORIGINAL_MISMATCH"):
                self.read()
        self.ref = "source-row-order"
        self.make(source_edit=lambda rows: rows.reverse())
        self.assertFalse(self.read()["execution_eligible"])


        def close(rows, *, field="closeunadj", adjustment="raw", price="10.00"):
            for row in rows:
                del row["values"]["raw_price_cents"]
                row["values"]["closeunadj"] = dict(
                    field=field, adjustment=adjustment, value=price, currency="USD",
                    unit="per_share", observed_at=self.using["quotes"]["observed_at"], actions=[])

        def convert(plan, rows):
            plan["versions"]["transform"] = "raw-close-usd-v1"

        self.ref = "source-close"
        self.make(change=convert, source_edit=close)
        with self.subTest(case="no underlying license"), self.assertRaisesRegex(ValueError, "QUOTE_SOURCE_LICENSE"):
            self.read()
        self.grant["licenses"]["l1"]["fields"].extend(["closeunadj", "actions"])
        self.assertFalse(self.read()["execution_eligible"])
        for i, edit in enumerate((lambda rows: close(rows, field="closeadj", adjustment="full"),
                                  lambda rows: close(rows, adjustment="split"),
                                  lambda rows: close(rows, price="10.00000000000000000000000000001"))):
            self.ref = "source-close-" + str(i)
            self.make(change=convert, source_edit=edit)
            self.grant["licenses"]["l1"]["fields"].extend(["closeunadj", "actions"])
            with self.subTest(case=i), self.assertRaisesRegex(ValueError, "QUOTE_"):
                self.read()

    def test_quotes_cannot_disagree_even_if_independently_repinned(self):
        self.proposal()
        self.check_direct_quote_batches()
        for field in ("price_cents", "volume"):
            self.ref = "in-" + field
            self.using["quotes"]["rows"][0][field] += 1
            self.using["expected"]["quotes_sha256"] = digest(self.using["quotes"])
            self.make()
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "QUOTE_CONTENT"):
                self.read()
            self.using["quotes"]["rows"][0][field] -= 1

    def test_volume_cannot_be_lots_or_fractional(self):
        self.proposal()

        def lots(p, rows):
            p["rules"]["fields"]["volume"]["unit"] = "lots"
            for row in rows:
                row["values"]["volume"]["unit"] = "lots"

        for i, change in enumerate((lots, lambda p, r: r[0]["values"]["volume"].update(value="1000.5"))):
            self.ref = "vtype-" + str(i)
            self.make(change=change)
            with self.subTest(case=i), self.assertRaisesRegex(ValueError, "SEMANTICS|QUOTE"):
                self.read()

    def test_no_projection_reuse_for_another_account(self):
        self.proposal()
        self.make()
        self.using["inputs"]["plan"]["account_id"] = "different"
        with self.assertRaisesRegex(ValueError, "PROJECTION"):
            self.read()

    def test_recheck_revocation_before_return(self):
        calls = []

        def resolve(*args):
            calls.append(args)
            return self.grant if len(calls) == 1 else None

        with self.assertRaisesRegex(ValueError, "GRANT"):
            self.read(resolve=resolve)
        self.assertEqual(len(calls), 2)

    def test_no_temporary_inbox_shadow(self):
        self.db.execute("CREATE TEMP TABLE control_contracts AS SELECT * FROM main.control_contracts")
        with self.assertRaisesRegex(ValueError, "REGISTER"):
            self.read()

    def test_receipt_must_still_exist_after_rollback(self):
        self.db.rollback()
        self.db.execute("BEGIN")
        with self.assertRaisesRegex(ValueError, "EVIDENCE_MISSING"):
            self.read()

    def test_no_postdecision_revision(self):
        self.using["records"].append(
            dict(
                self.using["records"][0],
                version="v2",
                symbol="NEW",
                available_at=self.later,
                received_at=self.later,
                processed_at=self.later,
            )
        )
        self.ref = "revision"
        self.make()
        self.assertEqual(self.read(read_at=self.later)["result"]["members"]["A"]["symbol"], "SA")

    def test_excluded_members_require_matching_history(self):
        def drop(p, rows):
            p["eligibility"]["B"] = "ineligible"
            rows.pop()

        self.ref = "excluded"
        self.make(change=drop)
        with self.assertRaisesRegex(ValueError, "POOL_COVERAGE"):
            self.read()
        self.ref = "excluded-confirmed"
        self.using["records"][1]["listing_status"] = "not_yet_listed"
        self.make(change=drop)
        result = self.read()["result"]
        self.assertEqual(list(result["members"]), ["A"])
        self.assertEqual(result["excluded"][0]["security_id"], "B")

    def test_old_packet_current_license_does_not_repair_late_original_permission(self):
        self.grant["licenses"]["l1"]["valid_from"] = self.at
        with self.assertRaisesRegex(ValueError, "LICENSE_TIME"):
            self.read()

    def test_raw_packet_and_inbox_can_disagree(self):
        old = self.ref
        self.ref = "other"
        self.make(change=lambda p, r: r[0]["values"]["price"].update(value="20.00"))
        self.ref = old
        self.grant["projection_sha256"] = digest(
            [self.kind, old, self.grant["expected_sha256"], self.at, self.using]
        )
        with self.assertRaisesRegex(ValueError, "UNPAIRED_DELIVERY"):
            self.read()

    def test_quote_age_checked_at_decision(self):
        self.proposal()
        self.make(change=lambda p, r: p["rules"].update(max_age_seconds=60))
        with self.assertRaisesRegex(ValueError, "STALE_DELIVERY"):
            self.read()

    def test_price_observation_cannot_follow_publication(self):
        self.proposal()
        self.make(change=lambda p, r: p.update(as_of=self.at), when=self.at, sent_at=self.at)
        self.using["quotes"]["observed_at"] = self.at
        self.using["expected"]["quotes_sha256"] = digest(self.using["quotes"])
        self.grant["projection_sha256"] = digest(
            [self.kind, self.ref, self.grant["expected_sha256"], self.at, self.using]
        )
        with self.assertRaisesRegex(ValueError, "QUOTE_INPUT_TIME"):
            self.read()

    def test_risk_estimate_requires_correct_reference(self):
        self.risk()
        self.make(change=lambda p, r: p.update(snapshot_id="another"))
        with self.assertRaisesRegex(ValueError, "RISK_INPUT"):
            self.read()

    def test_cannot_derive_estimate_before_receipt(self):
        self.risk()
        self.make(when=self.at)
        with self.assertRaisesRegex(ValueError, "RISK_INPUT_TIME"):
            self.read()

    def test_reject_wrong_horizon_even_when_bound(self):
        self.risk()
        self.using["estimates"]["risk_horizon"] = "1d"
        self.using = budgets.pinned(self.using)
        self.make()
        with self.assertRaisesRegex(ValueError, "HORIZON"):
            self.read()

    def test_capacity_uses_bound_volume(self):
        self.proposal()
        self.using["quotes"]["rows"][1]["volume"] = 5
        self.using["expected"]["quotes_sha256"] = digest(self.using["quotes"])
        self.make(change=lambda p, r: r[1]["values"]["volume"].update(value="5"))
        result = self.read()["result"]
        self.assertIn("CAPACITY_LIMIT:B", result["allocation"]["issues"])
        self.assertIsNone(result["packet"])

    def test_foreign_volume_rejected(self):
        self.proposal()
        self.using["quotes"]["rows"][1]["instrument_id"] = "C"
        self.using["expected"]["quotes_sha256"] = digest(self.using["quotes"])
        self.make()
        with self.assertRaisesRegex(ValueError, "QUOTE_COVERAGE"):
            self.read()

    def test_wrong_request_hash_rejected(self):
        for record in ("send", "receive"):
            self.db.execute("SAVEPOINT fault")
            self.db.execute(
                "UPDATE control_contracts SET request_sha256=? WHERE kind=?", ("0" * 64, record)
            )
            with self.subTest(record=record), self.assertRaisesRegex(ValueError, "UNPAIRED"):
                self.read()
            self.db.execute("ROLLBACK TO fault")
            self.db.execute("RELEASE fault")
        self.assertTrue(self.read())

    def test_untrusted_extra_field_rejected(self):
        self.proposal()

        def leak(p, rows):
            p["rules"]["fields"]["future"] = dict(min="0", max="1", unit="ratio", currency="none")
            for r in rows:
                r["values"]["future"] = dict(value="1", unit="ratio", currency="none")

        self.make(change=leak)
        with self.assertRaisesRegex(ValueError, "QUOTE_SEMANTICS"):
            self.read()

    def test_same_result_if_host_uses_default_row_factory(self):
        want = self.read()
        self.db.row_factory = None
        self.assertEqual(self.read(), want)
        self.assertIsNone(self.db.row_factory)

    def test_reject_missing_transaction(self):
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "TRANSACTION_REQUIRED"):
            self.read()


def register_score(db, computed, record, permit):
    """Two independent inputs: archived decoded rows and a host-pinned registry receipt."""
    import test_control_batch_registry as fixture

    registry = fixture.registry
    registry.install(db)
    batch, details = computed["batch"], computed["details"]
    day, at = batch["observation_date"], batch["as_of"]
    recipe = batch["definition"]
    lane = ("test" if recipe["formula"]=="roc" else "other") + day[-2:]
    key = f"{day[:7]}-{lane}-mvp"
    csv = (fixture.HEADERS + f"{key},{key[:-4]},{day[:7]},{lane},daily,{day},{day},1,1,1,"
           f"price,TRIAL,{recipe['factor_id']},raw,{recipe['formula_version']}\n").encode("utf-8-sig")
    plan = registry.read_plan(csv, task_table_sha256=fixture.digest(csv), batch_id=key)
    sample = fixture.BatchRegistryTests()
    sample.plan = plan
    payload = sample.keyed(stamp=at)
    evidence = payload["evidence"]
    evidence.update(run_id=batch["run_id"], expected_rows=[], result_rows=[])
    for sid, detail in details.items():
        index = dict(plan["components"][0], security_id=sid, observation_date=day, cutoff_utc=at)
        evidence["expected_rows"].append(index)
        evidence["result_rows"].append(dict(index, raw_value=detail["raw_value"], state="FINITE",
                                             available_utc=at, provenance_id=detail["evidence_ref"]))
    receipt = registry.handle(db, "register", fixture.freeze(payload), now=at)
    assert receipt["status"] == "registered" and receipt["coverage"]["status"] == "complete_for_manifest"
    record.setdefault("registry", {})[batch["batch_id"]] = dict(payload=payload, details=details)
    permit.update(component="raw", registry_sha256=digest(receipt))


class ScoredWindowTests(unittest.TestCase):
    """Read-only two-cutoff replay. None of the test grants are production permissions."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        contracts.install(self.db)
        targets.install(self.db)
        self.db.execute("BEGIN")
        self.slots, self.records, self.rights, self.deliveries = [], {}, {}, {}
        self.now = factor_cases.t(14)
        self.add_period(6, [101, 102, 103, 104])
        self.add_period(13, [108, 106, 104, 102])
        self.scope = dict(account_id="acct", portfolio_id="book", strategy_id="long",
                          mode="trial", currency="USD", route="quant")
        self.frozen = digest([self.scope, self.slots])

    def plan(self):
        return self.records["r13"]["proposal"]["inputs"]["plan"]

    def add_period(self, day, values, *, side=None, originals=None):
        t = factor_cases.t
        key, period, ref, at = "r" + str(day), "p" + str(day), "px" + str(day), t(day)
        if side:
            key, ref = side + str(day), side + ref
        originals = originals or [factor_cases.calculate([factor_cases.price(k, value, day)
                                  for k,value in zip(factor_cases.IDS, values, strict=True)], day=day)]
        batch = originals[0]["batch"]
        manifests = {b["batch_id"]:dict(batch=b, expected_sha256=b["sha256"], period_id=period,
                     published_at=at, received_at=at, excluded_symbols={}) for b in (x["batch"] for x in originals)}
        scores = [factors.score_manifest(**m) for m in manifests.values()]
        args = factor_inputs(factor_cases.batch())
        calendar = json.dumps(args["market"]["calendar"])
        args["market"]["calendar"] = json.loads(
            calendar.replace(t(6)[:10], at[:10]).replace(t(7)[:10], t(day + 1)[:10])
        )
        args["plan"].update(run_id=key, period_id=period, as_of=at, valid_until=batch["valid_until"],
                            market_sha256=digest(args["market"]), factors=[ranks.factor(s, "1" if len(scores)==1 else "0.5") for s in scores])
        if side:
            args["plan"]["fusion"] = "percentile"
        args.update(held_ids=[], batches=scores)
        data = bundle(dict.fromkeys(factor_cases.IDS, 1))
        data["inputs"] = args
        data["snapshot"].update(as_of=at, available_at=at, valid_until=batch["valid_until"],
                                snapshot_id="s" + str(day))
        data["quotes"].update(observed_at=at, available_at=at, valid_until=batch["valid_until"])
        data["policy"].update(available_at=factor_cases.BEFORE, valid_until=batch["valid_until"])
        data["expected"].update(as_of=at, run_id=key, snapshot_id=data["snapshot"]["snapshot_id"],
                                ranking_sha256=digest(ranking.rank_candidates(**args)))
        for part in ("snapshot", "quotes", "policy"):
            data["expected"][part + "_sha256"] = digest(data[part])
        provider = DeliveryTests()
        provider.db, provider.kind, provider.ref = self.db, "proposal", ref
        provider.ids, provider.using = list(factor_cases.IDS), data
        provider.at = provider.early = at
        provider.end = t(22)
        provider.make(change=lambda p, rows: p["versions"].update(universe_version="pool-1"))
        self.deliveries[ref] = provider.grant
        packet = service.propose(**data)["packet"]
        request = packet["request"]
        current = {k: request[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
        current.update(as_of=at, prices={leg["instrument_id"]: "10.00" for leg in request["legs"]},
                       active_refs=[leg["score_ref"] for leg in request["legs"]])
        receipt = targets.receive(self.db, packet, expected=request, current=current, at=at)
        self.slots.append(dict(decision_id=key, period_id=period, decision_at=at,
                               checkpoint=t(day, "21:07:00"), request_sha256=digest(request)))
        self.records[key] = dict(proposal=data, packet=packet, delivery_id=ref, receipt=receipt,
                                 manifests=manifests, references={})
        licenses = {}
        for computed in originals:
            b = computed["batch"]
            license_row = dict(batch_sha256=b["sha256"], valid_from=at,
                               valid_until=b["valid_until"], withdrawn_at=None)
            register_score(self.db, computed, self.records[key], license_row)
            licenses[b["batch_id"]] = license_row
        self.rights[key] = dict(record_sha256=digest(self.records[key]), purpose="target_review",
                                read_until=t(22), scores=licenses)

    def comparison(self, *, second=None, combined=None):
        fc = factor_cases
        first = fc.calculate([fc.price(k, v) for k,v in zip(fc.IDS, (101,102,103,104))])
        other = second or fc.calculate([fc.fiscal(k, v) for k,v in zip(fc.IDS, (30,40,20,10))],
                                      spec=fc.gp_definition(), cal=fc.calendar(sessions=[]), batch_id="gp-6")
        schedules = {}
        for side, batches in (("first", [first]), ("second", [other]), ("combined", combined or [first,other])):
            self.add_period(6, None, side=side, originals=batches)
            schedules[side] = [self.slots.pop()]
        weights = dict(first="0.5", second="0.5")
        rule = dict(horizon="1d", weights=digest(weights), costs="unchanged", fusion="percentile",
                    universe_rule="roster", currency="USD")
        definitions = dict(first=digest(first["batch"]["definition"]), second=digest(other["batch"]["definition"]))
        return dict(scope=self.scope, schedules=schedules, definitions=definitions, weights=weights,
                    rules={s:dict(rule) for s in schedules}, approved_common=[fc.T])

    def compare_sources(self, design, **overrides):
        pin = digest(design)
        grant = dict(design_sha256=pin, purpose="target_comparison", read_until=factor_cases.t(22))
        args = dict(design=design, expected_sha256=pin, read_at=self.now, read=self.records.get,
                    resolve=lambda key, when: self.rights.get(key),
                    resolve_delivery=lambda use, key, at, now: self.deliveries.get(key),
                    resolve_comparison=lambda key, when: grant)
        return service.review_factor_comparison(self.db, **dict(args, **overrides))

    def check_comparison(self):
        design = self.comparison()
        writes = self.db.total_changes
        result = self.compare_sources(design)
        self.assertEqual(result["excluded"], [])
        row, = result["common"]
        self.assertEqual(row["first"], {"D":50, "C":50})
        self.assertEqual(row["second"], {"B":50, "A":50})
        self.assertEqual([r["formula"] for r in row["proof"]["reuse"]["results"]], ["roc","gp_at"])
        self.assertEqual(result["effect"], "not_evaluated")
        self.assertFalse(result["execution_eligible"] or result["business_adopted"])
        empty = self.compare_sources(dict(design, approved_common=[]))
        self.assertEqual((empty["common"], empty["effect"], empty["excluded"][0]["reason"]),
                         ([], "not_comparable", "unapproved"))
        for change, reason in ((dict(definitions=dict.fromkeys(("first","second"),"same")), "DUPLICATE_DEFINITION"),
                               (dict(schedules=dict.fromkeys(design["schedules"],design["schedules"]["first"])),
                                "REUSED_DECISION")):
            with self.assertRaisesRegex(ValueError, reason):
                self.compare_sources(dict(design, **change))
        bad = deepcopy(design)
        bad["rules"]["second"]["costs"] = "changed"
        with self.assertRaisesRegex(ValueError, "INCOMPARABLE_RULES"):
            self.compare_sources(bad)
        with self.assertRaisesRegex(ValueError, "COMPARISON_GRANT"):
            self.compare_sources(bad, expected_sha256=digest(design))
        reversed_roles = dict(design, definitions=dict(zip(("second","first"), design["definitions"].values())))
        self.assertEqual(self.compare_sources(reversed_roles)["excluded"][0]["reason"], "FACTOR_DEFINITION")
        self.rights["second6"]["scores"]["gp-6"]["withdrawn_at"] = factor_cases.T
        lost = self.compare_sources(design)
        self.assertEqual(lost["common"], [])
        self.assertIn("WITHDRAWN", lost["gaps"]["second"][0]["reason"])
        self.assertEqual(self.db.total_changes, writes)

    def audit(self, **overrides):
        args = dict(schedule=self.slots, scope=self.scope, expected_sha256=self.frozen, read_at=self.now,
                    read=self.records.get, resolve=lambda key, when: self.rights.get(key),
                    resolve_delivery=lambda use, key, at, now: self.deliveries.get(key))
        return service.review_scored_window(self.db, **dict(args, **overrides))

    def gap(self, reason, **kw):
        result = self.audit(**kw)
        self.assertEqual((result["covered"], result["required"], result["execution_eligible"]), (1, 2, False))
        ok, missed = result["periods"]
        self.assertEqual((ok["decision_id"], missed["decision_id"]), ("r6", "r13"))
        self.assertEqual(missed["status"], "gap")
        self.assertNotIn("target", missed)
        self.assertIn(reason, missed["reason"])

    def pin_second(self):
        self.rights["r13"]["record_sha256"] = digest(self.records["r13"])

    def test_both_periods_independent_oracle_and_no_side_effects(self):
        writes = self.db.total_changes
        result = self.audit()
        self.assertEqual(result, self.audit())
        self.assertEqual(self.db.total_changes, writes)
        self.assertEqual((result["required"], result["covered"]), (2, 2))
        self.assertIs(result["execution_eligible"], False)
        for row, selected, day in zip(result["periods"], [["D", "C"], ["A", "B"]], [6, 13], strict=True):
            self.assertEqual(row["proof"]["selected"], selected)
            packet = row["target"]
            self.assertEqual(packet["cash_after_rounding"], "0.00")
            self.assertEqual({r["instrument_id"]: r["target_qty"] for r in packet["quantities"]},
                             dict.fromkeys(selected, 50))
            proof = row["proof"]
            self.assertEqual(proof["position_id"], "s" + str(day))
            batch = proof["scores"]["b-" + str(day)]
            self.assertEqual(batch["disposition"], "not_established")
            self.assertEqual(set(batch["label_gaps"]), set(factor_cases.IDS))
            self.assertEqual(proof["target_sha256"], packet["sha256"])
            self.assertFalse(packet["execution_eligible"])

        for key, row in zip(("r6", "r13"), result["periods"], strict=True):
            name = next(iter(self.records[key]["manifests"]))
            binding = row["proof"]["scores"][name]["registration"]
            self.assertEqual(binding["matched_keys"], 4)
            self.assertEqual(binding["receipt_sha256"], self.rights[key]["scores"][name]["registry_sha256"])
            self.assertFalse(binding["business_adopted"] or binding["full_scope_accepted"])

        self.check_comparison()

    def test_read_only_frozen_window(self):
        self.db.execute("PRAGMA query_only = ON")
        self.assertEqual(self.audit()["covered"], 2)

    def test_absent_period_is_counted(self):
        self.records.pop("r13")
        self.gap("MISSING_PERIOD")

    def test_no_last_period_carry(self):
        self.records["r13"] = self.records["r6"]
        self.pin_second()
        self.gap("WRONG_PERIOD")

    def test_no_silent_truncation(self):
        with self.assertRaisesRegex(ValueError, "WINDOW_REVISION"):
            self.audit(schedule=self.slots[:1])

    def test_duplicate_period_id(self):
        self.slots[1]["period_id"] = self.slots[0]["period_id"]
        with self.assertRaisesRegex(ValueError, "DUPLICATE_PERIOD"):
            self.audit(expected_sha256=digest([self.scope, self.slots]))

    def test_check_cannot_predate_decision(self):
        self.slots[1]["checkpoint"] = factor_cases.t(12)
        with self.assertRaisesRegex(ValueError, "WINDOW_TIME"):
            self.audit(expected_sha256=digest([self.scope, self.slots]))

    def test_no_future_check(self):
        with self.assertRaisesRegex(ValueError, "WINDOW_TIME"):
            self.audit(read_at=factor_cases.t(13))

    def test_other_account(self):
        self.plan()["account_id"] = "other"
        self.pin_second()
        self.gap("WINDOW_SCOPE")

    def test_active_record_required(self):
        self.rights.pop("r13")
        self.gap("SCORE_GRANT")

    def test_grant_must_bind_content(self):
        self.records["r13"]["proposal"]["policy"]["budget_cents"] -= 1
        self.gap("PERIOD_REVISION")

    def test_score_use_is_specific(self):
        self.rights["r13"]["purpose"] = "RETURN_LABELS"
        self.gap("SCORE_GRANT")

    def test_read_permission_must_still_apply(self):
        self.rights["r13"]["read_until"] = self.now
        self.gap("SCORE_GRANT")

    def test_withdrawal_at_checkpoint_disqualifies(self):
        self.rights["r13"]["scores"]["b-13"]["withdrawn_at"] = self.slots[1]["checkpoint"]
        self.gap("SCORE_WITHDRAWN_OR_EXPIRED")

    def test_later_withdrawal_preserves_prior_review_only(self):
        self.rights["r6"]["scores"]["b-6"]["withdrawn_at"] = factor_cases.t(7)
        result = self.audit()
        self.assertEqual(result["covered"], 2)
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(result["periods"][0]["proof"]["scores"]["b-6"]["withdrawn_at"], factor_cases.t(7))

    def test_score_permit_not_yet_valid(self):
        self.rights["r13"]["scores"]["b-13"]["valid_from"] = self.slots[1]["checkpoint"]
        self.gap("SCORE_WITHDRAWN_OR_EXPIRED")

    def test_score_permit_expired(self):
        self.rights["r13"]["scores"]["b-13"]["valid_until"] = self.slots[1]["checkpoint"]
        self.gap("SCORE_WITHDRAWN_OR_EXPIRED")

    def test_changed_grant_during_read(self):
        calls = []
        def resolve(key, when):
            if key == "r13":
                calls.append(when)
                if len(calls) > 1:
                    self.rights[key]["scores"]["b-13"]["withdrawn_at"] = self.slots[1]["checkpoint"]
            return self.rights[key]
        self.gap("SCORE_GRANT_CHANGED", resolve=resolve)

    def test_unapproved_batch(self):
        self.rights["r13"]["scores"]["b-13"]["batch_sha256"] = "0" * 64
        self.gap("SCORE_REVISION")

    def test_manifest_period_mismatch(self):
        self.records["r13"]["manifests"]["b-13"]["period_id"] = "p6"
        self.pin_second()
        self.gap("SCORE_SOURCE_CONFLICT")

    def test_original_batch_required(self):
        snapshot = self.records["r13"]["registry"]["b-13"]
        before = deepcopy(snapshot)
        snapshot["details"]["A"]["raw_value"] = "99"
        self.pin_second()
        self.gap("SCORE_DETAILS_CONFLICT")
        snapshot.update(deepcopy(before))
        self.pin_second()
        permit = self.rights["r13"]["scores"]["b-13"]
        permit["component"] = "unrelated"
        self.gap("BATCH_KEY_COVERAGE")
        permit["component"] = "raw"
        permit["registry_sha256"] = "0" * 64
        self.gap("BATCH_REGISTRATION_CHANGED")
        self.records["r13"]["manifests"].clear()
        self.pin_second()
        self.gap("SCORE_COVERAGE")

    def test_data_delivery_revoked(self):
        self.deliveries["px13"]["licenses"]["l1"]["receivers"] = ["05"]
        self.gap("license_scope")

    def test_must_read_receipt_from_register(self):
        self.db.execute("DELETE FROM quant_targets WHERE intent_key=?",
                        (self.records["r13"]["packet"]["intent_key"],))
        self.gap("MISSING_TARGET_RECEIPT")

    def test_other_receipt_not_accepted(self):
        self.records["r13"]["receipt"] = self.records["r6"]["receipt"]
        self.pin_second()
        self.gap("TARGET_RECEIPT_CONFLICT")

    def test_cash_changed(self):
        self.records["r13"]["packet"]["cash_after_rounding"] = "1.00"
        self.pin_second()
        self.gap("TARGET_MISMATCH")

    def test_wrong_period_research_references(self):
        self.records["r13"]["references"] = {"A": "unrelated"}
        self.pin_second()
        self.gap("UNEXPECTED_RESEARCH")

    def test_missing_first_still_reads_second(self):
        def read(key):
            if key == "r6":
                raise OSError("source unavailable")
            return self.records[key]
        result = self.audit(read=read)
        self.assertEqual([x["status"] for x in result["periods"]], ["gap", "verified_contract"])
        self.assertEqual(result["periods"][1]["decision_id"], "r13")

    def test_caller_snapshot_required(self):
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "TRANSACTION_REQUIRED"):
            self.audit()

    def test_outdated_proposal_cannot_hide_wrong_volume(self):
        self.records["r13"]["proposal"]["quotes"]["rows"][0]["volume"] += 1
        self.pin_second()
        self.gap("DELIVERY_PROJECTION")

    def test_old_receipt_hash_is_not_enough(self):
        self.db.execute("UPDATE main.quant_targets SET body_sha256=? WHERE intent_key=?",
                        ("a" * 64, self.records["r13"]["packet"]["intent_key"]))
        self.gap("TARGET_RECEIPT_CONFLICT")

    def test_unrelated_temporary_table_cannot_supply_receipt(self):
        self.db.execute("SAVEPOINT before_shadow")
        self.db.execute("CREATE TEMP TABLE control_batch_registry AS SELECT * FROM main.control_batch_registry")
        self.db.execute("DELETE FROM main.control_batch_registry WHERE batch_id='2025-01-test13-mvp'")
        self.gap("MISSING_BATCH_REGISTRATION")
        self.db.execute("ROLLBACK TO before_shadow")
        self.db.execute("CREATE TEMP TABLE quant_targets AS SELECT * FROM main.quant_targets")
        self.db.execute("DELETE FROM main.quant_targets WHERE intent_key=?",
                        (self.records["r13"]["packet"]["intent_key"],))
        self.gap("MISSING_TARGET_RECEIPT")

        self.db.execute("ROLLBACK TO before_shadow")
        self.db.execute("RELEASE before_shadow")

        def changed(key):
            if key == "r13":
                self.db.execute("DELETE FROM main.control_batch_registry WHERE id=1")
            return self.records[key]

        changed_result = self.audit(read=changed)
        self.assertEqual(changed_result["covered"], 1)
        self.assertEqual(changed_result["periods"][0]["reason"], "MISSING_BATCH_REGISTRATION")
        self.assertNotIn("target", changed_result["periods"][0])
        self.assertNotIn("proof", changed_result["periods"][0])

    def test_schedule_changed_while_reading(self):
        def read(key):
            self.slots[0]["period_id"] = "edited"
            return self.records[key]
        with self.assertRaisesRegex(ValueError, "WINDOW_REVISION"):
            self.audit(read=read)

    def test_coverage_and_score_exclusions_are_preserved(self):
        for p in self.audit()["periods"]:
            row = self.records[p["decision_id"]]
            rank = ranking.rank_candidates(**row["proposal"]["inputs"])
            for k in ("coverage", "excluded", "missing", "universe_sha256"):
                self.assertEqual(p["proof"][k], rank[k])
            self.assertEqual(p["proof"]["versions"]["dataset_commit"], "d1")

    def test_malformed_grant_cannot_abort_subsequent_reads(self):
        self.rights["r6"]["scores"]["b-6"]["withdrawn_at"] = {}
        self.assertEqual([p["status"] for p in self.audit()["periods"]], ["gap", "verified_contract"])

    def test_changed_original_score_rejected_even_with_pinned_wire(self):
        self.records["r13"]["manifests"]["b-13"]["batch"]["rows"][0]["score"] = "97.000000"
        self.pin_second()
        result = self.audit()
        self.assertEqual([p["status"] for p in result["periods"]], ["verified_contract", "gap"])

    def test_changed_frozen_request(self):
        self.slots[1]["request_sha256"] = "0" * 64
        self.gap("REVISED_PLAN", expected_sha256=digest([self.scope, self.slots]))

    def test_no_expired_target_on_delayed_receipt(self):
        self.slots[0]["checkpoint"] = factor_cases.t(10)
        out = self.audit(expected_sha256=digest([self.scope, self.slots]))
        self.assertEqual(out["periods"][0]["reason"], "SCORE_WITHDRAWN_OR_EXPIRED")
        self.assertEqual(out["covered"], 1)

    def test_no_scope_substitution(self):
        with self.assertRaisesRegex(ValueError, "WINDOW_REVISION"):
            self.audit(scope=dict(self.scope, portfolio_id="foreign"))

    def test_no_leak_from_future_revocation(self):
        self.rights["r6"]["scores"]["b-6"]["withdrawn_at"] = factor_cases.t(16)
        p = self.audit()["periods"][0]
        self.assertEqual(p["status"], "verified_contract")
        self.assertIsNone(p["proof"]["scores"]["b-6"]["withdrawn_at"])


class JointWindowTests(unittest.TestCase):
    """Original paired cards must belong to the same planning context as each target."""

    def setUp(self):
        import test_acceptance_mixed as mix

        self.mix = mix
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("BEGIN")
        mix.investment.install(self.db)
        service.install(self.db)
        self.refs, self.host = mix.research(self.db)
        self.raw = mix.net.score_source()
        self.at, self.check = mix.DECISION, "2025-03-10T13:00:30Z"

    def review(self, mode, *, checkpoint=None, host=None, wrong_run=False):
        mix = self.mix
        scores = factors.score_manifest(**self.raw)
        data = mix.net.proposal("L", scores, False)
        inputs = data["inputs"]
        plan = inputs["plan"]
        for item in (data["snapshot"], data["expected"], plan):
            item["mode"] = mode
        if wrong_run:
            plan["run_id"] = data["expected"]["run_id"] = "another-run"
        plan["route"] = "joint"
        inputs["research"] = service.research_snapshot(
            self.db, portfolio_id=plan["portfolio_id"], references=self.refs, as_of=self.at,
            read_at=self.at, source_ref="isolated-research", **self.host)
        data["expected"]["snapshot_sha256"] = digest(data["snapshot"])
        rerank(data)
        packet = service.propose(**data)["packet"]
        req = packet["request"]
        state = {k: req[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")}
        active = [leg[k] for leg in req["legs"] for k in ("score_ref", "judgment_ref")]
        state.update(as_of=self.at, prices={mix.A: "10.00", mix.B: "10.00"}, active_refs=active)
        receipt = targets.receive(self.db, packet, expected=req, current=state, at=self.at)
        fx = DeliveryTests()
        fx.db, fx.kind, fx.using = self.db, "proposal", data
        fx.at = fx.early = self.at
        fx.end, fx.ref, fx.ids = mix.END, "joint-market", [mix.A, mix.B]
        fx.make(change=lambda p, rows: p["versions"].update(universe_version="pool-1"))
        scope = {k: plan[k] for k in ("account_id", "portfolio_id", "strategy_id", "mode", "currency", "route")}
        slots = [dict(decision_id=plan["run_id"], decision_at=self.at, request_sha256=digest(req),
                      period_id=plan["period_id"], checkpoint=checkpoint or self.check)]
        record = dict(proposal=data, packet=packet, receipt=receipt, references=self.refs,
                      delivery_id=fx.ref, manifests={"b1": self.raw})
        permit = dict(batch_sha256=self.raw["expected_sha256"], valid_from=self.raw["received_at"],
                      valid_until=mix.END, withdrawn_at=None)
        register_score(self.db, mix.net.score_source(with_details=True), record, permit)
        grant = dict(record_sha256=digest(record), purpose="target_review", read_until=mix.END,
                     scores={"b1": permit})
        writes = self.db.total_changes
        result = service.review_scored_window(
            self.db, schedule=slots, scope=scope, expected_sha256=digest([scope, slots]),
            read_at="2025-03-10T13:01:00Z", read=lambda key: record, resolve=lambda *args: grant,
            resolve_delivery=lambda *args: fx.grant, research_host=host or self.host)
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(writes, self.db.total_changes)
        self.assertEqual(result["required"], 1)
        return result["periods"][0]

    def test_joint_original_cards_match(self):
        row = self.review("actual_planning")
        self.assertEqual(row["status"], "verified_contract")
        self.assertEqual(row["proof"]["selected"], [self.mix.B, self.mix.A])
        self.assertEqual(row["target"]["cash_after_rounding"], "20.00")
        self.assertEqual({q["instrument_id"]: (q["old_qty"], q["target_qty"])
                          for q in row["target"]["quantities"]}, {self.mix.A: (4, 6), self.mix.B: (0, 2)})

    def test_planning_cards_excluded_from_trial(self):
        row = self.review("trial")
        self.assertEqual(row["status"], "gap")
        self.assertEqual(row["reason"], "RESEARCH_TERMS_SCOPE")
        self.assertNotIn("target", row)

    def test_planning_cards_excluded_from_paper_context(self):
        row = self.review("paper_simulation")
        self.assertEqual(row["status"], "gap")
        self.assertEqual(row["reason"], "RESEARCH_TERMS_SCOPE")
        self.assertNotIn("proof", row)

    def test_other_run_cannot_use_cards(self):
        self.assertEqual(self.review("actual_planning", wrong_run=True)["reason"], "RESEARCH_RUN_CONFLICT")

    def test_missing_terms(self):
        host = dict(self.host, review_terms=lambda *args: None)
        self.assertEqual(self.review("actual_planning", host=host)["status"], "gap")

    def test_missing_original(self):
        host = dict(self.host, resolve=lambda key: None)
        self.assertEqual(self.review("actual_planning", host=host)["status"], "gap")

    def test_withdrawal_at_checkpoint(self):
        self.mix.judgment.withdraw(self.db, "card-" + self.mix.B, previous_version=1,
            reason="isolated test", published_at=self.check, received_at=self.check, effective_at=self.check)
        self.assertEqual(self.review("actual_planning")["reason"], "RECHECK_RESEARCH")
        self.assertEqual(self.review("actual_planning", checkpoint=self.at)["status"], "verified_contract")
