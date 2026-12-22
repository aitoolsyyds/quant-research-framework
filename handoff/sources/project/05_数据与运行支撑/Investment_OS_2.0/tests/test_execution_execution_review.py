"""Manual verification of period records. No simulated session, external account or order."""
import unittest

from domains.control.contracts import digest
from domains.execution import execution_review as review, fills, ledger
import test_execution_ledger as book

at = book.at


def cut(minute):
    start = book.opening()
    entries = [book.order(),book.fill()] if minute else []
    snapshot = book.cut(start,entries,minute)
    if minute:
        statement = dict(book.statement(), **book.proof("statement",minute+1), as_of=at(minute))
        marks = [dict(book.quote(), **book.proof("mark",minute), as_of=at(minute))]
    else:
        statement = dict(book.proof("start",1),as_of=at(0),positions={},cash_cents=100000,fees_cents=0,
                         frozen_cents=0,unsettled_cents=0,nav_cents=100000,open_orders={},fills={})
        marks = []
    return ledger.reconcile(start,entries,snapshot=snapshot,authority=statement,marks=marks,
        checked_at=at(minute+2),trusted=dict(history_digest=digest([start,entries]),
        authority_digest=digest(statement),marks_digest=digest(marks)))


def cost_input():
    scope = dict(account_id="account1",mode="paper_simulation",config_id="config1",
                 currency="USD",fee_ref="fees:1")
    fill = dict(scope, instrument_id=book.A,side="BUY",fill_id="f1",qty=4,price_cents=1000,
                fee_cents=100,price_basis="raw",occurred_at=at(2),available_at=at(3),source_ref="receipt:2")
    policy = dict(scope,source_ref="rates",version=1,effective_at=at(0),valid_until=at(40),
                  available_at=at(0),rounding="half_up_per_fill",minimum_fee_cents=100,
                  commission_bps=0,buy_tax_bps=0,sell_tax_bps=0)
    reference = dict(instrument_id=book.A,currency="USD",price_basis="raw",price_cents=995,
                     embedded_spread_cents=12,observed_at=at(0),available_at=at(1),source_ref="before")
    return dict(fill=fill, policy=policy, reference=reference)


def cost():
    return fills.fill_cost(**cost_input(), as_of=at(4))


def frame(n=1):
    return dict(period_id=str(n),strategy_id="long",strategy_version=1,available_at=at(n*10+3),
        target_sha256=digest("t"+str(n)),quote_sha256=digest("price"),risk_sha256=digest("risk"),
        license_sha256=digest("fixture"),rules_sha256=digest("rule"),data_version="v1",policy_id="policy",
        target_id="t"+str(n),run_id="run1",opening_audit=cut(n*10-10),audit=cut(n*10),target_qty={book.A:4},
        orders={"o1":dict(qty=4,instrument_id=book.A,side="BUY",target_id="t1",risk_sha256=digest("risk"))}
               if n==1 else {},costs={"f1":cost()} if n==1 else {},
        fill_cost_inputs={"f1":cost_input()} if n==1 else {})


def schedule(frames):
    return [dict(account_id="account1",mode="paper_simulation",config_id="config1",
                 strategy_id="long",strategy_version=1,period_id=str(n),
                 start=at(n*10-10),end=at(n*10),sha256=digest(f),
                 cost_inputs_sha256=digest((f or {}).get("fill_cost_inputs", {}))) for n,f in enumerate(frames,1)]


def evaluate(*frames):
    return review.review_periods(schedule(frames),read=lambda key:frames[int(key)-1],as_of=at(50))


def proof(row):
    return dict(closing=row["closing"],ledger_net_of_costs=True,fees_cents=100,strategy_version=1,
                source_ref="04/fee",available_at=at(31),net_cents=12,max_participation_bps=1000,
                adv_cents={book.A:80000},delay_cost_cents={"1":10})


def stress(result,periods):
    cases = [dict(name="base",extra_bps=0,delay_sessions=0),
             dict(name="dearer",extra_bps=25,delay_sessions=0),
             dict(name="late",extra_bps=25,delay_sessions=1)]
    return review.cost_sensitivity(result,periods=periods,scenarios=cases,
        expected_inputs=digest([result["digest"],periods,cases]))


class ReviewTests(unittest.TestCase):
    def test_X16_ok(self):
        result=evaluate(frame(),frame(2))
        self.assertTrue(result["complete"],result)
        first,second=result["periods"]
        self.assertEqual(first["closing"],second["opening"])
        self.assertEqual(first["differences"][book.A],dict(start=0,target=4,actual=4,gap=0))
        self.assertEqual((first["notional_cents"],second["notional_cents"]),(4000,0))

    def test_X16_error(self):
        for key in ("risk_sha256","data_version","strategy_version","policy_id","quote_sha256","license_sha256"):
            record=frame()
            del record[key]
            report=evaluate(record)
            self.assertFalse(report["complete"])
            self.assertEqual(report["periods"][0]["status"],"gap")

    def test_X16_acceptance(self):
        report=evaluate(frame(),frame(2),None)
        self.assertEqual([r["status"] for r in report["periods"]],["filled","no_fill","gap"])
        self.assertEqual((report["covered"],report["required"]),(2,3))
        self.assertFalse(report["execution_eligible"])

    def test_X17_ok(self):
        report=evaluate(frame())
        result=stress(report,{"1":proof(report["periods"][0])})
        row=result["details"][0]
        self.assertEqual(row["capacity"][book.A]["max_nav_cents"],200000)
        self.assertEqual((row["fees_cents"],row["embedded_spread_cents"],row["slippage_cents"]),(100,12,8))
        self.assertEqual(result["scenario_net_cents"]["base"],12)
        self.assertEqual(result["extra_break_even_bps"],"30")

    def test_X17_error(self):
        data=frame()
        data["costs"]["f1"]["fee_cents"]=0
        self.assertEqual(evaluate(data)["periods"][0]["reason"],"FILL_MISMATCH")
        result=stress(evaluate(frame()),{})
        self.assertEqual(result["scope"],"unavailable")
        self.assertEqual(result["scenario_net_cents"],{})
        self.assertEqual(result["tradability"],"unverified")

    def test_X17_acceptance(self):
        report=evaluate(frame(),frame(2))
        result=stress(report,{"1":proof(report["periods"][0])})
        self.assertEqual(result["scenario_net_cents"],{"base":12,"dearer":2,"late":-8})
        self.assertEqual(result["negative"],["late"])
        self.assertEqual(result["excluded"][0]["period_id"],"2")
        self.assertEqual(result["scope"],"observed_only")

    def test_pinned_inputs_and_failures(self):
        original=frame()
        plan=schedule([original])
        original["target_qty"][book.A]=8
        result=review.review_periods(plan,read=lambda _:original,as_of=at(55))
        self.assertEqual(result["periods"][0]["reason"],"REVISED_PERIOD")
        report=evaluate(frame(),None,frame(3))
        self.assertFalse(report["periods"][2]["continuous"])
        self.assertEqual(report["periods"][2]["reason"],"BROKEN_CHAIN")
        with self.assertRaisesRegex(ValueError,"REVIEW_DIGEST"):
            stress(dict(report,covered=999),{})


class CostInputReview(unittest.TestCase):
    def rejected(self, record):
        report = evaluate(record, frame(2))
        self.assertEqual((report["required"], report["covered"]), (2, 0))
        self.assertFalse(report["complete"] or report["execution_eligible"])
        self.assertEqual(report["periods"][0]["status"], "gap")
        self.assertEqual(report["periods"][1]["reason"], "BROKEN_CHAIN")

    def test_cost_replayed_from_original_terms(self):
        record = frame()
        before = digest(record)
        result = evaluate(record, frame(2))
        self.assertTrue(result["complete"])
        self.assertEqual(digest(record), before)
        row = result["periods"][0]["fills"][0]
        self.assertEqual((row["fee_cents"], row["commission_cents"], row["tax_cents"]), (100, 100, 0))
        self.assertEqual((row["fee_version"], row["cost_sha256"]), (1, digest(record["costs"]["f1"])))
        self.assertEqual(row["input_sha256"], record["costs"]["f1"]["input_sha256"])

    def test_negative_offset_cannot_pass(self):
        for commission, tax in ((-1, 101), (101, -1)):
            with self.subTest(commission=commission):
                data = frame()
                data["costs"]["f1"].update(commission_cents=commission, tax_cents=tax)
                self.rejected(data)

    def test_integer_cents_only(self):
        for commission, tax in ((99, True), (True, 99), (100.0, 0), (99.5, 0.5)):
            with self.subTest(commission=commission):
                data = frame()
                data["costs"]["f1"].update(commission_cents=commission, tax_cents=tax)
                self.rejected(data)

    def test_zero_version_or_changed_fee_reference(self):
        for change in (dict(fee_version=0), dict(fee_version=True), dict(fee_version=2),
                       dict(input_sha256="0"*64), dict(fee_ref="another")):
            with self.subTest(change=change):
                data = frame()
                data["costs"]["f1"].update(change)
                self.rejected(data)

    def test_relabelled_charge_without_source_change(self):
        data = frame()
        data["costs"]["f1"].update(commission_cents=60, tax_cents=40)
        self.rejected(data)

    def test_missing_or_extra_cost_evidence(self):
        for evidence in ({}, {"other": cost_input()}, {"f1": cost_input(), "other": cost_input()}):
            with self.subTest(keys=list(evidence)):
                data = frame()
                data["fill_cost_inputs"] = evidence
                self.rejected(data)

    def test_new_cost_evidence_in_empty_period(self):
        second = frame(2)
        second["fill_cost_inputs"] = {"f1": cost_input()}
        report = evaluate(frame(), second)
        self.assertEqual(report["covered"], 1)
        self.assertEqual(report["periods"][1]["status"], "gap")

    def test_mismatched_cost_model_input(self):
        for key in ("policy", "fill", "reference"):
            with self.subTest(key=key):
                data = frame()
                data["fill_cost_inputs"]["f1"][key]["source_ref"] = "revised"
                self.rejected(data)

    def test_recalculated_wrong_fill_source(self):
        data = frame()
        inputs = data["fill_cost_inputs"]["f1"]
        inputs["fill"]["source_ref"] = "other"
        data["costs"]["f1"] = fills.fill_cost(**inputs, as_of=at(4))
        self.rejected(data)

    def test_different_account_even_with_own_policy(self):
        data = frame()
        inputs = data["fill_cost_inputs"]["f1"]
        for name in ("fill", "policy"):
            inputs[name]["account_id"] = "foreign"
        data["costs"]["f1"] = fills.fill_cost(**inputs, as_of=at(4))
        self.rejected(data)

    def test_expired_or_late_terms(self):
        for key in ("valid_until", "available_at"):
            with self.subTest(key=key):
                data = frame()
                data["fill_cost_inputs"]["f1"]["policy"][key] = at(2 if key=="valid_until" else 3)
                self.rejected(data)

    def test_supported_tax_and_signed_improvement(self):
        data = frame()
        inputs = data["fill_cost_inputs"]["f1"]
        inputs["policy"].update(minimum_fee_cents=60, buy_tax_bps=100)
        inputs["reference"]["embedded_spread_cents"] = 25
        data["costs"]["f1"] = fills.fill_cost(**inputs, as_of=at(4))
        result = evaluate(data)
        self.assertTrue(result["complete"])
        row = result["periods"][0]
        self.assertEqual((row["fees_cents"], row["slippage_cents"]), (100, -5))
        self.assertEqual((row["fills"][0]["commission_cents"], row["fills"][0]["tax_cents"]), (60, 40))

    def test_mismatched_noninteger_or_unsigned_totals(self):
        for field in ("notional_cents", "slippage_cents", "deviation_cents", "cash_change_cents"):
            with self.subTest(field=field):
                data = frame()
                cost_row = data["costs"]["f1"]
                cost_row[field] = float(cost_row[field])
                self.rejected(data)

    def test_cost_failure_excluded_from_stress(self):
        data = frame()
        data["costs"]["f1"].update(commission_cents=101, tax_cents=-1)
        result = stress(evaluate(data), {})
        self.assertEqual((result["covered"], result["scenario_net_cents"]), (0, {}))
        self.assertEqual(len(result["excluded"]), 1)
        self.assertEqual(result["tradability"], "unverified")

    def test_original_terms_pinned_outside_period(self):
        row = frame()
        plan = schedule([row])
        inputs = row["fill_cost_inputs"]["f1"]
        inputs["policy"].update(minimum_fee_cents=60, buy_tax_bps=100, version=2)
        row["costs"]["f1"] = fills.fill_cost(**inputs, as_of=at(4))
        plan[0]["sha256"] = digest(row)
        report = review.review_periods(plan, read=lambda _: row, as_of=at(50))
        self.assertEqual(report["periods"][0]["reason"], "COST_INPUT_REVISION")
        self.assertFalse(report["complete"])

    def test_omitted_separate_pin_on_filled_period(self):
        row = frame()
        plan = schedule([row])
        del plan[0]["cost_inputs_sha256"]
        report = review.review_periods(plan, read=lambda _: row, as_of=at(50))
        self.assertEqual(report["periods"][0]["reason"], "COST_INPUT_REVISION")
        self.assertFalse(report["complete"])

    def trial_statement(self):
        row = frame()
        cost_row = row["costs"]["f1"]
        line = {k:v for k,v in cost_row.items() if k != "input_sha256"}
        fill = row["audit"]["snapshot"]["fills"]["f1"]
        statement = dict(source_ref="statement", published_at=at(3),
                         fill_sha256=digest(fill), cost_sha256=digest(line))
        cost_row["input_sha256"] = digest(statement)
        row["fill_cost_inputs"] = {"f1": statement}
        for name in ("opening_audit", "audit"):
            audit = row[name]
            snap = audit["snapshot"]
            snap["mode"] = "trial"
            for item in (snap, audit):
                del item["digest"]
                item["digest"] = digest(item)
        return row

    def check_trial(self, row):
        slot = dict(schedule([row])[0], mode="trial")
        return review.review_periods([slot], read=lambda _:row, as_of=at(50))

    def test_trial_statement_bound_to_actual_fill_and_cost(self):
        row = self.trial_statement()
        self.assertTrue(self.check_trial(row)["complete"])
        row["costs"]["f1"].update(commission_cents=50, tax_cents=50)
        self.assertEqual(self.check_trial(row)["periods"][0]["reason"], "COST_STATEMENT_CONFLICT")

    def test_wrong_or_late_trial_statement(self):
        for change in (dict(published_at=at(5)), dict(published_at=at(1)), dict(fill_sha256="0"*64)):
            with self.subTest(change=change):
                row = self.trial_statement()
                proof = row["fill_cost_inputs"]["f1"]
                proof.update(change)
                row["costs"]["f1"]["input_sha256"] = digest(proof)
                self.assertEqual(self.check_trial(row)["periods"][0]["reason"], "COST_STATEMENT_CONFLICT")
