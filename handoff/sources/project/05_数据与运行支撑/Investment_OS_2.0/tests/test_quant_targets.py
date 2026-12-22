"""Manually specified examples. No market, ledger or execution service."""
from copy import deepcopy
import sqlite3
import unittest

from domains.control.contracts import digest
from domains.quant import targets


def clock(day, minute=0):
    return f"2026-10-{day:02d}T14:{minute:02d}:00Z"


def request(day=1, weight="0.5", cash="0.5"):
    return dict(decision_id=f"run-{day}", account_id="account", strategy_id="long", mode="trial",
                currency="USD", route="joint", config_id="config", constraint_ref="limits",
                data_snapshot="market", position_id="prior", universe_sha256=digest(["A"]),
                decision_at=clock(day), earliest_execution_at=clock(day, 5), valid_until=clock(day, 10),
                nav="206.00", holdings={}, cash_weight=cash, legs=[
                    dict(instrument_id="A", action="set_target", weight=weight, price="10.00",
                         buy_price_cap="10.50", judgment_ref=digest("card"),
                         score_ref=digest(["signal", day]), reason="eligible")])


def current(r):
    return {k:r[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings")} | dict(
        as_of=r["decision_at"], prices={"A":"10.00"},
        active_refs=[r["legs"][0]["judgment_ref"], r["legs"][0]["score_ref"]])


def records(p, qty=4):
    base = dict(target_sha256=p["sha256"], account_id="account", instrument_id="A")
    by_type = dict(receipt=dict(accepted=True, prior_qty=0, position_id="prior", at=clock(1, 1)),
                   order=dict(quantity=10, side="buy", intent_id="x", at=clock(1, 2)),
                   fills=dict(quantity=qty, fees="0.00", intent_id="x", at=clock(1, 5),
                              price="10.20" if qty else None, reason="partial" if qty else "price_limit"),
                   book=dict(quantity=qty, fees="0.00", intent_id="x", as_of=clock(1, 7)))
    return {k:dict(v, **base, kind=k, source_ref=k+"-proof") for k,v in by_type.items()}


def window(plans, observed):
    schedule = [dict(decision_at=r["decision_at"], decision_id=r["decision_id"],
                     request_sha256=digest(r)) for r in plans]
    return targets.audit_window(schedule, observed.get)


def evidence(r):
    return dict(request=r, packet=targets.build(r))


def comparison():
    first, other = request(), request(weight="0.25", cash="0.75")
    other["legs"][0]["score_ref"] = digest("other")
    joint = request(weight="0.75", cash="0.25")
    joint["legs"][0]["score_ref"] = digest("fusion")
    windows = {k:window([r], {"run-1":evidence(r)})
               for k,r in zip(("first","second","combined"), (first, other, joint))}
    rules = {k:dict(horizon="monthly", weights="equal", costs="frozen",
                    fusion="plan1", universe_rule="XNAS", currency="USD") for k in windows}
    return windows,rules


class TargetTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        targets.install(self.db)
        self.db.execute("BEGIN")
        self.r = request()
        self.p = targets.build(self.r)

    def submit(self, r=None, at=clock(1, 2), **changes):
        plan = r or self.r
        return targets.receive(self.db, targets.build(plan), expected=plan,
                               current=current(plan) | changes, at=at)

    def test_S04_13_ok(self):
        self.assertEqual(self.p["quantities"][0], dict(instrument_id="A", old_qty=0, target_qty=10,
                         amount="103.000", invested="100.00", remainder="3.000"))
        self.assertEqual(self.p["cash_after_rounding"], "106.000")
        self.assertFalse(self.submit()["execution_eligible"])

    def test_S04_13_error(self):
        self.submit()
        for bad in (dict(self.r, cash_weight="0.4"), dict(self.r, holdings={"B":1}),
                    dict(self.r, legs=self.r["legs"]*2)):
            with self.assertRaises(ValueError):
                targets.build(bad)
        bad = deepcopy(self.p)
        bad["quantities"][0]["target_qty"] += 1
        with self.assertRaisesRegex(ValueError,"TARGET_MISMATCH"):
            targets.verify(bad,self.r)
        with self.assertRaisesRegex(ValueError,"DECISION_CONFLICT"):
            self.submit(request(weight="0.75", cash="0.25"))

    def test_S04_13_acceptance(self):
        self.db.execute("CREATE TEMP TABLE quant_targets (intent_key TEXT PRIMARY KEY, "
                        "packet_sha256 TEXT, body TEXT, body_sha256 TEXT)")
        self.assertEqual(self.submit(),self.submit(at=clock(1, 3)))
        self.assertEqual(self.db.execute("SELECT count(*) FROM main.quant_targets").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM temp.quant_targets").fetchone()[0], 0)
        for change, error in ((dict(prices={"A":"10.51"}),"PRICE_CAP"),
                              (dict(prices={"A":"10.20"}),"RECHECK_PRICE"),
                              (dict(at=clock(1,10)),"STALE_TARGET"),
                              (dict(config_id="new"),"RECHECK_CONFIG"),
                              (dict(holdings={"A":1}),"RECHECK_HOLDINGS"),
                              (dict(active_refs=[]),"WITHDRAWN_EVIDENCE")):
            with self.assertRaisesRegex(ValueError,error):
                self.submit(**change)
        self.r["legs"][0]["buy_price_cap"] = None
        with self.assertRaisesRegex(ValueError,"MISSING_CAP"):
            targets.build(self.r)

    def test_partial_storage_rollback_and_tamper(self):
        original = self.submit()
        self.db.rollback()
        self.db.execute("BEGIN")
        self.assertEqual(self.submit(),original)
        self.db.execute("UPDATE quant_targets SET body='{}'")
        with self.assertRaisesRegex(ValueError,"RECEIPT_CORRUPT"):
            self.submit()

    def test_integer_cent_ratio_avoids_double_rounding(self):
        r = request(weight="10000/20600",cash="10600/20600")
        self.assertEqual(targets.build(r)["quantities"][0]["target_qty"],10)
        with self.assertRaises(ValueError):
            targets.build(dict(r,cash_weight="10600/20599"))

    def reconcile(self,data):
        return targets.reconcile(self.p,expected=self.r,read=lambda kind,*_:data.get(kind))

    def test_S04_14_ok(self):
        row = self.reconcile(records(self.p))["rows"][0]
        self.assertEqual([row[k] for k in ("target","ordered","filled","actual","unfilled")],[10,10,4,4,6])

    def test_S04_14_error(self):
        report = self.reconcile({})
        self.assertFalse(report["evidence_complete"])
        self.assertEqual(len(report["rows"][0]["missing"]),4)
        for name, key, bad in (("book","quantity",10),("book","fees","5.00"),
                               ("fills","price","10.51"),("receipt","account_id","other"),
                               ("fills","intent_id","other"),("fills","at",clock(1,3))):
            data = records(self.p)
            data[name][key] = bad
            with self.assertRaises(ValueError):
                self.reconcile(data)

    def test_S04_14_acceptance(self):
        first = self.reconcile(records(self.p))
        self.assertTrue(first["evidence_complete"])
        nxt = request(2)
        nxt["holdings"] = {"A":first["rows"][0]["actual"]}
        self.assertEqual(targets.build(nxt)["quantities"][0]["old_qty"],4)
        rejected = self.reconcile(records(self.p,0))
        self.assertEqual(rejected["rows"][0]["actual"],0)
        self.assertEqual(rejected["rows"][0]["reason"],"price_limit")
        self.assertFalse(rejected["execution_eligible"])

    def test_S04_15_ok(self):
        plans = [self.r,request(2)]
        result = window(plans,{r["decision_id"]:evidence(r) for r in plans})
        self.assertEqual((result["required"],result["covered"]),(2,2))
        self.assertEqual([r["target"]["cash_after_rounding"] for r in result["periods"]],["106.000"]*2)

    def test_S04_15_error(self):
        result = window([self.r,request(2)],{"run-1":evidence(self.r)})
        self.assertEqual(result["covered"],1)
        self.assertEqual(result["periods"][1]["reason"],"MISSING_PERIOD")
        with self.assertRaisesRegex(ValueError,"DUPLICATE"):
            window([self.r,self.r],{})

    def test_S04_15_acceptance(self):
        data = {"run-1":evidence(self.r),"run-2":evidence(self.r),"run-3":evidence(request(3))}
        data["run-3"]["packet"]["planned_cash"]="0.00"
        report = window([request(i) for i in (1,2,3)],data)
        self.assertEqual([r.get("reason") for r in report["periods"]],[None,"WRONG_PERIOD","TARGET_MISMATCH"])

    def test_S04_16_ok(self):
        windows,rules = comparison()
        before = digest(windows)
        report = targets.compare(windows,rules=rules,approved_common=[clock(1)])
        self.assertEqual(report["common"][0]["change"],{"A":5})
        self.assertEqual(report["effect"],"not_evaluated")
        self.assertEqual(digest(windows),before)

    def test_S04_16_error(self):
        windows,rules = comparison()
        for key in ("horizon","costs","weights"):
            changed = deepcopy(rules)
            changed["second"][key]="new"
            with self.assertRaisesRegex(ValueError,"INCOMPARABLE_RULES"):
                targets.compare(windows,rules=changed,approved_common=[clock(1)])

    def test_S04_16_acceptance(self):
        windows,rules = comparison()
        report = targets.compare(windows,rules=rules,approved_common=[])
        self.assertEqual(report["effect"],"not_comparable")
        self.assertEqual(report["common"],[])
        self.assertEqual(report["excluded"][0]["reason"],"unapproved")
        windows["second"]["periods"] = []
        self.assertEqual(targets.compare(windows,rules=rules,approved_common=[clock(1)])["effect"],
                         "not_comparable")
