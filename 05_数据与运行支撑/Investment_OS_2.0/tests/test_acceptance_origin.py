"""Synthetic 01 → 02 → 03 readback. In-memory research DB and fixed test-only quotes."""
import json
import unittest

from domains.quant import targets
from domains.execution.admission import admit_order
from domains.acceptance.origin import verify_origin
from domains.control import contracts
from domains.control.contracts import digest
from domains.investment import service as investment
from domains.quant import service
from test_execution_admission import book, policy, order, report
import test_investment_integration as inv
from test_investment_integration import time
from test_quant_integration import bundle, rerank
from test_quant_ranking import AT, BEFORE, END, SIGNAL

ISSUE, AT_DECISION, AUCTION, EXPIRY = map(time, ("09:00", "09:45", "16:00", "17:00"))
SEC = "security-A"


def host():
    h = inv.HostTests()
    h.setUp()
    try:
        h.req["valid_until"] = h.terms["valid_until"] = EXPIRY
        h.issue()
        h.send()
        return h
    except BaseException:
        h.doCleanups()
        raise


def proposal(h, route):
    seed = bundle({SEC: 2}, k=1, route=route)
    raw = json.dumps(seed)
    for original, replacement in [(BEFORE, ISSUE), (AT, AT_DECISION), (SIGNAL, time("09:41")), (END, EXPIRY)]:
        raw = raw.replace(original, replacement)
    data = json.loads(raw)
    inputs = data["inputs"]
    scope = dict(account_id="acct-A", portfolio_id="pf", mode="actual_planning", strategy_id="value")
    for r in (inputs["plan"], data["snapshot"], data["expected"]):
        r.update(scope)
    plan = inputs["plan"]
    plan.update(rebalance="close", run_id="run1")
    data["expected"]["run_id"] = "run1"
    cal = inputs["market"]["calendar"]
    cal.update(coverage_start="2024-03-06", coverage_end="2024-03-06", closed_dates=[],
               sessions=[dict(date="2024-03-06", open=time("09:30"), close=AUCTION, half_day=False)])
    if route != "quant":
        inputs["research"] = service.research_snapshot(h.db, portfolio_id="pf", references={"j":"in"},
                  as_of=AT_DECISION, read_at=AT_DECISION, source_ref="fixture", **h.host)
    for k in ("snapshot", "policy", "quotes"):
        data["expected"][k+"_sha256"] = digest(data[k])
    return rerank(data)


def prepare(h, route="joint", receive_at=AT_DECISION):
    data = proposal(h, route)
    p = service.propose(**data)
    packet = p["packet"]
    req = packet["request"]
    leg, = req["legs"]
    active = {leg[k]: EXPIRY for k in ("judgment_ref", "score_ref") if leg[k]}
    current = {key: req[key] for key in (*targets.KEYS, "config_id", "position_id", "holdings")}
    current.update(as_of=AT_DECISION, prices={SEC:"10.00"}, active_refs=list(active))
    service.install(h.db)
    receipt = targets.receive(h.db, packet, expected=req, current=current, at=receive_at)
    scope = dict(mode="actual_planning", account_id="acct-A")
    account = book(**scope, strategy_ids=["value"], position_id="snap1", as_of=AUCTION,
                   available_at=AUCTION, valid_until=EXPIRY)
    controls = policy("value", **scope, config_id="cfg1", available_at=ISSUE, confirmed_at=ISSUE,
                      effective_at=ISSUE, expires_at=EXPIRY)
    row = order("value", SEC, **scope, qty=100, target_id=packet["sha256"], position_id="snap1",
                judgment_id=None if route=="quant" else "j", judgment_version=None if route=="quant" else 1,
                config_id="cfg1", decision_at=AT_DECISION, earliest_execution_at=AUCTION, valid_until=EXPIRY)
    r = dict(report(row), route=route, judgment_ref=leg["judgment_ref"], score_ref=leg["score_ref"],
             published_at=AT_DECISION, available_at=AT_DECISION, received_at=AT_DECISION, valid_until=EXPIRY)
    admission = dict(order=row, account=account, policies=[controls], reports={row["report_ref"]:r},
                     as_of=AUCTION, trusted=dict(account=digest(account), active_refs=active,
                     policies={"value":digest(controls)}, reports={row["report_ref"]:digest(r)}))
    return dict(proposal=data, receipt=receipt, admission=admission,
                references={} if route=="quant" else {"j":"in"},
                batches={b["batch_id"]:dict(sha256=digest(b), withdrawn_at=None)
                         for b in data["inputs"]["batches"]})


def inspect(h, data, trusted=None):
    return verify_origin(h.db, **data, trusted=trusted or {k:digest(v) for k,v in data.items()},
                         host=h.host, read_at=AUCTION)


class OriginTests(unittest.TestCase):
    def make(self, route="joint", **kw):
        h = host()
        self.addCleanup(h.doCleanups)
        return h, prepare(h, route, **kw)

    def test_routes_have_independent_db_receipts_and_no_new_writes(self):
        for route in ("research", "quant", "joint"):
            h, data = self.make(route)
            before = h.db.total_changes
            r = inspect(h, data)
            self.assertEqual(r, inspect(h, data))
            self.assertEqual(h.db.total_changes, before)
            self.assertEqual(r["target_delta"], 100)
            self.assertEqual((r["route"], r["business"], r["execution_eligible"]), (route, "unverified", False))
            self.assertEqual(bool(r["source_receipts"]), route != "quant")
            self.assertEqual(bool(r["judgment_ref"]), route != "quant")
            self.assertEqual(bool(r["score_ref"]), route != "research")
            self.assertEqual(bool(r["batch_ids"]), route != "research")

    def test_late_intake_never_enters_past_decision(self):
        h = inv.HostTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        h.issue()
        investment.transfer(h.db,"pf","j",run_id="run1",at=time("09:40"),read_at=time("10:00"),
                            transfer_id="out",receipt_id="in",**h.host)

        def read(at):
            return service.research_snapshot(h.db, portfolio_id="pf", references={"j":"in"}, as_of=at,
                   read_at=time("10:04"), source_ref="fixture", **h.host)
        for when in ("09:40", "09:45", "09:59"):
            with self.assertRaisesRegex(ValueError, "RESEARCH_NOT_RECEIVED_AT_CUTOFF"):
                read(time(when))
        self.assertEqual(read("2024-03-06T15:00:00Z")["cards"], read(time("10:01"))["cards"])

    def test_receipt_cannot_precede_dispatch(self):
        h, data = self.make()
        sent = contracts._read(contracts._lookup(h.db,"send","out"))
        sent["recorded_at"] = time("09:41")
        h.db.execute("UPDATE control_contracts SET body=?,body_sha256=? WHERE kind='send'",
                     (json.dumps(sent),digest(sent)))
        with self.assertRaisesRegex(ValueError, "RESEARCH_NOT_RECEIVED_AT_CUTOFF"):
            inspect(h, data)

    def test_withdrawn_policy_after_target_rejects_readback(self):
        h, data = self.make()
        h.f.decision(h.draft, action="withdraw", ref="later", at=time("11:00"))
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            inspect(h, data)
        study = service.research_snapshot(h.db, portfolio_id="pf", references={"j":"in"}, as_of=AT_DECISION,
                  read_at=AUCTION, source_ref="fixture", **h.host)
        self.assertEqual(study, data["proposal"]["inputs"]["research"])

    def test_revised_terms_no_longer_match(self):
        h, data = self.make("research")
        h.terms["risk_allowed"] = False
        with self.assertRaisesRegex(ValueError, "RECHECK_RESEARCH"):
            inspect(h, data)

    def test_another_account_balance_or_pending_requires_review(self):
        for key, value, reason in (("cash_cents",99999,"POSITION_CHANGED"),("pending",[{}],"NETTING_REVIEW")):
            h, data = self.make()
            adm = data["admission"]
            adm["account"][key] = value
            adm["trusted"]["account"] = digest(adm["account"])
            with self.assertRaisesRegex(ValueError, reason):
                inspect(h, data)

    def test_wrong_score_or_judgment_even_when_admission_accepts(self):
        for ref in ("judgment_ref","score_ref"):
            h, data = self.make()
            adm = data["admission"]
            key = adm["order"]["report_ref"]
            row = adm["reports"][key]
            row[ref] = digest("unrelated")
            adm["trusted"]["active_refs"][row[ref]] = EXPIRY
            adm["trusted"]["reports"][key] = digest(row)
            self.assertEqual(admit_order(**adm)["status"], "admitted_for_checks")
            with self.assertRaisesRegex(ValueError, "LEG_EVIDENCE_CONFLICT"):
                inspect(h, data)

    def test_wrong_judgment_version_cap_or_quantity(self):
        for key, value, reason in (("judgment_version",2,"JUDGMENT_IDENTITY"), ("price_cents",1051,"CAP_CONFLICT"),
                                   ("max_qty",101,"TARGET_DELTA_CONFLICT"), ("published_at",ISSUE,"ORIGIN_CLOCK")):
            h, data = self.make()
            adm = data["admission"]
            ref = adm["order"]["report_ref"]
            adm["reports"][ref][key] = value
            if key == "judgment_version":
                adm["order"][key] = value
            adm["trusted"]["reports"][ref] = digest(adm["reports"][ref])
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, reason):
                inspect(h, data)

    def test_batch_index_revised_or_withdrawn(self):
        h, data = self.make("quant")
        index = data["batches"]["batch-f1"]
        index["withdrawn_at"] = AUCTION
        with self.assertRaisesRegex(ValueError, "SCORE_WITHDRAWN"):
            inspect(h, data)
        index.update(withdrawn_at=None, sha256=digest("another batch"))
        with self.assertRaisesRegex(ValueError, "SCORE_SOURCE_CONFLICT"):
            inspect(h, data)
        data["batches"].clear()
        with self.assertRaisesRegex(ValueError, "SCORE_COVERAGE"):
            inspect(h, data)

    def test_target_record_missing_revised_or_late(self):
        h, data = self.make(receive_at=time("16:01"))
        with self.assertRaisesRegex(ValueError, "TARGET_RECEIPT_TIME"):
            inspect(h, data)
        data["receipt"]["received_at"] = AT_DECISION
        with self.assertRaisesRegex(ValueError, "TARGET_RECEIPT_CONFLICT"):
            inspect(h, data)
        h.db.execute("DELETE FROM quant_targets")
        with self.assertRaisesRegex(ValueError, "MISSING_TARGET_RECEIPT"):
            inspect(h, data)

    def test_no_substitution_of_research_evidence(self):
        h, data = self.make()
        frozen = {k:digest(v) for k,v in data.items()}
        data["proposal"]["inputs"]["research"]["cards"][0]["buy_price_cap"] = "10.51"
        with self.assertRaisesRegex(ValueError, "PROPOSAL_UNVERIFIED"):
            inspect(h, data, frozen)
        with self.assertRaisesRegex(ValueError, "RESEARCH_SOURCE_CONFLICT"):
            inspect(h, data)
