"""S04-X01..03, fixed input only. Dollars never mix with integer cents."""
from copy import deepcopy
from decimal import Decimal, localcontext
import unittest

from domains.control.contracts import digest
from domains.quant.strategy_budget import _apply_view_rules, fuse_views, optimize_strategies, plan_budget


START = "2025-01-02T14:00:00Z"
DECISION = "2025-01-02T10:00:00-05:00"
LATER = "2025-01-02T16:00:00Z"
END = "2025-01-03T18:00:00Z"
SCOPE = dict(account_id="acct1", currency="USD", mode="paper_simulation")
REQUEST = dict(SCOPE, request_id="run-01", policy_ref="policy-2", snapshot_id="snapshot-8",
               decision_at=DECISION)


def packet(ref, status, **values):
    return dict(SCOPE, source_ref=ref, version=1, status=status, published_at=START,
                available_at=START, read_at=START, expires_at=END, **values)


def budget():
    members = {s: dict(portfolio_id="p-" + s, path=path, max_exposure_cents=5000,
                       max_instrument_cents=4500) for s, path in (("L", "value"), ("S", "short_term"))}
    portal = packet("policy-2", "effective", members=members, total_cents=10001, reserve_cents=1000,
                    allocation="equal_long_short", max_instrument_cents=6500)
    account = packet("snapshot-8", "reconciled", cash_cents=3001, frozen_cents=0,
                     available_cents=10001, positions={"A": 7}, prices_cents={"A": 1000})
    rows = [packet("ref-" + s, "valid", strategy_id=s, portfolio_id="p-" + s, policy_ref="policy-2",
                   snapshot_id="snapshot-8", cash_cents=cash,
                   positions={"A": dict(actual=held, target=target, reason="review")})
            for s, held, target, cash in (("L", 4, 4, 1000), ("S", 3, 2, 2001))]
    return dict(request=dict(REQUEST), portal=portal, account=account, strategies=rows)


def fusion():
    policy = packet("policy-2", "effective", strategy_id="L", horizon="1m", instructions={
        "v1": dict(version=1, confirmed=True, instrument_id="A", kind="soft", method="tilt", amount="0.15"),
        "v2": dict(version=1, confirmed=True, instrument_id="B", kind="hard", method="exclude")})
    scores = packet("snapshot-8", "valid", strategy_id="L", values={"A": "0.25", "B": "0.8"},
                    horizon="1m", fact_ids=["score-1"])
    history = []
    for key, sid, direction in (("v1", "A", "bullish"), ("v2", "B", "bearish")):
        ref = dict(source="fixture", version="r1", locator=key)
        history.append(dict(source=ref, record_id=key, instrument_id=sid, version=1, direction=direction, status="active",
                            horizon="1m", available_at=START, recorded_at=START, expires_at=END,
                            evidence=[dict(ref, fact_id=sid, available_at=START, read_at=START)]))
    return dict(request=dict(REQUEST), scores=scores, history=history, policy=policy)


def model():
    estimates = packet("snapshot-8", "valid", returns={"L": "0.04", "S": "0.03"},
                       covariance={"L": {"L": "0.04", "S": "0.01"}, "S": {"L": "0.01", "S": "0.04"}},
                       horizon="1m", risk_horizon="1m", sample_size=12, window_end=START,
                       limitations="fixed estimates only")
    policy = packet("policy-2", "effective", objective="net_mean_variance", risk_aversion="2",
                    costs={"L": "0.012", "S": "0.002"}, cost_horizon="1m", min_samples=12,
                    caps={"L": "0.6", "S": "0.7"})
    return dict(request=dict(REQUEST), estimates=estimates, policy=policy)


def submitted(x="0.5", y="0.5", objective="0.003"):
    return packet("solver-1", "optimal", weights={"L": x, "S": y}, objective_value=objective,
                  policy_ref="policy-2", estimates_ref="snapshot-8")


def pinned(args, solution=None):
    if "strategies" in args:
        body = [args["portal"], args["account"], args["strategies"]]
    elif "history" in args:
        body = [args["scores"], args["history"], args["policy"]]
    else:
        body = [args["estimates"], args["policy"], solution]
        args = dict(args, solution=solution)
    return dict(args, request=dict(args["request"], inputs_sha256=digest(body)))


def registered_views(case):
    import sqlite3
    from domains.investment import views

    db = sqlite3.connect(":memory:")
    case.addCleanup(db.close)
    views.install(db)
    args = fusion()
    for item in args["history"]:
        values = {k: item[k] for k in ("source", "instrument_id", "direction", "horizon", "available_at",
                                       "recorded_at", "expires_at", "evidence")}
        views.register_view(db, item["record_id"], 1, original="outlook", reason="documented reason",
                            uncertainty="one period", **values)
    return db


def view_grant(db, at=DECISION, *, run="run-01", inputs=None):
    from domains.investment import views

    args = fusion() if inputs is None else deepcopy(inputs)
    args["request"].update(request_id=run, decision_at=at)
    args["history"] = [record for key in sorted(args["policy"]["instructions"])
                       for record in views.history(db, "view", key, cutoff=at, mode="replay")]
    frozen = pinned(args)
    return dict(purpose="VIEW_FUSION", allowed=True, grant_ref="host/" + run, available_at=START,
                valid_until=END, request=frozen["request"], scores=args["scores"], policy=args["policy"],
                request_sha256=digest(frozen["request"]))


def read_views(db, grant, *, at=None, resolve=None):
    from domains.quant import service
    return service.review_view_fusion(db, request_id=grant["request"]["request_id"],
                                      read_at=at or grant["request"]["decision_at"],
                                      resolve=resolve or (lambda key, time: deepcopy(grant)))


class StrategyBudget(unittest.TestCase):
    def test_S04_X01_ok(self):
        args = budget()
        original = deepcopy(args)
        out = plan_budget(**pinned(args))
        self.assertEqual(out["status"], "ok")
        self.assertEqual(out["strategies"]["L"]["budget_cents"], 4500)
        self.assertEqual(out["overlap"]["A"]["owners"], ["L", "S"])
        self.assertEqual(out["account_target"]["positions"]["A"]["target"], 6)
        self.assertEqual(out["account_target"]["cash_cents"], 4001)
        self.assertEqual(out["unallocated_cents"], 1001)
        self.assertFalse(out["execution_eligible"])
        self.assertEqual(plan_budget(**pinned(args)), out)
        self.assertEqual(args, original)

    def test_S04_X01_error(self):
        args = budget()
        args["account"]["available_cents"] = 9999
        out = plan_budget(**pinned(args))
        self.assertEqual(out["status"], "conflict")
        self.assertIn("ACCOUNT_LIMIT", out["conflicts"])
        self.assertIsNone(out["account_target"])

    def test_S04_X01_acceptance(self):
        args = budget()
        args["portal"]["allocation"] = {"L": 5000, "S": 4000}
        out = plan_budget(**pinned(args))
        books = out["strategies"].values()
        self.assertEqual(sum(b["budget_cents"] for b in books) + out["unallocated_cents"], 10001)
        self.assertEqual(sum(b["target_cash_cents"] for b in books) + out["unallocated_cents"],
                         out["account_target"]["cash_cents"])
        args["portal"]["allocation"]["L"] = 5002
        self.assertIn("PORTAL_LIMIT", plan_budget(**pinned(args))["conflicts"])
        args["request"].update(mode="actual_planning", request_id="act-1", policy_ref="actual-1")
        with self.assertRaisesRegex(ValueError, "SCOPE_MISMATCH"):
            plan_budget(**pinned(args))
        for row in [args["account"], args["portal"], *args["strategies"]]:
            row["mode"] = "actual_planning"
        args["portal"].update(source_ref="actual-1", allocation={"L": 4100, "S": 3200})
        for row in args["strategies"]:
            row["policy_ref"] = "actual-1"
        self.assertEqual(plan_budget(**pinned(args))["strategies"]["L"]["budget_cents"], 4100)
        self.assertEqual(out["strategies"]["L"]["budget_cents"], 5000)

    def test_overlap_and_strategy_caps_block_separately(self):
        args = budget()
        args["portal"]["max_instrument_cents"] = 5999
        self.assertEqual(plan_budget(**pinned(args))["conflicts"], ["ACCOUNT_CONCENTRATION:A"])
        args["portal"]["members"]["L"]["max_exposure_cents"] = 3999
        args["portal"]["members"]["S"]["max_instrument_cents"] = 1999
        conflicts = plan_budget(**pinned(args))["conflicts"]
        self.assertIn("STRATEGY_LIMIT:L", conflicts)
        self.assertIn("STRATEGY_CONCENTRATION:S:A", conflicts)

    def test_scope_duplicates_revisions_and_positions(self):
        for patch, reason in [
            ({"strategy_id": "L"}, "DUPLICATE"), ({"source_ref": "ref-L"}, "DUPLICATE"),
            ({"portfolio_id": "p-L"}, "STRATEGY_BINDING"), ({"policy_ref": "old"}, "STRATEGY_BINDING"),
            ({"snapshot_id": "old"}, "STRATEGY_BINDING"), ({"mode": "trial"}, "SCOPE"),
            ({"currency": "EUR"}, "SCOPE"), ({"account_id": "other"}, "SCOPE"),
            ({"version": True}, "INVALID_UNITS"), ({"positions": {}}, "HOLDINGS_MISMATCH"),
            ({"cash_cents": 2000}, "CASH_MISMATCH"), ({"read_at": LATER}, "SOURCE_TIME"),
            ({"expires_at": DECISION}, "SOURCE_TIME"), ({"status": "timeout"}, "SOURCE_NOT_READY"),
        ]:
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, reason):
                args = budget()
                args["strategies"][1].update(patch)
                plan_budget(**pinned(args))

    def test_missing_is_not_zero(self):
        for field in ("reason", "actual", "target"):
            args = budget()
            del args["strategies"][0]["positions"]["A"][field]
            with self.assertRaisesRegex(ValueError, "MISSING"):
                plan_budget(**pinned(args))
        for amount in (False, 0.1, -1, "1", None):
            args = budget()
            args["account"]["cash_cents"] = amount
            with self.assertRaisesRegex(ValueError, "INVALID_UNITS"):
                plan_budget(**pinned(args))

    def test_S04_X02_ok(self):
        db = registered_views(self)
        verified = read_views(db, view_grant(db))["result"]
        self.assertEqual(verified["after"], {"A": "0.40"})
        self.assertEqual(verified["excluded"], ["B"])
        self.assertEqual([c["delta"] for c in verified["contributions"]], ["0.15", "0"])
        out = _apply_view_rules(**pinned(fusion()))
        self.assertEqual(out["before"], {"A": "0.25", "B": "0.8"})
        self.assertEqual(out["after"], {"A": "0.40"})
        self.assertEqual(out["excluded"], ["B"])
        self.assertEqual([c["delta"] for c in out["contributions"]], ["0.15", "0"])

    def test_S04_X02_error(self):
        db = registered_views(self)
        invalid = fusion()
        invalid["policy"]["instructions"]["v1"]["method"] = "exclude"
        with self.assertRaisesRegex(ValueError, "HARD_SOFT_MISMATCH"):
            read_views(db, view_grant(db, inputs=invalid))
        db.execute("CREATE TEMP TABLE inv_views_records AS SELECT * FROM main.inv_views_records")
        with self.assertRaisesRegex(ValueError, "VIEW_REGISTRY_SCOPE"):
            read_views(db, view_grant(db))
        args = fusion()
        args["history"][0]["expires_at"] = "2025-01-02T15:00:00Z"
        out = _apply_view_rules(**pinned(args))
        self.assertEqual(out["after"], {"A": "0.25"})
        self.assertEqual(out["ignored"][0]["reason"], "expired")
        for key, method in (("v1", "exclude"), ("v2", "tilt")):
            args = fusion()
            args["policy"]["instructions"][key]["method"] = method
            with self.assertRaisesRegex(ValueError, "HARD_SOFT_MISMATCH"):
                _apply_view_rules(**pinned(args))

    def test_S04_X02_acceptance(self):
        # A self-consistent detached history could previously hide the latest withdrawal.
        with self.assertRaisesRegex(ValueError, "VIEW_REGISTRY_REQUIRED"):
            fuse_views(**pinned(fusion()))
        from domains.investment import views
        db = registered_views(self)
        old = view_grant(db)
        initial = read_views(db, old)
        self.assertEqual(initial["result"]["after"], {"A": "0.40"})
        prior = [row for key in ("v1", "v2")
                 for row in views.history(db, "view", key, cutoff=DECISION, mode="replay")]
        views.withdraw_view(db, "v1", 2, source=prior[0]["source"], reason="retracted",
                            available_at=LATER, recorded_at=LATER)
        current = view_grant(db, LATER, run="run-02")
        latest = read_views(db, current)
        self.assertEqual(latest["result"]["after"], {"A": "0.25"})
        self.assertEqual(latest["result"]["revisions"], {"v1": 2, "v2": 1})
        self.assertEqual(latest["result"]["ignored"], [{"view_id": "v1", "reason": "withdrawn", "version": 2}])
        self.assertFalse(latest["execution_eligible"])
        self.assertEqual(initial, read_views(db, old))
        stale = dict(request=current["request"], history=prior, scores=current["scores"], policy=current["policy"])
        with self.assertRaisesRegex(ValueError, "VIEW_HISTORY_MISMATCH"):
            fuse_views(**pinned(stale), db=db)
        with self.assertRaisesRegex(ValueError, "INPUT_REVISION_CONFLICT"):
            read_views(db, dict(current, request=pinned(stale)["request"],
                                request_sha256=digest(pinned(stale)["request"])))
        grants = iter([deepcopy(current), dict(current, allowed=False)])
        with self.assertRaisesRegex(ValueError, "VIEW_FUSION_AUTHORITY"):
            read_views(db, current, resolve=lambda *_: next(grants))
        args = fusion()
        first = _apply_view_rules(**pinned(args))
        view = args["history"][0]
        args["history"].append(dict(view, version=2, status="withdrawn", withdrawn=True, withdrawal_reason="retracted",
                                    withdrawal_source=view["source"], available_at=LATER, recorded_at=LATER))
        with self.assertRaisesRegex(ValueError, "VIEW_TIME"):
            _apply_view_rules(**pinned(args))
        args["request"].update(request_id="run-02", decision_at=LATER)
        second = _apply_view_rules(**pinned(args))
        self.assertEqual(second["after"], {"A": "0.25"})
        self.assertEqual(second["ignored"], [{"view_id": "v1", "reason": "withdrawn", "version": 2}])
        self.assertEqual(first["after"], {"A": "0.40"})
        self.assertNotEqual(first["input_sha256"], second["input_sha256"])

    def test_noncontiguous_duplicate_and_unconfirmed_revisions(self):
        for version, reason in [(1, "REVISION_CONFLICT"), (3, "REVISION_CONFLICT"), (2, "UNCONFIRMED")]:
            args = fusion()
            args["history"].append(dict(args["history"][0], version=version, direction="bearish"))
            with self.assertRaisesRegex(ValueError, reason):
                _apply_view_rules(**pinned(args))
        args["policy"]["instructions"]["v1"]["version"] = 2
        self.assertEqual(_apply_view_rules(**pinned(args))["after"], {"A": "0.10"})

    def test_evidence_and_conflict_checks(self):
        for change, reason in [({"read_at": LATER}, "EVIDENCE_TIME"), ({"fact_id": "score-1"}, "DUPLICATE_FACT"),
                               ({"locator": "v2"}, "DUPLICATE_EVIDENCE")]:
            args = fusion()
            args["history"][0]["evidence"][0].update(change)
            with self.assertRaisesRegex(ValueError, reason):
                _apply_view_rules(**pinned(args))
        args = fusion()
        args["history"][1]["instrument_id"] = "A"
        args["policy"]["instructions"]["v2"]["instrument_id"] = "A"
        with self.assertRaisesRegex(ValueError, "OPPOSING_VIEWS"):
            _apply_view_rules(**pinned(args))
        args["history"][0]["evidence"] = []
        with self.assertRaisesRegex(ValueError, "MISSING_VIEW_EVIDENCE"):
            _apply_view_rules(**pinned(args))

    def test_S04_X03_ok(self):
        args = model()
        with localcontext() as context:
            context.prec = 4
            out = optimize_strategies(**pinned(args))
        self.assertEqual(out["status"], "optimal")
        self.assertEqual(out["weights"], {"L": "0.5", "S": "0.5"})
        self.assertEqual(out["risk_contributions"], {"L": "0.0125", "S": "0.0125"})
        self.assertEqual(Decimal(out["variance"]), sum(map(Decimal, out["risk_contributions"].values())))
        self.assertEqual((out["net_return"], out["cost"], out["objective_value"]), ("0.028", "0.007", "0.003"))
        self.assertEqual(out["limitations"], "fixed estimates only")
        self.assertEqual(optimize_strategies(**pinned(args, submitted()))["solver"], "verified_submission")

    def test_S04_X03_error(self):
        args = model()
        args["estimates"]["sample_size"] = 11
        with self.assertRaisesRegex(ValueError, "INSUFFICIENT_SAMPLE"):
            optimize_strategies(**pinned(args))

        for b, c in (("0.01", "0.03"), ("0.05", "0.05")):
            args = model()
            args["estimates"]["covariance"]["L"]["S"] = b
            args["estimates"]["covariance"]["S"]["L"] = c
            with self.assertRaisesRegex(ValueError, "INVALID_RISK_MATRIX"):
                optimize_strategies(**pinned(args))
        args = model()
        args["policy"]["caps"]["L"] = "0.29"
        with self.assertRaisesRegex(ValueError, "INFEASIBLE"):
            optimize_strategies(**pinned(args))

    def test_S04_X03_acceptance(self):
        with self.assertRaisesRegex(ValueError, "WEIGHT_CONSTRAINT"):
            optimize_strategies(**pinned(model(), submitted("0.65", "0.35")))

    def test_optimizer_recomputes_cost_bounds_and_optimality(self):
        with self.assertRaisesRegex(ValueError, "OBJECTIVE_MISMATCH"):
            optimize_strategies(**pinned(model(), submitted(objective="0.01")))
        with self.assertRaisesRegex(ValueError, "NONOPTIMAL_SOLUTION"):
            optimize_strategies(**pinned(model(), submitted("0.6", "0.4", "0.0024")))
        args = model()
        args["policy"]["costs"]["S"] = "0.04"
        self.assertEqual(optimize_strategies(**pinned(args))["weights"], {"L": "0.6", "S": "0.4"})
        args["estimates"]["risk_horizon"] = "1d"
        with self.assertRaisesRegex(ValueError, "HORIZON_MISMATCH"):
            optimize_strategies(**pinned(args))

    def test_bad_source_and_solver_faults(self):
        for patch in ({"status": "timeout"}, {"published_at": LATER}, {"estimates_ref": "stale"},
                      {"weights": {"L": "NaN", "S": "0"}}, {"weights": {"L": "1", "S": "1"}}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                optimize_strategies(**pinned(model(), {**submitted(), **patch}))
        args = model()
        args["estimates"]["window_end"] = LATER
        with self.assertRaisesRegex(ValueError, "FUTURE_ESTIMATE"):
            optimize_strategies(**pinned(args))

    def test_independent_pins_catch_replacements_under_unchanged_ids(self):
        args = pinned(budget())
        args["strategies"][0]["positions"]["A"]["target"] = 3
        with self.assertRaisesRegex(ValueError, "INPUT_REVISION_CONFLICT"):
            plan_budget(**args)
        args = pinned(fusion())
        args["scores"]["values"]["A"] = "0.26"
        with self.assertRaisesRegex(ValueError, "INPUT_REVISION_CONFLICT"):
            _apply_view_rules(**args)
        args = pinned(model())
        args["estimates"]["version"] = 2
        with self.assertRaisesRegex(ValueError, "INPUT_REVISION_CONFLICT"):
            optimize_strategies(**args)

    def test_active_configuration_and_target_causality(self):
        args = budget()
        args["account"]["read_at"] = DECISION
        with self.assertRaisesRegex(ValueError, "TARGET_PRECEDES_INPUT"):
            plan_budget(**pinned(args))
        args["account"]["read_at"] = "2025-01-02T14:00:00"
        with self.assertRaises(ValueError):
            plan_budget(**pinned(args))
        args = budget()
        args["account"]["available_cents"] = 9000
        args["portal"]["allocation"] = {"L": 4000, "S": 4000}
        out = plan_budget(**pinned(args))
        self.assertEqual(out["outside_budget_cents"], 1001)
        self.assertEqual(out["account_target"]["cash_cents"], 4001)
        self.assertEqual(out["unallocated_cents"], 1000)

    def test_unknown_policy_constraints_and_early_solver_fail_closed(self):
        args = model()
        args["policy"]["max_turnover"] = "0.02"
        with self.assertRaisesRegex(ValueError, "UNSUPPORTED_FIELDS"):
            optimize_strategies(**pinned(args))
        args = model()
        args["estimates"]["read_at"] = DECISION
        with self.assertRaisesRegex(ValueError, "SOLVER_TIME"):
            optimize_strategies(**pinned(args, submitted()))

    def test_repeating_weight_and_degenerate_covariance(self):
        args = model()
        args["estimates"]["returns"]["L"] = "0.03"
        out = optimize_strategies(**pinned(args))
        self.assertEqual(out["weights"], {"L": "0.41666667", "S": "0.58333333"})
        proof = submitted(out["weights"]["L"], out["weights"]["S"], out["objective_value"])
        self.assertEqual(optimize_strategies(**pinned(args, proof))["variance"], out["variance"])
        args["estimates"]["covariance"] = {s: {"L": "0.04", "S": "0.04"} for s in ("L", "S")}
        out = optimize_strategies(**pinned(args))
        self.assertEqual(out["weights"], {"L": "0.3", "S": "0.7"})
        self.assertEqual(out["variance"], "0.04")
