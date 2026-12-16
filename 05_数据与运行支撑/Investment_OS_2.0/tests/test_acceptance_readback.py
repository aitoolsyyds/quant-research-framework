"""Cross-stage readback on an isolated ledger and independent expected amounts."""
from copy import deepcopy
import unittest

from domains.acceptance.matrix import _run, case_result
from domains.acceptance.readback import verify_delivery
from domains.control.contracts import digest
from domains.performance.service import review_account
from test_performance_integration import inputs
from test_performance_valuation import at


def delivery():
    source = inputs()
    report = review_account(**source)
    ledger = source["audits"][-1]["snapshot"]
    cfg = dict(config_id="C1", account_id="A1", mode="trial", currency="USD", effective_at=at(0),
               strategy_id="long", status="effective", budget="1000.00")
    row = dict(record_id=report["report_id"], available_at=at(26), source_ref="review",
               source_sha256=digest(report), nav_cents=99900, fees_cents=100)
    view = dict(run_id="R1", source_run_id="R1", account_id="A1", config_id="C1", mode="trial",
                currency="USD", strategy_id="long", config=cfg, config_sha256=digest(cfg),
                ledger_id=ledger["ledger_id"], source_ledger_sha256=ledger["history_digest"],
                ledger_snapshot_sha256=ledger["digest"], event_upper_seq=2, report_id=report["report_id"],
                valuation_at_utc=at(2), published_at=at(26), source_ref="03+04", scope="nasdaq_common",
                pages={"performance": [row]}, gaps={"performance": list(report["gaps"])})
    return dict(inputs=source, report=report, view=view)


def inspect(args):
    return verify_delivery(**args, trusted={k:digest(v) for k,v in args.items()}, now=at(27))


class DeliveryTests(unittest.TestCase):
    def test_cut_reopens_to_the_same_cent_and_preserves_gaps(self):
        args = delivery()
        before = deepcopy(args)
        result = inspect(args)
        self.assertEqual((result["nav_cents"],result["fees_cents"],result["event_upper_seq"]), (99900,100,2))
        self.assertIn("missing:shortfall", result["gaps"])
        self.assertEqual(result["business"], "unverified")
        self.assertEqual(args, before)
        self.assertEqual(result, inspect(args))

    def test_repinning_a_wrong_fee_version_or_coverage_does_not_help(self):
        for key, value in (("ledger_id","new"),("event_upper_seq",3),("source_ledger_sha256","f"*64),
                           ("strategy_id","other"),("config_id","other"),("gaps",{})):
            args = delivery()
            args["view"][key] = value
            with self.subTest(field=key), self.assertRaises(ValueError):
                inspect(args)
        for key in ("fees_cents","nav_cents"):
            args = delivery()
            args["view"]["pages"]["performance"][0][key] += 1
            with self.assertRaisesRegex(ValueError, "PORTAL_AMOUNT"):
                inspect(args)
        args = delivery()
        args["report"]["fees_cents"] = 0
        with self.assertRaisesRegex(ValueError, "REPORT_REBUILD"):
            inspect(args)

    def test_assertion_helpers_must_have_a_real_assertion(self):
        from domains.acceptance.matrix import assertion_lines
        source = """class A:
    def check(self, packet): self.assertFalse(packet["accepted"])
    def test_error(self): self.check({})
    def test_noop(self): pass
    def test_text(self): 'assertFalse'
class B:
    def test_other(self): self.check({})
"""
        self.assertEqual(assertion_lines(source), {"test_error":3})

    def test_run_denominator_and_case_identity(self):
        report = dict(success={"m.T.t": 0.01}, tests=1, failures=0, errors=0, skipped=0,
                      started=at(0), completed=at(1))
        self.assertEqual(_run(report,set()), {"m.T.t"})
        for key in ("skipped","failures","errors","tests"):
            with self.subTest(metric=key), self.assertRaises(ValueError):
                _run(dict(report, **{key: report[key]+1}), set())
        with self.assertRaisesRegex(ValueError,"LOST_REGRESSION"):
            _run(report, {"old"})
        for found in ([], ["m.T.t","m.T2.t"], ["wrong.T.t"]):
            with self.assertRaises(ValueError):
                case_result("t", "original", found, {"m.T.t"}, "m", {"t":7})


class MappingTests(unittest.TestCase):
    def setUp(self):
        from domains.acceptance import matrix
        self.matrix = matrix
        root = matrix.PORTAL.relative_to(matrix.PROJECT)
        self.adapter = str(root / "domains/execution/service.py")
        self.source = str(root / "domains/execution/orders.py")
        self.testfile = str(root / "tests/test_execution_orders.py")
        self.trace = dict(path="receipt", sha256="a"*64)
        self.files = {k: digest(k) for k in (self.adapter, self.source, self.testfile,
                                           str(root / "tests/test_execution_integration.py"))}
        self.stage = dict(regression_source=self.files.copy(), log="log", log_sha256="b"*64)
        self.impl = dict(entry=self.source, source=self.source, testFile=self.testfile,
                         integration=self.adapter, integrationSha256=self.files[self.adapter],
                         integrationReceipt=self.trace["path"], integrationReceiptSha256=self.trace["sha256"],
                         transferEntry="stage_publication", transferTest=matrix.TRANSFERS["X03"][1],
                         transferProof="log", transferProofSha256=self.stage["log_sha256"])

    def check(self, **changes):
        self.matrix._binding("X03", "03", self.impl | changes, self.trace, self.stage, set(self.files), self.files)

    def test_rehashed_adapter_or_receipt_is_not_a_new_baseline(self):
        self.check()
        for name in ("entry", "integration", "integrationSha256", "integrationReceipt",
                     "integrationReceiptSha256", "transferProof", "transferProofSha256"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.check(**{name: "other"})
        del self.impl["integrationSha256"]
        with self.assertRaisesRegex(ValueError, "WRONG_ADAPTER"):
            self.check()

    def test_passing_unrelated_test_cannot_replace_handoff(self):
        self.check()
        with self.assertRaisesRegex(ValueError, "WRONG_TRANSFER"):
            self.check(transferTest=self.matrix.TRANSFERS["R07"][1])
        with self.assertRaisesRegex(ValueError, "WRONG_TRANSFER"):
            self.check(transferEntry="review_capacity")
        with self.assertRaisesRegex(ValueError, "WRONG_TRANSFER"):
            self.check(transferTests={})

    def test_executed_module_must_match_regression_input(self):
        self.check()
        self.stage["regression_source"][self.adapter] = digest("changed")
        with self.assertRaisesRegex(ValueError, "UNVERIFIED_ENTRY"):
            self.check()
        self.stage["regression_source"] = self.files.copy()
        del self.files[self.testfile]
        with self.assertRaisesRegex(ValueError, "UNVERIFIED_ENTRY"):
            self.check()

    def test_real_call_and_pass_are_both_required(self):
        targets = self.matrix.transfer_targets()
        suite = dict(transfer_calls=targets.copy(), success=list(targets))
        self.matrix.verify_calls(suite)
        test = self.impl["transferTest"]
        suite["transfer_calls"][test] = "domains.execution.service.review_capacity"
        with self.assertRaisesRegex(ValueError, "TRANSFER_NOT_OBSERVED"):
            self.matrix.verify_calls(suite)
        suite["transfer_calls"] = targets
        suite["success"].remove(test)
        with self.assertRaisesRegex(ValueError, "TRANSFER_NOT_OBSERVED"):
            self.matrix.verify_calls(suite)
