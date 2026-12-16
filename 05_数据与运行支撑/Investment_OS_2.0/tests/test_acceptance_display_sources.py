"""Recover the original decision for each fill instead of relabelling old orders."""
import json
from pathlib import Path
import sqlite3
import subprocess
import unittest

from domains.control.contracts import digest
from domains.portal.execution import MISSING, SOURCE_KEYS, execution_rows
from domains.portal.workspace import Workspace
import test_acceptance_carry as c
import test_acceptance_net_sources as net
import test_acceptance_portfolio as pf


def workspace(snapshot, permissions=("read", "export")):
    return Workspace(snapshot, expected_sha256=digest(snapshot), run_id=snapshot["run_id"],
                     account_id=snapshot["account_id"], permissions=permissions,
                     last_verified_at=c.later(8), now=c.later(9))


def render(page):
    web = Path(__file__).resolve().parents[1] / "apps/web"
    escape = next(line for line in (web / "app.js").read_text().splitlines()
                  if line.startswith("const escapeHTML = "))
    script = escape + "\n" + (web / "workspace.js").read_text()
    script += "\nprocess.stdout.write(runRows(" + json.dumps(page) + "));"
    result = subprocess.run(["node", "-"], input=script, text=True, capture_output=True, timeout=10, check=True)
    return result.stdout


class DisplaySources(unittest.TestCase):
    def case(self, tail="filled"):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        data = c.archived(db, tail)
        db.execute("PRAGMA query_only=ON")
        return db, data, data["current"]["portfolio"]["view"]

    def test_same_security_new_and_old_follow_separate_decisions(self):
        for tail in ("filled", "open", "cancel", "old-open", "old-cancel"):
            with self.subTest(tail=tail):
                db, data, snapshot = self.case(tail)
                result = c.read(db, data)
                view = workspace(snapshot)
                reply = view.query("execution")
                self.assertEqual(reply, view.export("execution"))
                self.assertEqual(reply["status"], "available")
                for row in reply["items"]:
                    if row["order_id"] == c.KEY:
                        expected = result["prior_orders"][c.KEY]
                        self.assertEqual(row["decision_run_id"], "prior-run")
                        self.assertEqual(row["decision_sha256"], expected["link"]["decision_sha256"])
                        self.assertNotEqual(row["target_id"], result["delivery"]["target_id"])
                    else:
                        expected = result["current_orders"][row["order_id"]]
                        self.assertEqual(row["decision_run_id"], "run1")
                        self.assertEqual(row["decision_sha256"], digest(data["current"]["portfolio"]["decision"]))
                    self.assertEqual(row["target_id"], expected["target_id"])
                selected = view.export("execution", filters={"decision_run_id": "prior-run"})
                self.assertEqual([r["fill_id"] for r in selected["items"]], ["f3"])
                self.assertEqual(selected, view.query("execution", filters={"decision_run_id": "prior-run"}))

    def test_reproduce_relabelled_old_order(self):
        db, data, snapshot = self.case()
        rows = snapshot["pages"]["execution"]
        rows[2]["target_id"] = rows[1]["target_id"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_CARRIED_AS_CURRENT"):
            c.read(db, data)

    def test_correct_target_wrong_prior_batch_or_receipt(self):
        for key, value in (("decision_run_id", "unrelated"), ("decision_sha256", "0"*64),
                           ("order_sha256", "0"*64), ("target_id", "another")):
            with self.subTest(key=key):
                db, data, snapshot = self.case()
                snapshot["pages"]["execution"][2][key] = value
                with self.assertRaisesRegex(ValueError, "DISPLAY_PRIOR_DECISION"):
                    c.read(db, data)

    def test_even_consistent_forged_split_rejected(self):
        db, data, snapshot = self.case()
        for row in snapshot["pages"]["execution"]:
            if row["order_id"] == "order-S-sec2":
                row["decision_sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "DISPLAY_EXECUTION_TARGET"):
            c.read(db, data)

    def test_different_receipts_for_parts_of_one_order(self):
        _, _, snapshot = self.case()
        snapshot["pages"]["execution"][-1]["decision_sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "DISPLAY_SPLIT_DECISION"):
            workspace(snapshot)

    def test_same_fill_twice_under_different_record_ids(self):
        _, _, snapshot = self.case()
        rows = snapshot["pages"]["execution"]
        rows.append(dict(rows[0], record_id="another"))
        with self.assertRaisesRegex(ValueError, "DISPLAY_DUPLICATE_FILL"):
            workspace(snapshot)

    def test_source_pin_is_ledger_event_not_current_decision(self):
        db, data, snapshot = self.case()
        row = snapshot["pages"]["execution"][2]
        row["source_sha256"] = row["decision_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_FILL_SOURCE"):
            c.read(db, data)

    def test_legacy_rows_without_evidence_do_not_export_unverified_targets(self):
        snapshot = pf.combined_pages()["view"]
        snapshot["pages"]["execution"][0]["missing_reason"] = None
        original = digest(snapshot)
        view = workspace(snapshot)
        page = view.query("execution")
        self.assertEqual(view.export("execution"), page)
        self.assertEqual(digest(snapshot), original)
        self.assertEqual(page["status"], "partial")
        self.assertIn(MISSING, page["gaps"])
        self.assertTrue(all("target_id" not in r for r in page["items"]))
        self.assertIn("原决策待核", render(page))

    def test_missing_archive_shows_only_actual_ledger_facts(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        current = net.fixture(db, True)
        args = current["portfolio"]
        r = net.verify(db, current)
        self.assertEqual(r["missing_prior_admissions"], [c.KEY])
        view = workspace(args["view"])
        record = view.export("execution", record_id="f3")
        self.assertEqual(record["status"], "partial")
        self.assertEqual(record["items"][0]["notional"], "20.00")
        self.assertFalse(set(SOURCE_KEYS) & record["items"][0].keys())
        self.assertEqual(view.query("execution", record_id="f2")["status"], "available")
        self.assertIn("未核实原始决策", render(record))

    def test_no_mixed_partial_claim(self):
        _, _, snapshot = self.case()
        del snapshot["pages"]["execution"][2]["order_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_INCOMPLETE_DECISION"):
            workspace(snapshot)

    def test_repeated_current_order_is_not_an_old_reservation(self):
        _, data, _ = self.case()
        portfolio = data["current"]["portfolio"]
        old = data["prior"]["prior-run"]["risk"]["orders"][0]
        portfolio["risk"]["orders"].insert(0, old)
        with self.assertRaisesRegex(ValueError, "DISPLAY_REUSED_ORDER"):
            execution_rows(portfolio["inputs"], portfolio["risk"], portfolio["decision"], prior=data["prior"])

    def test_actual_formatter_marks_old_order_and_escapes_identifier(self):
        _, _, snapshot = self.case()
        snapshot["pages"]["execution"][2]["label"] = "<img src=x>"
        html = render(workspace(snapshot).query("execution"))
        self.assertIn("&lt;img src=x&gt; · 期初挂单 · 买入 2 股 · 成交 f3", html)
        self.assertIn("本期委托 · 买入 2 股 · 成交 f2", html)
        self.assertIn("原决策批次</dt><dd>prior-run", html)
        self.assertNotIn("<img src=x>", html)
