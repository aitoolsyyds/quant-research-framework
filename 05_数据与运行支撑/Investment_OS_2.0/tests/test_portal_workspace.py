"""D00-09 isolated, hand-authored projections. No history or application imports."""

from copy import deepcopy
from hashlib import sha256
import json
import unittest

from domains.control.contracts import digest
from domains.portal.workspace import PAGES, Workspace, WorkspaceError


VALUED = "2025-01-02T21:00:00Z"
PUBLISHED = "2025-01-02T22:00:00Z"
VERIFIED = "2025-01-02T22:05:00Z"
LATER = "2025-01-03T00:00:00Z"


def row(key, **fields):
    return dict(record_id=key, available_at=PUBLISHED, source_ref="fixture/" + key, **fields)


def original():
    config = dict(config_id="cfg-1", account_id="acct-1", strategy_id="long", currency="USD",
                  status="effective", effective_at="2025-01-01T00:00:00Z", budget="1234.50",
                  risk_preference="低波动", max_order_qty="3", max_positions=7, max_drawdown_pct="12")
    pages = {
        "overview": [row("summary", nav="1230.00")],
        "opportunities": [row("op-1", card_id="card-1", path="value", decision="watch"),
                          row("op-2", card_id="card-2", path="short_term", decision="expired")],
        "research": [row("card-1", instrument_id="id-1", decision="watch", evidence_ids=["filing-1"])],
        "macro": [],
        "factors": [row("score-1", factor_id="f-1", score="0.80")],
        "quant": [],
        "portfolio": [row("target-1", target_id="t-1", instrument_id="id-1", target_qty="3")],
        "risk": [row("risk-1", target_id="t-1", decision="hold")],
        "execution": [row("fill-1", instrument_id="id-2", order_id="ord-2", event_seq=4, event_at=VALUED)],
        "holdings": [row("book-1", quantity="2", instrument_id="id-2", event_seq=4, cash="1010.00")],
        "performance": [row("report-1", report_id="report-1", closing_nav="1230.00", fees="1.00")],
        "evolution": [],
        "infrastructure": [row("task-1", task_id="job-1", status="paused", dependency="input-1")],
    }
    return dict(run_id="RUN-01", source_run_id="exec-01", mode="trial", scope="synthetic_only",
                account_id="acct-1", strategy_id="long", source_ref="fixture/run/01", currency="USD",
                config_id="cfg-1", config_sha256=digest(config), config=config,
                ledger_id="ledger-1", ledger_snapshot_sha256=digest(["cut", 4]),
                source_ledger_sha256=digest(["original", 4]), event_upper_seq=4, report_id="report-1",
                valuation_at_utc=VALUED, published_at=PUBLISHED, pages=pages)


def correction(**changes):
    return dict(dict(run_id="RUN-01", account_id="acct-1", config_id="cfg-1", report_id="report-2",
                     supersedes="report-1", available_at=LATER, ledger_id="ledger-2", event_upper_seq=5,
                     ledger_snapshot_sha256=digest(["cut", 5]), source_ref="fixture/revision/2"), **changes)


class PortalWorkspaceTests(unittest.TestCase):
    def setUp(self):
        self.snapshot = original()
        self.pin = digest(self.snapshot)

    def open(self, **overrides):
        args = dict(run_id="RUN-01", account_id="acct-1", now=LATER, expected_sha256=self.pin,
                    permissions={"read", "export"}, last_verified_at=VERIFIED)
        args.update(overrides)
        return Workspace(self.snapshot, **args)

    def check_error(self, status, call, *args, **kwargs):
        with self.assertRaises(WorkspaceError) as error:
            call(*args, **kwargs)
        self.assertEqual(error.exception.status, status)
        return error.exception

    def test_D00_09_ok(self):
        view = self.open(clickup={"task_id": "fixture-1", "status": "paused"})
        export = view.export()
        self.assertEqual(tuple(export["pages"]), PAGES)
        self.assertEqual(len(set(PAGES)), 15)
        self.assertEqual(export["binding"]["config_id"], "cfg-1")
        settings, = view.query("personal")["items"]
        self.assertEqual((settings["budget"], settings["currency"], settings["risk_preference"],
                          settings["max_drawdown_pct"]), ("1234.50", "USD", "低波动", "12"))
        self.assertEqual(settings["source_sha256"], self.snapshot["config_sha256"])
        opportunity, = view.query("opportunities", filters={"path": "value"})["items"]
        card, = view.query("research", record_id=opportunity["card_id"])["items"]
        self.assertEqual(card["evidence_ids"], ["filing-1"])
        self.assertEqual(view.query("holdings")["items"][0]["quantity"], "2")
        self.assertEqual(view.query("performance")["items"][0]["closing_nav"], "1230.00")
        tasks = view.query("infrastructure")
        self.assertEqual(tasks["clickup"]["task_url"], "https://app.clickup.com/t/fixture-1")
        self.assertEqual(tasks["items"][0]["status"], "paused")
        for page in PAGES:
            with self.subTest(page=page):
                result = view.query(page)
                self.assertEqual(result["binding"], export["binding"])
                self.assertEqual(result, export["pages"][page])
                self.assertEqual(result, view.export(page))
                self.assertTrue(result["read_only"])
        self.assertEqual(json.loads(json.dumps(export)), export)

    def test_D00_09_error(self):
        limited = dict(status="rate_limited", task_id="fixture-1", last_verified_at=VERIFIED,
                       pending_ref="memory/pending/1", synced=True, business_complete=True)
        before = deepcopy(limited)
        workspace = self.open(clickup=limited)
        page = workspace.export("infrastructure")
        self.assertEqual(page["clickup"], dict(task_id="fixture-1", task_url="https://app.clickup.com/t/fixture-1",
                         status="pending_sync", reason="rate_limited", pending_ref="memory/pending/1",
                         last_verified_at=VERIFIED))
        self.assertEqual(page["items"][0]["status"], "paused")
        self.assertEqual(limited, before)
        del limited["pending_ref"]
        self.assertIsNone(self.open(clickup=limited).query("infrastructure")["clickup"]["pending_ref"])
        self.check_error(409, self.open, clickup=dict(limited, status="synced"))

    def test_D00_09_acceptance(self):
        self.snapshot["gaps"] = {"performance": ["BENCHMARK_MISSING"]}
        self.pin = digest(self.snapshot)
        archive = {self.pin: deepcopy(self.snapshot)}
        before = self.open(now=VERIFIED).export()
        self.snapshot["config"].update(config_id="cfg-2", budget="8000.00", risk_preference="高波动")
        self.snapshot.update(config_id="cfg-2", config_sha256=digest(self.snapshot["config"]),
                             report_id="report-2", event_upper_seq=5, ledger_id="ledger-2")
        self.check_error(409, self.open)
        self.snapshot = archive[self.pin]
        after = self.open(corrections=[correction()]).export()
        self.assertEqual(before["binding"], after["binding"])
        self.assertEqual(after["binding"]["report_id"], "report-1")
        self.assertEqual(after["binding"]["event_upper_seq"], 4)
        for page in ("personal", "holdings", "risk", "performance"):
            self.assertEqual(after["pages"][page]["items"], before["pages"][page]["items"])
        self.assertEqual(after["pages"]["performance"]["status"], "partial")
        self.assertEqual(after["pages"]["performance"]["last_verified_at"], VERIFIED)
        self.assertEqual(after["corrections"][0]["source_ref"], "fixture/revision/2")
        self.assertEqual(after["corrections"][0]["event_upper_seq"], 5)
        self.assertEqual(self.open(now=VERIFIED, corrections=[correction()]).export()["corrections"], [])

    def test_page_missing_empty_filtered_and_partial_are_distinct(self):
        view = self.open()
        self.assertIsNone(view.query("data")["items"])
        self.assertEqual(view.query("data")["status"], "gap")
        self.assertEqual(view.query("macro")["status"], "empty")
        self.assertEqual(view.query("macro")["items"], [])
        self.assertEqual(view.query("research", record_id="unknown")["reason"], "NO_MATCH")
        selection = dict(filters={"path": "value"}, record_id="op-1")
        self.assertEqual(view.query("opportunities", **selection), view.export("opportunities", **selection))
        self.assertEqual(view.export("opportunities", **selection)["items"], self.snapshot["pages"]["opportunities"][:1])
        unverified = self.open(last_verified_at=None).query("overview")
        self.assertIsNone(unverified["last_verified_at"])
        self.assertEqual(unverified["status"], "partial")

    def test_forbidden_read_and_export_fail_closed(self):
        for grants in (None, set(), {"export"}, "read"):
            self.check_error(403, self.open, permissions=grants, service_available=False)
        view = self.open(permissions={"read"})
        self.assertEqual(view.query("overview")["status"], "available")
        self.check_error(403, view.export)
        self.check_error(403, view.export, "holdings")

    def test_service_failure_and_unknown_run_are_not_empty_books(self):
        self.snapshot = None
        self.assertEqual(self.check_error(503, self.open, service_available=False).last_verified_at, VERIFIED)
        self.check_error(404, self.open)

    def test_invalid_queries(self):
        view = self.open()
        self.check_error(400, view.query, "run")
        self.check_error(400, view.query, "portfolio", record_id="")
        self.check_error(400, view.query, "holdings", filters={"account_id": "acct-2"})
        self.check_error(400, view.export, filters={"status": "paused"})
        self.check_error(400, self.open, now="2025-01-04T01:00:00")
        self.check_error(400, self.open, now="2025-01-02T22:00:00+01:60")

    def test_crossed_scope_and_revised_inputs_rejected(self):
        self.check_error(409, self.open, run_id="RUN-02")
        self.check_error(409, self.open, account_id="acct-2")
        for key in ("config_id", "ledger_id", "event_upper_seq", "report_id", "source_ledger_sha256"):
            with self.subTest(key=key):
                self.snapshot = original()
                self.snapshot[key] = 5 if key == "event_upper_seq" else "revised"
                self.check_error(409, self.open)
        for field, value in (("status", "draft"), ("account_id", "other"), ("budget", "0.00"),
                             ("effective_at", LATER), ("currency", "CAD")):
            self.snapshot = original()
            self.snapshot["config"][field] = value
            self.snapshot["config_sha256"] = digest(self.snapshot["config"])
            self.check_error(409, self.open, expected_sha256=digest(self.snapshot))
        self.snapshot = original()
        self.snapshot["config"]["budget"] = "2"
        self.check_error(409, self.open, expected_sha256=digest(self.snapshot))

    def test_bad_rows_rejected_even_with_fresh_pin(self):
        for key, value in (("run_id", "other"), ("account_id", "foreign"), ("report_id", "report-2"),
                           ("config_id", "cfg-2"), ("ledger_id", "ledger-2"), ("event_seq", True),
                           ("event_seq", 5), ("event_at", PUBLISHED), ("available_at", LATER),
                           ("seq", 9), ("source_ledger_id", "foreign"), ("snapshot_digest", "changed"),
                           ("source_ref", ""), ("source_sha256", "bad"), ("record_id", None)):
            with self.subTest(field=key):
                self.snapshot = original()
                self.snapshot["pages"]["execution"][0][key] = value
                self.check_error(409, self.open, expected_sha256=digest(self.snapshot))
        self.snapshot = original()
        self.snapshot["pages"]["holdings"] *= 2
        self.check_error(409, self.open, expected_sha256=digest(self.snapshot))

    def test_correction_requires_monotone_link_to_same_run(self):
        for field, value in (("supersedes", "other"), ("report_id", "report-1"), ("event_upper_seq", 3),
                             ("available_at", PUBLISHED), ("source_ref", ""), ("account_id", "other"),
                             ("run_id", "different"), ("config_id", "cfg-2"), ("config_sha256", digest("old")),
                             ("strategy_id", "short"), ("source_run_id", "exec-02")):
            self.check_error(409, self.open, corrections=[correction(**{field: value})])
        self.check_error(409, self.open, corrections=[correction(), correction()])

    def test_no_preview_or_draft_overlay(self):
        for key, value in (("mode", "demo"), ("status", "preview"), ("status", "draft")):
            self.snapshot = original()
            self.snapshot[key] = value
            self.check_error(409, self.open, expected_sha256=digest(self.snapshot))
        self.snapshot = original()
        self.snapshot["pages"]["personal"] = [row("other", budget="5000")]
        self.check_error(409, self.open, expected_sha256=digest(self.snapshot))

    def test_config_must_be_effective_at_start_not_just_publication(self):
        self.snapshot["started_at"] = VALUED
        config = self.snapshot["config"]
        for field, value in (("effective_at", PUBLISHED), ("expires_at", VALUED), ("mode", "actual_planning")):
            self.snapshot["config"] = dict(config, **{field: value})
            self.snapshot["config_sha256"] = digest(self.snapshot["config"])
            self.check_error(409, self.open, expected_sha256=digest(self.snapshot))
        config.update(effective_at=VALUED, expires_at=LATER)
        self.snapshot.update(config=config, config_sha256=digest(config))
        view = self.open(expected_sha256=digest(self.snapshot))
        self.assertEqual(view.query("personal")["status"], "expired")
        self.assertEqual(view.query("performance")["status"], "available")

    def test_missing_pages_and_observed_empty_lists(self):
        self.snapshot["pages"] = {}
        absent = self.open(expected_sha256=digest(self.snapshot))
        self.snapshot["pages"] = {key: [] for key in PAGES if key != "personal"}
        empty = self.open(expected_sha256=digest(self.snapshot))
        for page in PAGES:
            with self.subTest(page=page):
                if page == "personal":
                    self.assertEqual(absent.query(page), absent.export(page))
                    self.assertEqual(empty.query(page, record_id="cfg-2")["status"], "empty")
                else:
                    self.assertEqual(absent.query(page)["status"], "gap")
                    self.assertEqual(empty.query(page)["status"], "empty")
                    self.assertEqual(empty.export(page)["items"], [])

    def test_missing_evidence_is_not_replaced(self):
        del self.snapshot["config"]["risk_preference"]
        self.snapshot["config_sha256"] = digest(self.snapshot["config"])
        self.snapshot["pages"]["factors"][0].update(score=None, missing_reason="NO_COVERAGE")
        self.snapshot["gaps"] = {"data": ["SNAPSHOT_MISSING"]}
        view = self.open(expected_sha256=digest(self.snapshot))
        self.assertEqual(view.query("personal")["gaps"], ["MISSING_RISK_PREFERENCE"])
        self.assertNotIn("risk_preference", view.query("personal")["items"][0])
        self.assertEqual(view.query("data")["reason"], "SNAPSHOT_MISSING")
        score = view.export("factors")
        self.assertEqual(score["status"], "partial")
        self.assertEqual(score["gaps"], ["NO_COVERAGE"])
        self.assertIsNone(score["items"][0]["score"])

    def test_expiry_is_exclusive_and_compares_instants(self):
        self.snapshot["expires_at"] = "2025-01-03T11:00:00+11:00"
        self.pin = digest(self.snapshot)
        self.assertEqual(self.open(now=VERIFIED).query("overview")["status"], "available")
        self.assertEqual(self.open().query("overview")["status"], "expired")
        self.check_error(404, self.open, now=VALUED, last_verified_at=None)
        self.check_error(409, self.open, now=PUBLISHED)
        self.check_error(409, self.open, last_verified_at=VALUED)

    def test_projection_and_inputs_are_detached(self):
        before = deepcopy(self.snapshot)
        view = self.open()
        result = view.query("research")
        result["items"][0]["evidence_ids"].clear()
        result["binding"]["account_id"] = "changed"
        self.assertEqual(before, self.snapshot)
        self.snapshot["pages"]["research"][0]["evidence_ids"].append("late")
        self.snapshot["config"]["risk_preference"] = "changed"
        self.assertEqual(view.export("research")["items"][0]["evidence_ids"], ["filing-1"])
        self.assertEqual(view.query("personal")["items"][0]["risk_preference"], "低波动")

    def test_legacy_pin_and_credential_exclusion(self):
        config = self.snapshot["config"]
        config["confirmation"] = {"access_token": "not-for-display"}
        self.snapshot["config_sha256"] = sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        self.snapshot["pages"]["infrastructure"][0]["environment"] = {"password": "not-for-display"}
        self.pin = digest(self.snapshot)
        self.assertNotIn("not-for-display", json.dumps(self.open().export()))
        for text in ("Bearer example", "https://user:pwd@example.org", "/read?token=example"):
            self.snapshot["pages"]["research"][0]["source_ref"] = text
            error = self.check_error(409, self.open, expected_sha256=digest(self.snapshot))
            self.assertNotIn(text, str(error))


class OrderEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.snapshot = original()
        self.rows = self.snapshot["pages"]["execution"]
        self.order = self.rows[0]
        self.source = dict(target_id="original-target", decision_run_id="prior-run",
                           decision_sha256=digest("prior-decision"), order_sha256=digest("ord-2"))

    def read(self):
        return Workspace(self.snapshot, run_id="RUN-01", account_id="acct-1", now=LATER,
                         expected_sha256=digest(self.snapshot), permissions={"read", "export"},
                         last_verified_at=VERIFIED)

    def test_unverified_target_hidden_before_first_fill(self):
        self.order.update(target_id="unverified-target", state="open")
        before = deepcopy(self.snapshot)
        view = self.read()
        for key in (None, self.order["record_id"]):
            page = view.query("execution", record_id=key)
            self.assertEqual(view.export("execution", record_id=key), page)
            self.assertEqual(page["status"], "partial")
            self.assertIn("ORDER_DECISION_NOT_VERIFIED", page["gaps"])
            self.assertNotIn("target_id", page["items"][0])
            self.assertEqual(page["items"][0]["order_id"], "ord-2")
        self.assertEqual(self.snapshot, before)

    def test_open_order_with_only_facts_is_not_a_verified_decision(self):
        page = self.read().export("execution")
        self.assertIn("ORDER_DECISION_NOT_VERIFIED", page["gaps"])
        self.assertEqual(page["items"][0]["event_seq"], 4)

    def test_incomplete_source_rejected_even_without_fill_id(self):
        for field in self.source.keys() - {"target_id"}:
            with self.subTest(field=field):
                self.order.update(self.source)
                del self.order[field]
                with self.assertRaisesRegex(WorkspaceError, "DISPLAY_INCOMPLETE_DECISION"):
                    self.read()

    def test_strategy_alone_cannot_authenticate_an_open_order(self):
        self.order.update(origin_strategy_id="unverified", route="joint")
        with self.assertRaisesRegex(WorkspaceError, "DISPLAY_UNVERIFIED_STRATEGY"):
            self.read()

    def test_cannot_attach_decision_to_an_unidentified_order(self):
        self.order.update(self.source)
        del self.order["order_id"]
        with self.assertRaises(WorkspaceError) as caught:
            self.read()
        self.assertEqual(caught.exception.status, 409)

    def test_order_and_fill_must_agree_in_either_sequence(self):
        self.order.update(self.source)
        self.rows.append(dict(self.order, record_id="fill-2", fill_id="f2", target_id="new-target"))
        for _ in range(2):
            with self.assertRaisesRegex(WorkspaceError, "DISPLAY_SPLIT_DECISION"):
                self.read()
            self.rows.reverse()

    def test_matching_pre_fill_and_fill_evidence_remain_visible(self):
        self.order.update(self.source)
        self.rows.append(dict(self.order, record_id="fill-2", fill_id="f2"))
        page = self.read().export("execution")
        self.assertEqual(page["status"], "available")
        self.assertEqual([r["target_id"] for r in page["items"]], ["original-target"] * 2)
