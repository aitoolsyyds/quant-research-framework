"""D00-12. Handwritten evidence only. No files, services, jobs or account."""
import hashlib
import json
import unittest
from copy import deepcopy

from domains.acceptance.acceptance import trace_chain


def digest(value):
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def at(minute):
    return f"2025-02-03T10:{minute:02d}:00-05:00"


def fixture(route="joint", scope="synthetic_only", *, unfilled=False):
    binding = dict(schema_version="1.0.0", run_id="run-1", account_id="acct", position_id="P0",
                   config_id="policy-7", config_version="v7", code_version="rev-5",
                   instrument_id="permanent-8", currency="USD", mode="trial", route=route, scope=scope)
    rows = {}

    def add(stage, minute, parents=(), **data):
        rows[stage] = dict(binding, stage=stage, record_id="id-" + stage, source_ref="fixture/" + stage,
                           source_version="v7", as_of=at(minute), available_at=at(minute),
                           status="sealed", parents=dict.fromkeys(parents), data=data)

    add("data", 0, published_at=at(1), read_at=at(2), records_digest=digest("原始资料"), rule_version="v3")
    rows["data"]["available_at"] = "2025-02-03T15:01:00Z"
    add("policy", 0, status="effective", valid_until=at(55))
    old = {"long": 4, "short": 3}
    add("opening", 1, positions=old, cash_cents=100000, event_upper_seq=10)
    signals = []
    if route != "research":
        add("score", 3, ("data", "policy"), score="-0.05", valid_until=at(40))
        signals.append("score")
    if route != "quant":
        add("judgment", 4, ("data", "policy"), decision="candidate", valid_until=at(40))
        signals.append("judgment")
    target = {"long": 6, "short": 0} if unfilled else {"long": 14, "short": 3}
    add("target", 5, signals + ["opening", "policy"], positions=target, target_qty=6 if unfilled else 17,
        earliest_execution_at=at(8), valid_until=at(35))
    add("risk", 6, ["target"], target_id="id-target", decision="allow")
    add("order", 7, ["risk"], target_id="id-target", seq=11, side="SELL" if unfilled else "BUY",
        qty=1 if unfilled else 10)
    fill = dict(fill_id="F", seq=12, occurred_at=at(8), status="confirmed", price_basis="raw",
                qty=4, price_cents=1000, fee_cents=30)
    add("execution", 9, ["order"], order_id="id-order", fills=[] if unfilled else [fill],
        event_upper_seq=11 if unfilled else 12)
    add("ledger", 10, ["execution"], positions=dict(old) if unfilled else {"long": 8, "short": 3},
        fees_cents=0 if unfilled else 30, cash_cents=100000 if unfilled else 95970,
        mark_price_cents=1000, fill_ids=[] if unfilled else ["F"], event_upper_seq=11 if unfilled else 12)
    add("report", 11, ["ledger"], ledger_id="id-ledger", event_upper_seq=11 if unfilled else 12,
        nav_cents=107000 if unfilled else 106970, fees_cents=0 if unfilled else 30)
    return binding, rows


def request(binding, rows):
    # Independent fixture builder. Re-pin malformed inputs to exercise semantic checks.
    rows = deepcopy(rows)
    pins = {}
    for key, row in rows.items():
        for name, link in row["parents"].items():
            if link is None:
                parent = rows[name]
                row["parents"][name] = dict(record_id=parent["record_id"],
                                            source_version=parent["source_version"], digest=pins[name])
        pins[key] = digest(row)
    return dict(records=list(rows.values()), trusted=dict(binding=binding, pins=pins), as_of=at(30))


def with_reviews(req):
    # All claims, including the deliberately overreaching business claim, are test doubles.
    trusted = req["trusted"]
    version = digest(trusted)
    binding = trusted["binding"]
    previous = None
    req["reviews"], trusted["reviews"] = [], {}
    for minute, level in enumerate(("design", "implementation", "technical", "business"), 12):
        review = dict(level=level, run_id=binding["run_id"], scope=binding["scope"],
                      source_ref="test-review/" + level, source_version="1", verified_at=at(minute),
                      expected="matched", actual="matched", differences=[], status="passed",
                      input_digest=version, parent_digest=previous)
        req["reviews"].append(review)
        trusted["reviews"][level] = previous = digest(review)
    req["authorization"] = dict(decision_id="test-only", revision=2, event_id="test-control",
                                actor="test-double", source_sha256=digest("test-decision"),
                                subject="acct", scope="D00-12", object_id=binding["run_id"],
                                object_version=version, disposition="grant", issued_at=at(0),
                                valid_from=at(1), expires_at=at(31))
    trusted["authorization"] = digest(req["authorization"])
    return req


class AcceptanceTests(unittest.TestCase):
    def test_D00_12_ok(self):
        for route in ("joint", "research", "quant"):
            with self.subTest(route=route):
                req = with_reviews(request(*fixture(route)))
                before = deepcopy(req)
                result = trace_chain(**req)
                self.assertEqual(req, before)
                self.assertEqual(result["chain_status"], "passed")
                self.assertEqual(result["issues"], [])
                self.assertEqual(result["covered"], result["required"])
                self.assertEqual("score" in result["covered"], route != "research")
                self.assertEqual("judgment" in result["covered"], route != "quant")
                self.assertEqual([r["status"] for r in result["grades"].values()],
                                 ["passed", "passed", "passed", "unverified"])
                self.assertFalse(result["execution_eligible"])
                req["records"].reverse()
                self.assertEqual(trace_chain(**req), result)
                req["records"].append(deepcopy(req["records"][2]))
                replay = trace_chain(**req)
                self.assertEqual(replay["duplicates"], ["execution"])
                self.assertEqual(replay["trace"], result["trace"])
                self.assertEqual(replay["grades"], result["grades"])
        binding, rows = fixture(unfilled=True)
        result = trace_chain(**request(binding, rows))
        self.assertEqual(result["chain_status"], "passed")
        self.assertEqual(result["trace"][1]["data"]["positions"], {"long": 4, "short": 3})
        rows["ledger"]["data"]["positions"] = {"long": 6, "short": 1}
        self.assertEqual(trace_chain(**request(binding, rows))["issues"][0]["reason"], "UNSUPPORTED_TRANSFER")

    def test_D00_12_error(self):
        complete = request(*fixture())
        for i, row in enumerate(complete["records"]):
            with self.subTest(missing=row["stage"]):
                req = deepcopy(complete)
                req["records"].pop(i)
                result = trace_chain(**req)
                self.assertEqual(result["chain_status"], "partial")
                self.assertEqual(len(result["required"]), 11)
                self.assertNotIn("report", result["covered"])
                self.assertEqual(result["issues"][0]["stage"], row["stage"])
                if row["stage"] == "risk":
                    self.assertIn("target", result["covered"])
                    self.assertNotIn("target", [s["stage"] for s in result["trace"]])
                    self.assertEqual(result["issues"][1]["parents"], ["risk"])
        self.assertEqual(trace_chain(**dict(complete, records=[]))["chain_status"], "unverified")
        no_pin = deepcopy(complete)
        del no_pin["trusted"]["pins"]["judgment"]
        result = trace_chain(**no_pin)
        self.assertEqual(result["chain_status"], "partial")
        self.assertIn("score", result["covered"])
        self.assertNotIn("target", result["covered"])
        self.assertEqual(result["issues"][0]["reason"], "MISSING:judgment")
        binding, rows = fixture()
        del rows["target"]["parents"]["judgment"]
        result = trace_chain(**request(binding, rows))
        self.assertEqual(result["chain_status"], "partial")
        self.assertNotIn("target", result["covered"])
        self.assertNotIn("target", [item["stage"] for item in result["trace"]])
        for stage, changes, reason in (
            ("score", {"run_id": "other"}, "RUN_OR_VERSION_CONFLICT"),
            ("data", {"instrument_id": "ticker-reused"}, "RUN_OR_VERSION_CONFLICT"),
            ("risk", {"account_id": "other"}, "RUN_OR_VERSION_CONFLICT"),
            ("target", {"scope": "real"}, "RUN_OR_VERSION_CONFLICT"),
            ("ledger", {"config_version": "v2"}, "RUN_OR_VERSION_CONFLICT"),
            ("policy", {"source_version": "v2"}, "POLICY_VERSION_OR_WINDOW"),
            ("opening", {"record_id": "id-policy"}, "DUPLICATE_RECORD_ID"),
            ("judgment", {"available_at": at(6)}, "PARENT_NOT_AVAILABLE"),
            ("data", {"available_at": "2025-02-03T10:01:00"}, "INVALID_TIME"),
            ("data", {"data.read_at": at(4)}, "DATA_NOT_READ"),
            ("score", {"status": "error"}, "ERROR_EVIDENCE"),
            ("target", {"data.earliest_execution_at": at(5)}, "EXECUTION_WINDOW"),
            ("target", {"data.target_qty": 16}, "TARGET_MISMATCH"),
            ("judgment", {"data.decision": "watch"}, "NOT_A_CANDIDATE"),
            ("risk", {"data.decision": "reject"}, "RISK_NOT_CLEARED"),
            ("order", {"data.qty": True}, "INVALID_UNITS"),
            ("order", {"data.seq": 9}, "EVENT_SEQUENCE_GAP"),
            ("order", {"data.side": "SELL"}, "ORDER_MISMATCH"),
            ("execution", {"data.order_id": "other"}, "ORDER_MISMATCH"),
            ("execution", {"data.event_upper_seq": 13}, "EVENT_CUTOFF"),
            ("ledger", {"data.fill_ids": []}, "LEDGER_EVENTS"),
            ("ledger", {"data.cash_cents": 95971}, "CASH_OR_FEES"),
            ("ledger", {"data.positions": {"long": 14, "short": 3}}, "POSITION_MISMATCH"),
            ("report", {"data.nav_cents": 107000}, "REPORT_AMOUNTS"),
            ("report", {"data.event_upper_seq": 11}, "REPORT_CUTOFF"),
            ("report", {"available_at": at(31)}, "EVIDENCE_TIME"),
        ):
            with self.subTest(stage=stage, changes=changes):
                binding, rows = fixture()
                for key, value in changes.items():
                    if key.startswith("data."):
                        rows[stage]["data"][key[5:]] = value
                    else:
                        rows[stage][key] = value
                result = trace_chain(**request(binding, rows))
                self.assertEqual(result["chain_status"], "failed")
                self.assertIn(reason, [r["reason"] for r in result["issues"]])
        for changes, reason in ((dict(seq=14), "EVENT_SEQUENCE_GAP"),
                                (dict(occurred_at=at(7)), "FILL_TIME"),
                                (dict(occurred_at=at(10)), "FILL_TIME"),
                                (dict(status="unknown"), "UNCONFIRMED_FILL"),
                                (dict(qty=11), "OVERFILL")):
            with self.subTest(fill=changes):
                binding, rows = fixture()
                rows["execution"]["data"]["fills"][0].update(changes)
                result = trace_chain(**request(binding, rows))
                self.assertEqual(result["issues"][0]["reason"], reason)
        binding, rows = fixture()
        fills = rows["execution"]["data"]["fills"]
        fills.append(deepcopy(fills[0]))
        self.assertEqual(trace_chain(**request(binding, rows))["issues"][0]["reason"], "DUPLICATE_FILL")
        conflicting = deepcopy(complete)
        conflicting["records"].append(dict(conflicting["records"][-1], status="failed"))
        result = trace_chain(**conflicting)
        self.assertEqual(result["chain_status"], "failed")
        self.assertEqual(len(result["issues"][0]["evidence"]), 2)
        complete["records"][-1]["data"]["nav_cents"] += 1
        self.assertEqual(trace_chain(**complete)["issues"][0]["reason"], "PIN_MISMATCH")

    def test_D00_12_acceptance(self):
        binding, rows = fixture(scope="isolated")
        # A planning-mode label and a matching test authorization cannot upgrade isolated data.
        binding["mode"] = "actual_planning"
        for row in rows.values():
            row["mode"] = "actual_planning"
        req = with_reviews(request(binding, rows))
        result = trace_chain(**req)
        history = {row["stage"]: row for row in result["trace"]}
        self.assertEqual(list(history)[:6], ["report", "ledger", "execution", "order", "risk", "target"])
        self.assertEqual(history["report"]["data"]["nav_cents"], 106970)
        self.assertEqual(history["judgment"]["data"]["decision"], "candidate")
        self.assertEqual(history["data"]["data"]["records_digest"], digest("原始资料"))
        for row in history.values():
            for stage, link in row["parents"].items():
                self.assertEqual(link, {k: history[stage][k] for k in link})
        self.assertEqual(result["grades"]["business"]["reason"], "NON_BUSINESS_SCOPE")
        interrupted = deepcopy(req)
        event = interrupted["records"].pop(-3)
        partial = trace_chain(**interrupted)
        self.assertEqual(partial["grades"]["technical"]["status"], "partial")
        self.assertNotIn("report", partial["covered"])
        interrupted["records"].extend([event, deepcopy(event)])
        recovered = trace_chain(**interrupted)
        self.assertEqual(recovered["trace"], result["trace"])
        self.assertEqual(recovered["duplicates"], ["execution"])
        history["ledger"]["data"]["positions"].clear()
        self.assertEqual(trace_chain(**req)["chain_status"], "passed")
        broken = deepcopy(req)
        report = broken["records"][-1]
        report["parents"]["ledger"]["source_version"] = "other"
        broken["trusted"]["pins"]["report"] = digest(report)
        result = trace_chain(**broken)
        self.assertEqual(result["issues"][0]["reason"], "BROKEN_LINK")
        self.assertFalse(result["trace"])
        missing = deepcopy(req)
        missing["reviews"].pop(1)
        self.assertEqual(trace_chain(**missing)["grades"]["technical"]["reason"], "PARENT_NOT_PASSED")
        for changes, reason in ((dict(object_id="other"), "AUTHORIZATION_SCOPE"),
                                (dict(object_version="superseded"), "AUTHORIZATION_SCOPE"),
                                (dict(event_id="fixture/report"), "AUTHORIZATION_NOT_INDEPENDENT"),
                                (dict(source_sha256=digest("原始资料")), "AUTHORIZATION_NOT_INDEPENDENT"),
                                (dict(disposition="revoke"), "AUTHORIZATION_INACTIVE"),
                                (dict(expires_at=at(30)), "AUTHORIZATION_INACTIVE")):
            case = deepcopy(req)
            case["authorization"].update(changes)
            case["trusted"]["authorization"] = digest(case["authorization"])
            self.assertEqual(trace_chain(**case)["grades"]["business"]["reason"], reason)
        unpinned = deepcopy(req)
        unpinned["authorization"]["revision"] += 1
        self.assertEqual(trace_chain(**unpinned)["grades"]["business"]["reason"], "AUTHORIZATION_PIN")
        del unpinned["trusted"]["authorization"]
        self.assertEqual(trace_chain(**unpinned)["grades"]["business"]["status"], "paused")
        req["authorization"] = None
        self.assertEqual(trace_chain(**req)["grades"]["business"]["status"], "paused")
        bad = dict(req["reviews"][2], actual="wrong", differences=["ledger"])
        req["reviews"][2] = bad
        req["trusted"]["reviews"]["technical"] = digest(bad)
        self.assertEqual(trace_chain(**req)["grades"]["technical"]["reason"], "REVIEW_DIFFERENCE")
        req["reviews"].append(dict(bad, status="failed"))
        result = trace_chain(**req)
        self.assertEqual(result["grades"]["technical"]["status"], "failed")
        self.assertEqual(result["issues"][0]["reason"], "CONFLICTING_EVIDENCE")
