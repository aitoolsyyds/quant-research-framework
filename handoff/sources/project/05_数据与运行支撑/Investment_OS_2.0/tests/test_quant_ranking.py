"""Fixed fixtures only. pin() represents the host's independent manifest."""
from copy import deepcopy
import unittest

from domains.control.contracts import digest
from domains.quant.ranking import execution_window, rank_candidates


BEFORE = "2026-03-01T00:00:00Z"
SIGNAL = "2026-03-06T21:06:00Z"
AT = "2026-03-06T21:10:00Z"
OPEN = "2026-03-09T09:30:00-04:00"
END = "2026-03-10T13:30:00Z"
VISIBLE = dict(available_at=BEFORE, received_at=BEFORE, processed_at=BEFORE)


def card(sid):
    return dict(judgment_id="j-" + sid, judgment_version=1, first_visible_at=SIGNAL,
                account_id="acct", strategy_id="long", path="value", instrument_id=sid,
                decision="candidate", decision_at=SIGNAL, valid_until=END, evidence_ids=["e1"],
                counter_evidence=["e2"], buy_price_cap="25.00", currency="USD",
                invalidation_rule="review", card_digest="a" * 64, policy_version="b" * 64,
                rule_version="v1", gaps=[])


def score_batch(values, name="f1"):
    rows = [dict(instrument_id=sid, symbol=sid, signal_available_at=SIGNAL,
                 score=None if n is None else f"{n:.6f}",
                 missing_reason="short_window" if n is None else None) for sid, n in values.items()]
    count = sum(row["score"] is not None for row in rows)
    return dict(batch_id="batch-" + name, factor_id=name, definition_version="def1",
                period_id="p1", scope_version="s1", data_version="d1", program_version="v1",
                direction="higher", scale="unit", horizon="1m", complete_batch=True,
                batch_status="COMPLETE_NONEMPTY" if count else "NO_SCORES" if rows else "COMPLETE_EMPTY",
                valid_score_count=count, signal_available_at=SIGNAL, published_at=SIGNAL,
                received_at=SIGNAL, valid_until=END, rows=rows)


def factor(batch, weight="1"):
    return dict(batch_id=batch["batch_id"], factor_id=batch["factor_id"],
                definition_version=batch["definition_version"], weight=weight, sha256=digest(batch))


def pin(data):
    plan = data["plan"]
    plan["market_sha256"] = digest(data["market"])
    if data["research"] is not None:
        plan["research_sha256"] = digest(data["research"])
    for spec, batch in zip(plan.get("factors", []), data["batches"]):
        spec["sha256"] = digest(batch)
    return data


def case(values, *, held=(), route="quant", k=2):
    records = [dict(VISIBLE, security_id=sid, source="fixed", record_id=sid, version="1",
                    valid_from=BEFORE, asset_type="common_stock", market="XNAS") for sid in values]
    calendar = dict(VISIBLE, version="cal1", source="synthetic", market="XNAS",
                    timezone="America/New_York", coverage_start="2026-03-06", coverage_end="2026-03-09",
                    closed_dates=["2026-03-07", "2026-03-08"], sessions=[
                        dict(date="2026-03-06", open="2026-03-06T09:30:00-05:00",
                             close="2026-03-06T16:00:00-05:00", half_day=False),
                        dict(date="2026-03-09", open=OPEN, close="2026-03-09T13:00:00-04:00",
                             half_day=True)])
    market = dict(scope=dict(VISIBLE, version="s1", data_version="d1", market="XNAS",
                             asset_types=["common_stock"], candidate_ids=list(values),
                             candidate_set_complete=True, historical=True, verified=True,
                             member_history_complete=True, delisting_history_complete=True,
                             evidence_ref="fixed/roster"),
                  mappings=[dict(r, symbol=r["security_id"], source_id=r["security_id"]) for r in records],
                  history=dict(version="d1", records=[dict(r, listing_status="listed") for r in records]),
                  calendar=calendar)
    plan = dict(schema_version="1.0.0", run_id="r1", source_ref="fixture", as_of=AT,
                configured_at=BEFORE, code_version="1", account_id="acct", portfolio_id="book",
                strategy_id="long", path="value", currency="USD", mode="trial", config_id="cfg1",
                route=route, top_k=k, tie_break="held_then_id", shortage="cash", rebalance="open",
                valid_until=END)
    batches, research = [], None
    if route != "research":
        batches = [score_batch(values)]
        plan.update(period_id="p1", horizon="1m", fusion="weighted_sum", score_scope="roster",
                    factors=[factor(batches[0])], missing="exclude")
    if route != "quant":
        research = dict(as_of=AT, source_ref="01/active", complete=True, cards=[card(s) for s in values])
    if route == "research":
        plan["research_priority"] = {sid: i for i, sid in enumerate(values, 1)}
    return pin(dict(plan=plan, market=market, held_ids=held, batches=batches, research=research))


class Ranking(unittest.TestCase):
    def test_S04_01_ok(self):
        request = case({"A": 1, "B": None})
        original = deepcopy(request)
        result = rank_candidates(**request)
        self.assertEqual(result["status"], "PARTIAL")
        self.assertEqual(result["missing"], {"B": {"f1": "short_window"}})
        self.assertEqual(result["selected"], ["A"])
        self.assertEqual(result, rank_candidates(**request))
        self.assertEqual(original, request)

    def test_S04_01_error(self):
        request = case({"A": 0})
        self.assertEqual(rank_candidates(**dict(request, batches=[]))["status"], "MISSING_BATCH")
        request["batches"][0]["rows"][0]["score"] = "1.000000"
        with self.assertRaisesRegex(ValueError, "BATCH_CONTENT_CONFLICT"):
            rank_candidates(**request)

    def test_S04_01_acceptance(self):
        data = case({"A": -1, "B": 0, "C": -1, "D": None, "E": 2}, held=["C"], k=4)
        data["market"]["history"]["records"][-1]["listing_status"] = "delisted"
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["B", "C", "A"])
        self.assertEqual(result["ties"], [["C", "A"]])
        self.assertEqual(result["excluded"], {"E": "delisted"})
        self.assertEqual(result["review"]["D"], "missing_score")
        data["batches"] = [score_batch({})]
        self.assertEqual(rank_candidates(**pin(data))["status"], "COMPLETE_EMPTY")
        self.assertEqual(rank_candidates(**dict(data, batches=[]))["status"], "MISSING_BATCH")

    def test_S04_02_ok(self):
        data = case({"A": 1})
        data["plan"]["rebalance"] = "close"
        result = rank_candidates(**data)["window"]
        self.assertTrue(result["half_day"])
        self.assertEqual(result["earliest_execution_at"], "2026-03-09T13:00:00-04:00")

    def test_S04_02_error(self):
        for field, value in (("valid_until", AT), ("signal_available_at", END),
                             ("received_at", END), ("published_at", "2026-03-06T21:00:00")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                data = case({"A": 1})
                data["batches"][0][field] = value
                rank_candidates(**pin(data))
        data = case({"A": 1})
        for cal in (None, dict(data["market"]["calendar"], closed_dates=[])):
            with self.assertRaisesRegex(ValueError, "MISSING_CALENDAR|calendar_gap"):
                execution_window(cal, decision_at=AT, valid_until=END, rebalance="open")

    def test_S04_02_acceptance(self):
        data = case({"A": 1})
        self.assertEqual(rank_candidates(**data)["window"]["earliest_execution_at"], OPEN)
        with self.assertRaisesRegex(ValueError, "EXECUTION_NOT_ALLOWED"):
            execution_window(data["market"]["calendar"], decision_at=SIGNAL, valid_until=END,
                             rebalance="close", requested_at="2026-03-06T21:00:00Z")
        data["batches"][0]["valid_until"] = OPEN
        with self.assertRaisesRegex(ValueError, "EXPIRED_SCORE"):
            rank_candidates(**pin(data))

    def test_S04_03_ok(self):
        data = case({"A": 1, "B": 2})
        records = data["market"]["history"]["records"]
        records[1].update(listing_status="not_yet_listed")
        records.append(dict(records[1], version="2", listing_status="listed",
                            available_at=END, received_at=END, processed_at=END))
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["A"])
        self.assertEqual(result["excluded"], {"B": "not_yet_listed"})

    def test_S04_03_error(self):
        data = case({"A": 1, "B": 2})
        mappings = data["market"]["mappings"]
        mappings[0]["symbol"] = "B"
        with self.assertRaisesRegex(ValueError, "AMBIGUOUS_MAPPING"):
            rank_candidates(**pin(data))
        mappings.pop(0)
        with self.assertRaisesRegex(ValueError, "UNRESOLVED_SCORE_MAPPING"):
            rank_candidates(**pin(data))

    def test_S04_03_acceptance(self):
        data = case({"A": 0, "O1": 3, "O2": 4, "U": 2})
        mappings = data["market"]["mappings"]
        rename = "2026-03-06T21:08:00Z"
        mappings[0]["valid_to"] = rename
        mappings.append(dict(mappings[0], record_id="rename", valid_from=rename, valid_to=None, symbol="NEW"))
        for pos, expiry in ((1, "2026-06-12"), (2, "2026-06-19")):
            mappings[pos].update(asset_type="option", market="OPRA", option=dict(
                underlying_id="A", expiry=expiry, right="call", strike="10", multiplier="100"))
        data["market"]["history"]["records"].pop()
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["A"])
        self.assertEqual(result["ranked"][0]["symbol"], "NEW")
        self.assertEqual(result["review"], {"U": "no_visible_history"})
        self.assertEqual(result["excluded"], {"O1": "outside_scope", "O2": "outside_scope"})

    def pair(self):
        data = case({"A": 2, "B": 1, "C": 10})
        first = data["batches"][0]
        second = dict(score_batch({"A": -4, "B": 1, "C": None}, "f2"), direction="lower")
        data["batches"].append(second)
        data["plan"]["factors"] = [factor(first, "0.5"), factor(second, "0.5")]
        return data

    def test_S04_04_ok(self):
        data = self.pair()
        data["plan"]["fusion"] = "percentile"
        data["batches"][1]["scale"] = "other"
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["A", "B"])
        self.assertEqual(result["ranked"][0]["contributions"], {"f1": "0.5", "f2": "0.5"})
        self.assertEqual(result["missing"]["C"], {"f2": "short_window"})

    def test_S04_04_error(self):
        for key in ("scale", "horizon"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "INCOMPATIBLE"):
                data = self.pair()
                data["batches"][1][key] = "other"
                rank_candidates(**pin(data))
        data = self.pair()
        del data["plan"]["fusion"]
        with self.assertRaisesRegex(ValueError, "MISSING_CONFIG"):
            rank_candidates(**data)

    def test_S04_04_acceptance(self):
        data = self.pair()
        ranked = rank_candidates(**data)["ranked"]
        self.assertEqual([row["score"] for row in ranked], ["3.0000000", "0.0000000"])
        self.assertEqual(ranked[0]["contributions"], {"f1": "1.0000000", "f2": "2.0000000"})
        data["batches"].pop()
        self.assertEqual(rank_candidates(**data)["ranked"], [])

    def test_S04_05_ok(self):
        result = rank_candidates(**case({"C": 5, "B": 5, "A": 5}, held=["B"]))
        self.assertEqual(result["selected"], ["B", "A"])
        self.assertEqual(result["ties"], [["B", "A", "C"]])
        self.assertEqual(result["vacancies"], 0)

    def test_S04_05_error(self):
        for field, value in (("top_k", True), ("top_k", 0), ("tie_break", None), ("shortage", "expand")):
            data = case({"A": 1})
            data["plan"][field] = value
            with self.assertRaisesRegex(ValueError, "MISSING_CONFIG"):
                rank_candidates(**data)

    def test_S04_05_acceptance(self):
        data = case({"Z": 2, "A": 2}, k=3)
        original = rank_candidates(**data)
        data["batches"][0]["rows"].reverse()
        reranked = rank_candidates(**pin(data))
        self.assertEqual(original["ranked"], reranked["ranked"])
        self.assertEqual(reranked["selected"], ["A", "Z"])
        self.assertEqual(reranked["vacancies"], 1)
        self.assertEqual(reranked["plan"]["shortage"], "cash")

    def test_joint_filters_before_top_k_and_never_buys_without_score(self):
        data = case({str(i): 12 - i for i in range(1, 12)}, route="joint", k=10)
        data["research"]["cards"] = [card("11")]
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["11"])
        self.assertEqual(result["ranked"][0]["rank"], 1)
        self.assertEqual(result["ranked"][0]["judgment"]["judgment_id"], "j-11")
        self.assertEqual(rank_candidates(**dict(data, batches=[]))["status"], "MISSING_BATCH")

    def test_research_only_order_and_revision(self):
        data = case({"A": None, "B": None}, route="research")
        data["plan"]["research_priority"] = {"A": 2, "B": 1}
        result = rank_candidates(**data)
        self.assertEqual(result["selected"], ["B", "A"])
        self.assertIsNone(result["ranked"][0]["score"])
        data["research"]["cards"][1].update(judgment_version=2, decision="abandon")
        with self.assertRaisesRegex(ValueError, "RESEARCH_REVISION"):
            rank_candidates(**data)
        self.assertEqual(rank_candidates(**pin(data))["selected"], ["A"])

    def test_judgment_evidence_account_and_visibility_required(self):
        for changes in (dict(first_visible_at=END), dict(evidence_ids=[]), dict(account_id="wrong"),
                        dict(card_digest=""), dict(judgment_version=True), dict(valid_until=AT)):
            data = case({"A": 1}, route="joint")
            data["research"]["cards"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                rank_candidates(**pin(data))

    def test_reject_future_fields_nonfinite_and_duplicates(self):
        for changes in (dict(score="NaN"), dict(label="future"), dict(score="Inf"),
                        dict(score=None), dict(symbol="OTHER"), dict(instrument_id="B")):
            data = case({"A": 1, "B": 2})
            data["batches"][0]["rows"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                rank_candidates(**pin(data))
        data = case({"A": 1})
        with self.assertRaisesRegex(ValueError, "DUPLICATE_BATCH"):
            rank_candidates(**dict(data, batches=data["batches"] * 2))

    def test_missing_row_is_not_attested_empty(self):
        data = case({"A": 1, "B": 2})
        data["batches"][0]["rows"].pop()
        data["batches"][0]["valid_score_count"] = 1
        with self.assertRaisesRegex(ValueError, "INCOMPLETE_ROSTER"):
            rank_candidates(**pin(data))

    def test_risk_only_factor_not_a_buy_signal(self):
        data = case({"A": 1})
        data["plan"]["factors"][0]["factor_id"] = "NATR14"
        with self.assertRaisesRegex(ValueError, "INVALID_RANK_FACTOR"):
            rank_candidates(**data)

    def test_empty_roster_differs_from_all_missing_and_from_no_eligible(self):
        data = case({"A": None})
        result = rank_candidates(**data)
        self.assertEqual(result["batches"], {"batch-f1": "NO_SCORES"})
        self.assertEqual(result["review"], {"A": "missing_score"})
        self.assertEqual(result["status"], "NO_CANDIDATES")
        data["batches"] = [score_batch({"A": 1})]
        data["market"]["history"]["records"][0].update(listing_status="not_yet_listed")
        result = rank_candidates(**pin(data))
        self.assertEqual((result["status"], result["missing"]), ("NO_CANDIDATES", {}))
        self.assertEqual(result["excluded"]["A"], "not_yet_listed")

    def test_unverified_or_reassigned_history_is_rejected(self):
        for change in (dict(verified=False), dict(published_at=END)):
            data = case({"A": 1})
            data["market"]["mappings"][0].update(change)
            with self.assertRaises(ValueError):
                rank_candidates(**pin(data))
        data = case({"A": 1})
        rows = data["market"]["history"]["records"]
        rows.append(dict(rows[0], version="2", security_id="B"))
        with self.assertRaisesRegex(ValueError, "IDENTITY_REVISION"):
            rank_candidates(**pin(data))

    def test_not_yet_received_research_or_duplicate_current_revision(self):
        data = case({"A": 1}, route="joint")
        data["research"]["cards"][0]["valid_until"] = OPEN
        self.assertEqual(rank_candidates(**pin(data))["review"]["A"], "judgment_expires_before_execution")
        data["research"]["cards"].append(card("A"))
        with self.assertRaisesRegex(ValueError, "DUPLICATE_CARD"):
            rank_candidates(**pin(data))

    def test_fixed_average_rank_and_snapshot_pin(self):
        data = case({"A": 3, "B": 3, "C": 2, "D": 2})
        data["plan"]["fusion"] = "percentile"
        scores = rank_candidates(**data)["ranked"]
        self.assertEqual([r["score"] for r in scores], ["0.875", "0.875", "0.375", "0.375"])
        data["market"]["scope"]["version"] = "changed"
        with self.assertRaisesRegex(ValueError, "MARKET_REVISION"):
            rank_candidates(**data)

    def test_preoriented_eligible_scores_are_not_inverted_again(self):
        data = case({"A": -2, "B": -4, "C": 0})
        data["market"]["history"]["records"][-1]["listing_status"] = "delisted"
        data["plan"]["score_scope"] = "eligible"
        data["batches"] = [score_batch({"A": -2, "B": -4})]
        result = rank_candidates(**pin(data))
        self.assertEqual(result["selected"], ["A", "B"])
        self.assertEqual(result["coverage"]["eligible"], 2)
        self.assertEqual(result["batch_metadata"]["batch-f1"]["valid_score_count"], 2)
        self.assertEqual(result["excluded"], {"C": "delisted"})
        data["batches"] = [score_batch({"A": -2})]
        with self.assertRaisesRegex(ValueError, "INCOMPLETE_ROSTER"):
            rank_candidates(**pin(data))

    def test_current_roster_does_not_replace_historical_evidence(self):
        for key in ("historical", "delisting_history_complete", "member_history_complete", "verified"):
            data = case({"A": 1})
            del data["market"]["scope"][key]
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "INCOMPLETE_SCOPE"):
                rank_candidates(**pin(data))
