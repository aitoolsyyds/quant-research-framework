"""Third-stage specifications exercised against an isolated SQLite connection."""

from contextlib import closing
import sqlite3
import unittest

from domains.investment import views


START = "2026-12-10T09:20:00-05:00"
PUBLISH = "2026-12-10T09:35:00-05:00"
READ = "2026-12-10T09:40:00-05:00"
LATER = "2026-12-10T10:00:00-05:00"
EXPIRY = "2026-12-11T09:35:00-05:00"
SOURCE = {"source": "fixture://research/notebook", "version": "v1", "locator": "line 3"}
POLICY = {"source": "fixture://policy", "version": "V1", "locator": "Nasdaq"}
SCOPE = "Nasdaq ordinary shares"
INSTRUMENT = "fixture:security:001"


def evidence(**overrides):
    return {**SOURCE, "available_at": PUBLISH, "read_at": READ, "fact_id": "fixture:fact:17",
            **overrides}


def rule_form(**overrides):
    return {"scope": SCOPE, "trigger": "price <= 10.50 USD", "holding": "days < 20 days",
            "exit": "days >= 20 days", "costs": "fee <= 0.01 USD", "exception": "halted == 1",
            **overrides}


def strategy_refs():
    return [{"path": path, "strategy_id": "fixture:" + path, "source": "fixture://strategies",
             "version": "v3", "locator": path, "available_at": PUBLISH, "read_at": READ}
            for path in ("value", "short_term")]


class InvestmentViewsTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        views.install(self.db)

    def register_view(self, view_id="opinion-1", version=1, **overrides):
        values = {"instrument_id": INSTRUMENT, "direction": "bullish", "source": SOURCE,
                  "original": "利润改善，长期观察。", "available_at": PUBLISH, "recorded_at": READ,
                  "horizon": "12 months", "expires_at": EXPIRY, "reason": "Recurring margin",
                  "evidence": [evidence()], "uncertainty": "Only one quarter"}
        return views.register_view(self.db, view_id, version, **{**values, **overrides})

    def classify(self, original, statement_id="statement-1", **overrides):
        values = {"original": original, "source": SOURCE, "context": "回撤和仓位讨论",
                  "scope": SCOPE, "policy_ref": POLICY, "available_at": PUBLISH, "recorded_at": READ}
        return views.classify_statement(self.db, statement_id, 1, **{**values, **overrides})

    def register_rule(self, original=None, *, format_="form", rule_id="rule-1", version=1, **overrides):
        values = {"format_": format_, "original": rule_form() if original is None else original,
                  "source": SOURCE, "available_at": PUBLISH, "recorded_at": READ}
        return views.register_rule(self.db, rule_id, version, **{**values, **overrides})

    def compare(self, value="10.50", *, rule_id="rule-1", section="trigger", cutoff=READ,
                mode="research", **overrides):
        observation = {"field": "price", "value": value, "unit": "USD",
                       "available_at": PUBLISH, "read_at": READ, **overrides}
        return views.compare_rule(self.db, rule_id, section, observation, cutoff=cutoff, mode=mode)

    def append_journal(self, entry_id="decision-1", version=1, **overrides):
        values = {"decision_at": READ, "recorded_at": READ, "source": SOURCE,
                  "original": "系统建议列为候选，用户否决。", "evidence": [evidence()],
                  "system_opinion": "candidate", "user_decision": "veto", "decision": "no_trade",
                  "intervention_reason": "等待下一期披露", "no_trade_reason": "用户否决",
                  "review_questions": ["续期利润是否可复现？"]}
        return views.append_journal(self.db, entry_id, version, **{**values, **overrides})

    def test_S01_05_ok(self):
        result = self.register_view()
        self.assertEqual(result["original"], "利润改善，长期观察。")
        self.assertEqual(result["instrument_id"], INSTRUMENT)
        self.assertEqual(result["evidence"][0]["locator"], "line 3")
        self.assertEqual(result["status"], "active")
        self.assertEqual(result["expires_at"], "2026-12-11T14:35:00.000000+00:00")

    def test_S01_05_error(self):
        result = self.register_view(horizon=None, expires_at=None, evidence=())
        self.assertEqual(result["status"], "missing_fields")
        self.assertEqual(result["missing_fields"], ["horizon", "expires_at", "evidence"])
        self.assertNotIn("confidence", result)

    def test_S01_05_acceptance(self):
        self.register_view()
        self.register_view("opinion-2", direction="bearish", horizon="5 trading days",
                           source={**SOURCE, "locator": "line 8"}, available_at=READ)
        bullish, bearish = views.views_for_instrument(self.db, INSTRUMENT, cutoff=READ)
        self.assertEqual([bullish["instrument_id"], bearish["instrument_id"]], [INSTRUMENT] * 2)
        self.assertEqual([bullish["direction"], bearish["direction"]], ["bullish", "bearish"])
        self.assertEqual([bullish["source"]["locator"], bearish["source"]["locator"]], ["line 3", "line 8"])
        self.assertLess(bullish["available_at"], bearish["available_at"])

    def test_S01_06_ok(self):
        result = self.classify("暂按 8% 回撤做试算")
        self.assertEqual(result["category"], "assumption")
        self.assertEqual(result["reason"], "explicit_wording")
        self.assertEqual(result["matched_cues"]["assumption"], ["暂按", "试算"])
        self.assertEqual(result["questions"], [])
        self.assertEqual(result["scope"], SCOPE)
        self.assertEqual(result["policy_ref"], POLICY)

    def test_S01_06_error(self):
        original = "回撤必须尽量低于 8%？"
        result = self.classify(original)
        self.assertEqual(result["original"], original)
        self.assertEqual(result["context"], "回撤和仓位讨论")
        self.assertEqual(result["category"], "needs_confirmation")
        self.assertEqual(len(result["questions"]), 1)

    def test_S01_06_acceptance(self):
        cases = [("回撤不得超过 8%", "constraint"),
                 ("回撤希望尽量低于 8%", "preference"),
                 ("回撤 8%", "needs_confirmation")]
        for index, (text, expected) in enumerate(cases):
            with self.subTest(text=text):
                record = self.classify(text, str(index))
                self.assertEqual(record["category"], expected)
                self.assertEqual(record["original"], text)
                self.assertEqual(bool(record["questions"]), expected == "needs_confirmation")

    def test_S01_07_ok(self):
        draft = self.register_rule()
        self.assertEqual(draft["status"], "draft")
        self.assertEqual(draft["fields"]["trigger"],
                         {"field": "price", "operator": "<=", "value": "10.5", "unit": "USD"})
        self.assertEqual(draft["fields"]["scope"], SCOPE)
        self.assertEqual(draft["required_data"][0], {"section": "trigger", "field": "price", "unit": "USD"})
        self.assertEqual(draft["test_requirements"][0]["cases"],
                         ["below", "equal", "above", "missing", "unit_mismatch"])
        incomplete = self.register_rule(rule_form(holding=None), rule_id="rule-2")
        self.assertEqual(incomplete["undetermined"], ["holding"])

    def test_S01_07_error(self):
        result = self.register_rule(rule_form(trigger="表现好就买"))
        self.assertEqual(result["status"], "needs_detail")
        self.assertEqual(result["unparsed"][0]["original"], "表现好就买")
        self.assertIn("trigger", result["undetermined"])
        self.assertEqual(self.compare()["status"], "needs_detail")

    def test_S01_07_acceptance(self):
        self.register_rule()
        for value, matched in [("10.49", True), ("10.50", True), ("10.500000000000000000000001", False)]:
            with self.subTest(value=value):
                result = self.compare(value)
                self.assertEqual(result["status"], "compared")
                self.assertIs(result["matched"], matched)
                self.assertEqual(result["condition"]["operator"], "<=")

    def test_S01_08_ok(self):
        text = f"# 适用范围\n{SCOPE}\n## 触发\nprice ≤ 10.500 USD\n"
        draft = self.register_rule(text, format_="document")
        self.assertEqual(draft["original"], text)
        self.assertEqual(draft["locations"]["trigger"], [{"line": 3, "end_line": 4}])
        self.assertEqual(draft["fields"]["trigger"]["value"], "10.5")
        self.assertEqual(draft["conversion_differences"][-1]["original"], "## 触发\nprice ≤ 10.500 USD")
        self.assertEqual(draft["undetermined"], ["holding", "exit", "costs", "exception"])

    def test_S01_08_error(self):
        original = "触发：price <= 10 USD\n表现好就加仓\n触发：price > 12 USD"
        draft = self.register_rule(original, format_="text")
        self.assertEqual(draft["original"], original)
        self.assertEqual(draft["status"], "needs_detail")
        self.assertIsNone(draft["fields"]["trigger"])
        self.assertEqual({item["original"] for item in draft["unparsed"]}, set(original.splitlines()))
        self.assertEqual({item["reason"] for item in draft["unparsed"]},
                         {"unknown_section", "conflicting_definitions"})

    def test_S01_08_acceptance(self):
        form = self.register_rule()
        lines = "\n".join(f"{key}: {value}" for key, value in rule_form().items())
        text = self.register_rule(lines, format_="text", rule_id="rule-2")
        self.assertEqual(form["fields"], text["fields"])
        self.assertEqual(text["status"], "draft")
        self.assertEqual(text["locations"]["trigger"], [{"line": 2}])
        self.assertEqual(form["locations"]["trigger"], [{"field": "trigger"}])

    def test_S01_10_ok(self):
        self.register_view()
        result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ, mode="replay",
                                     strategies=strategy_refs(), method="equal_long_short", policy_ref=POLICY)
        self.assertEqual(result["status"], "experiment_suggestion")
        self.assertEqual(result["suggestion"]["path_shares"], {"value": "0.50", "short_term": "0.50"})
        self.assertEqual(result["suggestion"]["policy_check"], "pending")
        self.assertEqual(result["contributions"][0]["view_id"], "opinion-1")
        self.assertEqual(result["conflicts"], [])
        self.assertEqual(result["handoff"]["consumer"], "02")
        self.assertEqual(result["handoff"]["target_status"], "NO_TARGET")
        self.assertEqual(result["handoff"]["policy_ref"], POLICY)

    def test_S01_10_error(self):
        self.register_view()
        misleading = {**POLICY, "approved": True, "execution_eligible": True}
        result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ,
                                     strategies=strategy_refs(), policy_ref=misleading)
        self.assertEqual(result["status"], "method_unset")
        self.assertIsNone(result["suggestion"])
        self.assertEqual(len(result["handoff"]["views"]), 1)
        self.assertEqual(result["handoff"]["strategies"], [])
        self.assertEqual(result["handoff"]["policy_ref"], POLICY)
        self.assertNotIn("weights", result["handoff"])

    def test_S01_10_acceptance(self):
        self.register_view()
        self.register_view("opinion-2", direction="bearish",
                           evidence=[evidence(source="fixture://other", locator="page 1")])
        result = views.fusion_handoff(self.db, ["opinion-1", "opinion-2"], cutoff=READ,
                                     method="equal_long_short", policy_ref=POLICY, strategies=strategy_refs())
        duplicate, = result["duplicate_facts"]
        self.assertEqual(duplicate["identity"], ("fact", "fixture:fact:17"))
        self.assertEqual(duplicate["constituents"], [("view", "opinion-1", "1"), ("view", "opinion-2", "1")])
        self.assertEqual(result["conflicts"][0]["directions"], ["bearish", "bullish"])
        self.assertIsNone(result["suggestion"])

    def test_S01_11_ok(self):
        record = self.append_journal()
        self.assertEqual(record["decision"], "no_trade")
        self.assertEqual(record["no_trade_reason"], "用户否决")
        self.assertIs(record["disagreement"], True)
        self.assertEqual(record["review_questions"], ["续期利润是否可复现？"])
        self.assertEqual(len(record["evidence"]), 1)

    def test_S01_11_error(self):
        record = self.append_journal(decision_at=PUBLISH, recorded_at=READ)
        self.assertIs(record["is_backfill"], True)
        self.assertEqual(record["decision_at"], "2026-12-10T14:35:00.000000+00:00")
        self.assertEqual(record["recorded_at"], "2026-12-10T14:40:00.000000+00:00")
        self.assertEqual(record["evidence"], [])
        self.assertEqual(record["retrospective_evidence"][0]["fact_id"], "fixture:fact:17")
        for mode in ("research", "replay"):
            self.assertEqual(views.history(self.db, "journal", "decision-1", cutoff=PUBLISH, mode=mode), [])

    def test_S01_11_acceptance(self):
        self.append_journal()
        record, = views.history(self.db, "journal", "decision-1", cutoff=READ, mode="replay")
        self.assertEqual((record["system_opinion"], record["user_decision"], record["decision"]),
                         ("candidate", "veto", "no_trade"))
        self.assertEqual(record["intervention_reason"], "等待下一期披露")
        self.assertIs(record["vetoed"], True)
        self.assertEqual(record["source"], SOURCE)

    def test_research_and_replay_require_different_clocks(self):
        self.register_view(recorded_at=PUBLISH)
        self.register_view("late-registration", recorded_at=LATER)
        for key in ("opinion-1", "late-registration"):
            self.assertEqual(views.history(self.db, "view", key, cutoff=START), [])
            historical, = views.history(self.db, "view", key, cutoff=PUBLISH)
            self.assertEqual(historical["status"], "active")
        replay, = views.history(self.db, "view", "opinion-1", cutoff=PUBLISH, mode="replay")
        self.assertEqual(replay["status"], "missing_fields")
        self.assertEqual(replay["evidence"], [])
        self.assertEqual(views.history(self.db, "view", "late-registration", cutoff=PUBLISH, mode="replay"), [])

    def test_view_evidence_future_and_unknown_read(self):
        self.register_view(evidence=[evidence(available_at=LATER, read_at=None)])
        historical, = views.history(self.db, "view", "opinion-1", cutoff=READ)
        self.assertEqual(historical["evidence"], [])
        later_research, = views.history(self.db, "view", "opinion-1", cutoff=LATER)
        later_replay, = views.history(self.db, "view", "opinion-1", cutoff=LATER, mode="replay")
        self.assertEqual(later_research["status"], "active")
        self.assertEqual(later_replay["status"], "missing_fields")

    def test_exact_expiry_and_withdrawal_keep_history(self):
        self.register_view()
        expired, = views.history(self.db, "view", "opinion-1", cutoff=EXPIRY)
        self.assertEqual(expired["status"], "expired")
        withdrew = views.withdraw_view(self.db, "opinion-1", 2, source={**SOURCE, "version": "v2"},
                                      reason="反证成立", available_at=LATER, recorded_at=LATER)
        self.assertEqual(withdrew["withdrawal_reason"], "反证成立")
        self.assertEqual(withdrew["status"], "withdrawn")
        old = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ)
        new = views.fusion_handoff(self.db, ["opinion-1"], cutoff=LATER)
        self.assertEqual(len(old["handoff"]["views"]), 1)
        self.assertEqual(new["excluded"], [{"view_id": "opinion-1", "reason": "withdrawn"}])

    def test_offsets_and_invalid_expiry(self):
        with self.assertRaises(ValueError):
            self.register_view(expires_at=PUBLISH)
        with self.assertRaises(ValueError):
            self.register_view(recorded_at="2026-12-10T14:40:00")
        self.register_view()
        self.assertEqual(views.history(self.db, "view", "opinion-1", cutoff="2026-12-10T14:35:00Z")[0]
                         ["status"], "active")

    def test_version_retry_conflict_and_transaction_ownership(self):
        self.db.execute("BEGIN")
        views.install(self.db)
        first = self.register_view()
        self.assertEqual(first, self.register_view())
        with self.assertRaisesRegex(ValueError, "different content"):
            self.register_view(direction="bearish")
        with self.assertRaisesRegex(ValueError, "current record"):
            self.register_view(version=3)
        with self.assertRaisesRegex(ValueError, "backwards"):
            self.register_view(version=2, recorded_at=START)
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(views.history(self.db, "view", "opinion-1", cutoff=READ), [])
        table, = self.db.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchone()
        self.assertEqual(table, "inv_views_records")

    def test_quoted_negated_and_conditional_constraint_stays_ambiguous(self):
        for i, original in enumerate(("有人说“不得超过 8%”", "并非必须低于 8%", "如果加杠杆，必须低于 8%")):
            with self.subTest(original=original):
                self.assertEqual(self.classify(original, str(i))["category"], "needs_confirmation")

    def test_formula_and_code_use_the_same_comparator(self):
        formula = views.parse_rule("formula", "price <= 10.500 USD")
        code = views.parse_rule("code", "rule = " + repr(rule_form()))
        self.assertEqual(formula["fields"]["trigger"], code["fields"]["trigger"])
        self.assertEqual(code["status"], "draft")
        self.assertEqual(code["locations"]["trigger"][0]["field"], "trigger")

    def test_code_is_never_run_and_duplicate_keys_are_preserved(self):
        for source in ('{"trigger": touch_external_state()}', 'raise RuntimeError("must stay as text")',
                       '{"trigger":"price < 10 USD","trigger":"price > 11 USD"}'):
            with self.subTest(source=source):
                result = views.parse_rule("code", source)
                self.assertEqual(result["status"], "needs_detail")
                self.assertEqual(result["unparsed"][0]["original"], source)

    def test_rule_units_missing_values_and_cutoff(self):
        self.register_rule()
        self.assertEqual(self.compare(unit="AUD")["status"], "unit_mismatch")
        self.assertEqual(self.compare(field="open")["status"], "missing_observation")
        self.assertEqual(self.compare(None)["status"], "missing_observation")
        self.assertEqual(self.compare(available_at=LATER)["status"], "observation_not_visible")
        self.assertEqual(self.compare(read_at=LATER, mode="replay")["status"], "observation_not_visible")
        self.assertEqual(self.compare(cutoff=START)["status"], "no_visible_rule")
        for value in ("1e2", "NaN", "Infinity", 10.49, True):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "fixed-point"):
                    self.compare(value)

    def test_rule_revision_is_not_used_early(self):
        self.register_rule()
        self.register_rule(rule_form(trigger="price < 9 USD"), version=2, available_at=LATER, recorded_at=LATER)
        self.assertEqual((self.compare()["version"], self.compare()["matched"]), (1, True))
        later = self.compare(cutoff=LATER)
        self.assertEqual((later["version"], later["matched"]), (2, False))

    def test_missing_policy_or_strategy_never_proposes(self):
        self.register_view()
        for policy, strategies in ((None, strategy_refs()), (POLICY, strategy_refs()[:1]),
                                   (POLICY, strategy_refs() + strategy_refs()[:1])):
            with self.subTest(policy=policy, strategies=strategies):
                result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ, policy_ref=policy,
                                             method="equal_long_short", strategies=strategies)
                self.assertEqual(result["status"], "missing_or_ambiguous_context")
                self.assertIsNone(result["suggestion"])

    def test_strategy_conflict_and_policy_exclusion_are_reported(self):
        self.register_view()
        strategies = strategy_refs()
        strategies[1]["signals"] = [{"instrument_id": INSTRUMENT, "direction": "bearish",
                                     "evidence": [evidence()]}]
        result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ, method="equal_long_short",
                                     policy_ref=POLICY, policy_exclusions=[INSTRUMENT], strategies=strategies)
        self.assertEqual({row["reason"] for row in result["conflicts"]},
                         {"opposing_directions", "policy_exclusion"})
        self.assertEqual(result["status"], "review_conflicts")
        self.assertIsNone(result["suggestion"])
        self.assertEqual(result["duplicate_facts"][0]["constituents"],
                         [("strategy", "fixture:short_term", "v3"), ("view", "opinion-1", "1")])

    def test_journal_correction_is_visible_only_after_append(self):
        original = self.append_journal()
        amended = self.append_journal(version=2, recorded_at=LATER, correction_reason="补充复核问题",
                                      review_questions=["确认后续披露日期"])
        earlier = views.history(self.db, "journal", "decision-1", cutoff=READ)
        later = views.history(self.db, "journal", "decision-1", cutoff=LATER)
        self.assertEqual(earlier, [original])
        self.assertEqual(later, [original, amended])
        self.assertEqual(amended["supersedes_version"], 1)
        self.assertEqual(amended["decision_at"], original["decision_at"])
        self.assertEqual(amended["correction_reason"], "补充复核问题")

    def test_journal_rejects_contradictory_veto_and_future_evidence(self):
        with self.assertRaisesRegex(ValueError, "veto"):
            self.append_journal(decision="candidate")
        with self.assertRaisesRegex(ValueError, "after its recording"):
            self.append_journal(evidence=[evidence(available_at=LATER)])
        with self.assertRaisesRegex(ValueError, "before it occurs"):
            self.append_journal(decision_at=LATER)
        self.assertEqual(views.history(self.db, "journal", "decision-1", cutoff=LATER), [])

    def test_journal_timeline_orders_by_recording_and_preserves_backfills(self):
        first = self.append_journal("z-first")
        backfill = self.append_journal("a-backfill", decision_at=PUBLISH, recorded_at=LATER)
        self.assertTrue(backfill["is_backfill"])
        self.assertEqual(views.journal_timeline(self.db, cutoff=READ), [first])
        self.assertEqual(views.journal_timeline(self.db, cutoff=LATER), [first, backfill])

    def test_duplicate_locator_with_partial_fact_ids(self):
        self.register_view()
        other = evidence()
        del other["fact_id"]
        self.register_view("opinion-2", evidence=[other])
        result = views.fusion_handoff(self.db, ["opinion-1", "opinion-2"], cutoff=READ)
        self.assertEqual(len(result["duplicate_facts"]), 1)

    def test_negated_or_quoted_intent_cannot_create_a_constraint_or_preference(self):
        for i, original in enumerate(("不要求回撤必须低于 8%", "回撤不再必须低于 8%",
                                      "原文为‘回撤不得超过 8%’", "我不希望优先考虑短线")):
            with self.subTest(original=original):
                item = self.classify(original, str(i))
                self.assertEqual(item["category"], "needs_confirmation")
                self.assertEqual(item["original"], original)
                self.assertTrue(item["questions"])

    def test_exponent_cannot_turn_into_a_unit_and_change_the_boundary(self):
        for i, trigger in enumerate(("price <= 1e2", "price <= 10.5E3")):
            with self.subTest(trigger=trigger):
                draft = self.register_rule(rule_form(trigger=trigger), rule_id=str(i))
                self.assertEqual(draft["status"], "needs_detail")
                self.assertEqual(draft["unparsed"][0]["original"], trigger)
                self.assertIsNone(self.compare("1", rule_id=str(i), unit=trigger[-2:])["matched"])

    def test_fusion_never_splits_identifiers_into_characters(self):
        self.register_view("A")
        self.register_view("B")
        for ids, exclusions in (("AB", ()), (["A"], INSTRUMENT)):
            with self.subTest(ids=ids), self.assertRaises(ValueError):
                views.fusion_handoff(self.db, ids, cutoff=READ, method="equal_long_short",
                                     policy_ref=POLICY, policy_exclusions=exclusions, strategies=strategy_refs())

    def test_fusion_cannot_use_a_direction_from_unavailable_strategy_evidence(self):
        self.register_view()
        strategies = strategy_refs()
        strategies[1]["signals"] = [dict(instrument_id=INSTRUMENT, direction="bearish",
                                          evidence=[evidence(read_at=LATER)])]

        def fusion(at):
            return views.fusion_handoff(self.db, ["opinion-1"], cutoff=at, mode="replay",
                                        method="equal_long_short", policy_ref=POLICY, strategies=strategies)

        before = fusion(READ)
        self.assertEqual(before["conflicts"], [])
        self.assertEqual(before["handoff"]["strategies"][1]["signals"], [])
        self.assertIsNone(before["suggestion"])
        self.assertEqual(fusion(LATER)["conflicts"][0]["reason"], "opposing_directions")

    def test_journal_preserves_append_order_when_clocks_tie(self):
        first = self.append_journal("z")
        second = self.append_journal("a")
        self.assertEqual(views.journal_timeline(self.db, cutoff=READ), [first, second])

    def test_veto_with_whitespace_cannot_become_a_positive_decision(self):
        with self.assertRaisesRegex(ValueError, "veto"):
            self.append_journal(user_decision=" veto ", decision="candidate")
        self.assertEqual(views.journal_timeline(self.db, cutoff=READ), [])

    def test_fusion_honors_explicit_policy_status_and_window(self):
        self.register_view()
        for fields in (dict(status="withdrawn"), dict(status="draft"), dict(first_visible_at=LATER),
                       dict(effective_at=LATER), dict(expires_at=READ), dict(withdrawn_at=READ)):
            with self.subTest(fields=fields):
                result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ,
                                              method="equal_long_short", policy_ref=POLICY | fields,
                                              strategies=strategy_refs())
                self.assertIsNone(result["suggestion"])
                self.assertIsNone(result["handoff"]["policy_ref"])
                self.assertEqual(len(result["handoff"]["views"]), 1)

    def test_signal_time_and_mixed_evidence_cannot_hide_behind_strategy_clock(self):
        self.register_view()
        for fields in (dict(available_at=LATER), dict(read_at=LATER),
                       dict(evidence=[evidence(), evidence(read_at=LATER, fact_id="later")])):
            with self.subTest(fields=fields):
                strategies = strategy_refs()
                strategies[0]["signals"] = [dict(instrument_id=INSTRUMENT, direction="bullish", **fields)]
                result = views.fusion_handoff(self.db, ["opinion-1"], cutoff=READ, mode="replay",
                                              method="equal_long_short", policy_ref=POLICY, strategies=strategies)
                self.assertIsNone(result["suggestion"])
                self.assertEqual(result["handoff"]["strategies"][0]["signals"], [])

    def test_replay_checks_policy_read_time_and_exclusive_expiry(self):
        self.register_view()
        policy = dict(POLICY, status="effective", available_at=PUBLISH, effective_at=PUBLISH,
                      read_at=LATER, expires_at=EXPIRY)

        def fusion(at):
            return views.fusion_handoff(self.db, ["opinion-1"], cutoff=at, mode="replay",
                                        policy_ref=policy, method="equal_long_short", strategies=strategy_refs())

        self.assertIsNone(fusion(READ)["suggestion"])
        self.assertEqual(fusion(LATER)["status"], "experiment_suggestion")
        self.assertIsNone(fusion(EXPIRY)["handoff"]["policy_ref"])
