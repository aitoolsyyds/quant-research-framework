"""Synthetic contracts only. No imports of the legacy readers or runners."""
import json
from hashlib import sha256
from unittest import TestCase

from domains.data_support.point_in_time import (
    adapt_gp_history, adapt_price_grid, adapt_t7_financial, as_of,
    normalize_financial, price_semantics,
)


def at(minute):
    return f"2024-04-12T21:{minute:02d}:00Z"


def clock(**changes):
    return dict(verified=True, evidence_ref="fixture:filing-1", revision=1,
                effective_from=at(0), published_at=at(4), available_at=at(5),
                received_at=at(12), processed_at=at(13)) | changes


def version(**changes):
    return dict(key="A", data={"value": "1"}, **clock()) | changes


FACT = dict(security_id="SHARADAR:7", field="gp", dimension="ARQ",
            reportperiod="2024-03-31", fiscalperiod="2024-Q1",
            currency="CNY", value="1", unit="百万元")
PRICE = dict(field="closeadj", value="52.5", currency="USD", adjustment="full",
             actions=[dict(event_id="d1", type="dividend", effective_at=at(1), amount="1"),
                      dict(event_id="s1", type="split", effective_at=at(2), ratio="2"),
                      dict(event_id="e1", type="exit", effective_at=at(3))])


class Semantics(TestCase):
    def test_D09_08_ok(self):
        result = normalize_financial(FACT)
        self.assertTrue(result["usable"])
        self.assertEqual(result["field"], "gross_profit")
        self.assertEqual(result["value"], "1000000")
        self.assertEqual(result["currency"], "CNY")
        self.assertEqual(result["dimension"], "ARQ")
        self.assertEqual(result["conversion"], {"from": "百万元", "to": "元", "power10": 6})
        self.assertEqual(result["original_value"], "1")

    def test_D09_08_error(self):
        for invalid in ({"currency": ""}, {"currency": "UNK"}, {"currency": "ZZZ"}, {"reportperiod": None},
                        {"reportperiod": "2024-02-31"}, {"fiscalperiod": "2024-FY"},
                        {"dimension": "MRQ"}, {"dimension": ""}, {"unit": "?"}):
            with self.subTest(invalid=invalid):
                self.assertFalse(normalize_financial(FACT | invalid)["usable"])

    def test_D09_08_acceptance(self):
        converted = normalize_financial(FACT, "万元")
        self.assertEqual(converted["value"], "100")
        self.assertEqual(converted["unit"], "万元")
        self.assertEqual(converted["conversion"]["from"], "百万元")
        restored = normalize_financial(converted, converted["conversion"]["from"])
        self.assertEqual((restored["value"], restored["unit"]), ("1", "百万元"))

    def test_decimal_precision_zero_and_invalid_amounts(self):
        amount = "123456789012345678901234567890.123456"
        self.assertEqual(normalize_financial(FACT | {"value": amount})["value"],
                         "123456789012345678901234567890123456")
        self.assertEqual(normalize_financial(FACT | {"value": 0})["value"], "0")
        for value in (True, "NaN", "Inf", "1e9999999", None, "1_2"):
            self.assertFalse(normalize_financial(FACT | {"value": value})["usable"])

    def test_D09_09_ok(self):
        adjusted = price_semantics(PRICE)
        self.assertEqual(adjusted["uses"], ["total_return"])
        self.assertEqual(adjusted["actions"], PRICE["actions"])
        raw = price_semantics(PRICE | dict(field="closeunadj", adjustment="raw"))
        self.assertEqual(raw["uses"], ["execution", "ledger"])
        split = price_semantics(PRICE | dict(field="close", adjustment="split"))
        self.assertEqual(split["uses"], ["price_return"])

    def test_D09_09_error(self):
        for adjustment in ("unknown", "", None):
            result = price_semantics(PRICE | {"adjustment": adjustment})
            self.assertFalse(result["usable"])
            self.assertEqual(result["uses"], [])

    def test_D09_09_acceptance(self):
        self.assertNotIn("execution", price_semantics(PRICE)["uses"])
        for field in ("closeadj", "close", "high", "low"):
            relabel = price_semantics(PRICE | dict(field=field, adjustment="raw"))
            self.assertEqual(relabel["uses"], [])

    def test_action_duplicates_and_bad_prices(self):
        action = PRICE["actions"][0]
        for changes in (dict(value=-1), dict(value=0), dict(value="NaN"),
                        dict(actions=[action, action]), dict(actions=[dict(action, type="?")]),
                        dict(actions=[dict(action, effective_at="2024-04-12")])):
            self.assertFalse(price_semantics(PRICE | changes)["usable"])


class Visibility(TestCase):
    def test_D09_10_ok(self):
        rows = [version(key="B"), version()]
        snapshot = as_of(rows, at(13), "replay")
        self.assertEqual([r["key"] for r in snapshot["rows"]], ["A", "B"])
        self.assertEqual(snapshot["rows"][0]["processed_at"], at(13))
        self.assertEqual(snapshot["gaps"], [])
        self.assertEqual(len(snapshot["snapshot_id"]), 64)
        self.assertEqual(as_of(rows[::-1], at(13), "replay"), snapshot)
        self.assertNotEqual(as_of(rows, at(13))["snapshot_id"], snapshot["snapshot_id"])
        self.assertEqual(json.loads(json.dumps(snapshot, allow_nan=False)), snapshot)

    def test_D09_10_error(self):
        for changes in (dict(available_at=None), dict(verified=False), dict(verified=1),
                        dict(evidence_ref=" "), dict(published_at=None), dict(available_at=at(3))):
            result = as_of([version(**changes)], at(15))
            self.assertEqual(result["rows"], [])
            self.assertFalse(result["gaps"][0]["strict_history"])

    def test_D09_10_acceptance(self):
        original = version()
        revised = version(revision=2, revised_at=at(10), published_at=at(10),
                          available_at=at(10), data={"value": "99"}, evidence_ref="amendment")
        for mode in ("research", "replay"):
            snapshot = as_of([revised, original], at(6), mode)
            self.assertEqual(snapshot, as_of([original], at(6), mode))
            self.assertNotIn("amendment", json.dumps(snapshot))
            if mode == "research":
                self.assertEqual(snapshot["rows"][0]["data"]["value"], "1")
                self.assertNotIn("received_at", snapshot["rows"][0])
            else:
                self.assertEqual(snapshot["rows"], [])
        self.assertEqual(as_of([original, revised], at(10))["rows"][0]["revision"], 2)

    def test_receipt_and_processing_are_both_required(self):
        for changes in (dict(received_at=None), dict(processed_at=None),
                        dict(processed_at=at(11)), dict(processed_at=at(20)), dict(received_at=at(17))):
            rows = [version(**changes)]
            self.assertEqual(as_of(rows, at(16), "replay")["rows"], [])
            self.assertEqual(len(as_of(rows, at(16))["rows"]), 1)
        self.assertEqual(as_of([version()], at(12), "replay")["rows"], [])

    def test_timezones_and_half_open_interval(self):
        row = version(effective_from=at(7), effective_to=at(10))
        self.assertEqual(as_of([row], at(6))["rows"], [])
        self.assertEqual(len(as_of([row], "2024-04-12T17:07:00-04:00")["rows"]), 1)
        self.assertEqual(as_of([row], at(10))["rows"], [])
        self.assertEqual(as_of([version(effective_to=at(0))], at(6))["rows"], [])

    def test_strict_time_syntax_on_all_clocks(self):
        for bad in ("2024-04-12", at(6)[:-1], at(6).replace("T", "X"), at(6)[:-1]+"+02:60",
                    at(6)[:-1]+"-00:00", at(6)[:-1]+".0000001Z", "2024-02-30T21:06:00Z"):
            with self.assertRaises(ValueError):
                as_of([], bad)
            for field in ("available_at", "published_at", "received_at", "processed_at",
                          "effective_from", "effective_to", "revised_at"):
                self.assertEqual(as_of([version(**{field: bad})], at(15), "replay")["rows"], [])
        with self.assertRaises(ValueError):
            as_of([], at(6), "preview")

    def test_backdated_revision_and_pending_processing(self):
        second = version(revision=2, revised_at=at(10), processed_at=at(19))
        self.assertEqual(as_of([version(), second], at(6))["rows"][0]["revision"], 1)
        self.assertEqual(as_of([second, version()], at(15), "replay")["rows"][0]["revision"], 1)
        self.assertEqual(as_of([version(), second], at(19), "replay")["rows"][0]["revision"], 2)

    def test_known_expiry_never_revives_the_replaced_revision(self):
        original = version(received_at=at(5), processed_at=at(6))
        corrected = version(revision=2, revised_at=at(8), published_at=at(8),
                            available_at=at(8), received_at=at(8), processed_at=at(9),
                            effective_to=at(10), data={"value": "2"}, evidence_ref="expiry")
        for mode in ("research", "replay"):
            rows = [corrected, original]
            self.assertEqual(as_of(rows, at(7), mode), as_of([original], at(7), mode))
            self.assertEqual(as_of(rows, at(8), mode)["rows"][0]["revision"],
                             2 if mode == "research" else 1)
            self.assertEqual(as_of(rows, at(9), mode)["rows"][0]["revision"], 2)
            for minute in (10, 15):
                with self.subTest(mode=mode, minute=minute):
                    self.assertEqual(as_of(rows, at(minute), mode), as_of([], at(minute), mode))

    def test_expiry_processed_after_its_end_only_blocks_replay_once_known(self):
        rows = [version(processed_at=at(12)), version(revision=2, available_at=at(8),
                                                      effective_to=at(10), processed_at=at(13))]
        self.assertEqual(as_of(rows, at(12), "replay")["rows"][0]["revision"], 1)
        self.assertEqual(as_of(rows, at(13), "replay")["rows"], [])
        self.assertEqual(as_of(rows, at(12))["rows"], [])

    def test_contradictory_replay_clocks_cannot_hide_an_expiry(self):
        corrected = version(revision=2, available_at=at(8), effective_to=at(10),
                            received_at=at(13), processed_at=at(12))
        snapshot = as_of([version(), corrected], at(15), "replay")
        self.assertEqual(snapshot["rows"], [])
        self.assertEqual(snapshot["gaps"][0]["reasons"], ["processing_before_receipt"])

    def test_known_correction_can_also_move_the_start_forward(self):
        rows = [version(), version(revision=2, available_at=at(8), effective_from=at(17))]
        for mode in ("research", "replay"):
            with self.subTest(mode=mode):
                self.assertEqual(as_of(rows, at(15), mode)["rows"], [])
                self.assertEqual(as_of(rows, at(17), mode)["rows"][0]["revision"], 2)

    def test_future_or_expired_versions_do_not_poison_earlier_replay(self):
        original = version()
        expected = as_of([original], at(15), "replay")
        for changes in (dict(available_at=at(20)), dict(effective_from=at(17)),
                        dict(revised_at=at(19)), dict(effective_to=at(10))):
            later = version(revision=2, received_at=None, processed_at=None, **changes)
            self.assertEqual(as_of([later, original], at(15), "replay"), expected)

    def test_ambiguous_latest_or_bad_fact_never_falls_back(self):
        new = version(revision=2, available_at=at(8))
        for extra in ([new, new], [new, new | {"data": {"value": "2"}}],
                      [new | {"data": {"usable": False}}], [new | {"verified": False}]):
            snapshot = as_of([version(), *extra], at(9))
            self.assertFalse(snapshot["rows"])
            self.assertTrue(snapshot["gaps"])


SID = "SHARADAR:7"
SOURCE = dict(path="fixture", source_column="gp", original_fiscalperiod="2024-Q1",
              source_key=dict(ticker="ZZ", dimension="ARQ", date="2024-04-12",
                              reportperiod="2024-03-31"))
T7 = FACT | dict(ticker="ZZ", unit="currency", source_value="1", status="valid_native_fact",
                 qualifiers=[], currency_status="metadata_snapshot_not_historical_currency_proof",
                 filing_date="2024-04-12", available_at=at(0), source_ref=SOURCE)
GP = dict(security_id=SID, dimension="ARQ", ticker="ZZ", currency="CNY", ordinal=12,
          date="2024-04-12", reportperiod="2024-03-31", fiscalperiod="2024-Q1",
          same_day_tie=False, multiple_versions=True, modeled_utc=at(0),
          assets="500", gp="20", revenue="30", cor="10")
GRID = dict(permaticker=7, date="2024-04-12", source_row_id=0, field_issue_mask=0,
            closeadj="45", close="50", closeunadj="100")


def digest(payload):
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(encoded.encode("utf-8")).hexdigest()


# Each synthetic partition contains just the original row. Never attest a test mutation.
T7, GP, GRID = (row | {"partition_sha256": digest([row])} for row in (T7, GP, GRID))
GRID_REF = {"source_row_id": 0, "field": "closeadj"}
GP_REF = {"ordinal": 12, "field": "gp"}


def proof(ref, **changes):
    if ref == GRID_REF:
        kind, row, field = "price_grid", GRID, "closeadj"
    elif ref == GP_REF:
        kind, row, field = "gp_history", GP, "gp"
    else:
        kind, row, field = "t7_financial", T7, "gp"
    evidence = clock(source_ref=ref, security_id=SID, currency="CNY", unit="currency",
                     partition_sha256=row["partition_sha256"]) | changes
    return evidence | {"cell_sha256": digest([kind, field, row, evidence])}


def price_proof(**changes):
    return proof(GRID_REF, currency="USD", unit="USD/share", adjustment="full", **changes)


class LegacyContracts(TestCase):
    def assert_held(self, fact, reason):
        research = as_of([fact], at(15))["rows"]
        replay = as_of([fact], at(15), "replay")["rows"]
        self.assertEqual((fact["usable"], len(research), len(replay)), (False, 0, 0))
        self.assertEqual(fact["reason"], reason)
        self.assertFalse(fact["data"]["usable"])
        self.assertEqual(fact["data"].get("uses", []), [])

    def test_price_proof_is_bound_to_the_original_day_and_value(self):
        evidence = price_proof(actions=[])
        quote = adapt_price_grid(GRID, "closeadj", evidence)
        self.assertTrue(quote["usable"])
        for mode in ("research", "replay"):
            data = as_of([quote], at(15), mode)["rows"][0]["data"]
            self.assertEqual((data["date"], data["value"]), ("2024-04-12", "45"))
        for change in (dict(date="2024-04-11", closeadj="999"), dict(date="2024-04-11"),
                       dict(closeadj="999"), dict(closeadj=45)):
            with self.subTest(change=change):
                self.assert_held(adapt_price_grid(GRID | change, "closeadj", evidence),
                                 "cell_mismatch")
        for change in (dict(permaticker=8), dict(source_row_id=1)):
            with self.subTest(change=change):
                self.assert_held(adapt_price_grid(GRID | change, "closeadj", evidence),
                                 "source_mismatch")
        changed_actions = evidence | dict(actions=[dict(event_id="s", type="split",
                                                        effective_at=at(1), ratio="2")])
        self.assert_held(adapt_price_grid(GRID, "closeadj", changed_actions), "cell_mismatch")

    def test_history_proof_cannot_move_between_financial_observations(self):
        evidence = proof(GP_REF)
        self.assertTrue(adapt_gp_history(GP, "gp", evidence)["usable"])
        for change in (dict(gp="999"), dict(date="2024-04-11"), dict(modeled_utc=at(1)),
                       dict(ticker="XX"), dict(reportperiod="2024-03-30"),
                       dict(fiscalperiod="2024-Q2")):
            with self.subTest(change=change):
                self.assert_held(adapt_gp_history(GP | change, "gp", evidence), "cell_mismatch")

    def test_reader_proof_cannot_certify_two_consistently_rewritten_amounts_or_clocks(self):
        evidence = proof(SOURCE)
        self.assertTrue(adapt_t7_financial(T7, evidence)["usable"])
        for change in (dict(value="999", source_value="999"), dict(source_value="1.0"),
                       dict(available_at=at(1))):
            with self.subTest(change=change):
                self.assert_held(adapt_t7_financial(T7 | change, evidence), "cell_mismatch")

    def test_adapted_values_and_clocks_cannot_be_swapped_before_selection(self):
        for fact in (adapt_t7_financial(T7, proof(SOURCE)), adapt_gp_history(GP, "gp", proof(GP_REF)),
                     adapt_price_grid(GRID, "closeadj", price_proof(actions=[]))):
            for mode in ("research", "replay"):
                self.assertEqual(len(as_of([json.loads(json.dumps(fact))], at(15), mode)["rows"]), 1)
                for change in (dict(data=fact["data"] | dict(value="999")),
                               dict(available_at=at(4)), dict(effective_to=at(20))):
                    with self.subTest(key=fact["key"], mode=mode, field=next(iter(change))):
                        snapshot = as_of([fact | change], at(15), mode)
                        self.assertEqual(snapshot["rows"], [])
                        self.assertEqual(snapshot["gaps"][0]["reasons"], ["adapted_version_mismatch"])

    def test_stripped_or_pre_binding_adapter_output_is_not_a_verified_version(self):
        for fact in (adapt_t7_financial(T7, proof(SOURCE)), adapt_gp_history(GP, "gp", proof(GP_REF)),
                     adapt_price_grid(GRID, "closeadj", price_proof(actions=[]))):
            stripped = {k: v for k, v in fact.items() if k not in ("cell_sha256", "adapted_sha256")}
            old_data = {k: v for k, v in fact["data"].items() if k != "partition_sha256"}
            for row in (stripped, stripped | dict(data=old_data)):
                with self.subTest(key=fact["key"], partition="partition_sha256" in row["data"]):
                    snapshot = as_of([row], at(15))
                    self.assertEqual(snapshot["rows"], [])
                    self.assertEqual(snapshot["gaps"][0]["reasons"], ["missing_cell_binding"])

    def test_all_adapters_require_independent_partition_and_cell_evidence(self):
        for adapter, row, args, evidence in (
                (adapt_price_grid, GRID, ("closeadj",), price_proof(actions=[])),
                (adapt_gp_history, GP, ("gp",), proof(GP_REF)),
                (adapt_t7_financial, T7, (), proof(SOURCE))):
            other = digest("another partition")
            for field in ("partition_sha256", "cell_sha256"):
                incomplete = evidence.copy()
                del incomplete[field]
                with self.subTest(adapter=adapter.__name__, missing=field):
                    self.assert_held(adapter(row, *args, incomplete), "invalid_" + field)
            for raw, attestation, reason in (
                    (row | dict(partition_sha256=None), evidence, "invalid_partition_sha256"),
                    (row | dict(partition_sha256=other), evidence, "partition_mismatch"),
                    (row, evidence | dict(partition_sha256=other), "partition_mismatch"),
                    (row | dict(partition_sha256=other), evidence | dict(partition_sha256=other),
                     "cell_mismatch"),
                    (row, evidence | dict(cell_sha256="bad"), "invalid_cell_sha256"),
                    (row, evidence | dict(cell_sha256=other), "cell_mismatch"),
                    (row, evidence | dict(available_at=at(4)), "cell_mismatch"),
                    (row, evidence | dict(processed_at=at(12)), "cell_mismatch")):
                with self.subTest(adapter=adapter.__name__, reason=reason):
                    self.assert_held(adapter(raw, *args, attestation), reason)

    def test_no_inference_from_modeled_clock_grid_date_or_currency_snapshot(self):
        for result in (adapt_t7_financial(T7), adapt_gp_history(GP, "gp"),
                       adapt_price_grid(GRID, "closeadj")):
            self.assertFalse(result["usable"])
            self.assertFalse(as_of([result], at(15))["rows"])
            self.assertTrue(result["reason"])
            json.dumps(result, allow_nan=False)

    def test_reader_fact_uses_external_proof_and_preserves_source(self):
        fact = adapt_t7_financial(T7, proof(SOURCE))
        self.assertTrue(fact["usable"])
        self.assertFalse(as_of([fact], at(1))["rows"])
        data = as_of([fact], at(6))["rows"][0]["data"]
        self.assertEqual(data["source_ref"], SOURCE)
        self.assertEqual(data["security_id"], SID)
        self.assertEqual(data["field"], "gross_profit")
        self.assertEqual(data["source_value"], "1")
        for changes in (dict(status="ambiguous_latest_vintage"), dict(value=None),
                        dict(source_value="500"), dict(source_value=None),
                        dict(qualifiers=["zero_may_be_vendor_imputed_not_reported_zero"]),
                        dict(field="assets"), dict(reportperiod="2024-03-30")):
            self.assertFalse(adapt_t7_financial(T7 | changes, proof(SOURCE))["usable"])

    def test_gp_history_native_cells_only_and_no_ratio_or_tie(self):
        ref = {"ordinal": 12, "field": "gp"}
        fact = adapt_gp_history(GP, "gp", proof(ref))
        self.assertEqual(fact["key"], adapt_t7_financial(T7, proof(SOURCE))["key"])
        self.assertTrue(fact["usable"])
        self.assertEqual(fact["data"]["value"], "20")
        self.assertEqual(fact["data"]["source_ref"], ref)
        self.assertFalse(as_of([fact], at(1))["rows"])
        for changes in (dict(same_day_tie=True), dict(gp=""), dict(ordinal=-1),
                        dict(release_state="HELD_CLOCK"), dict(dimension="ART")):
            self.assertFalse(adapt_gp_history(GP | changes, "gp", proof(ref))["usable"])
        self.assertFalse(adapt_gp_history(dict(modeled_ratio=0.2, release_state="HELD_CLOCK"),
                                          "modeled_ratio", proof(ref))["usable"])

    def test_proof_cannot_move_across_cells_or_securities(self):
        for changes in (dict(source_ref={}), dict(security_id="SHARADAR:8"),
                        dict(currency="USD"), dict(unit="万元"), dict(verified="yes")):
            bad = adapt_t7_financial(T7, proof(SOURCE, **changes))
            self.assertFalse(bad["usable"])
            self.assertEqual(as_of([bad], at(20))["rows"], [])
        self.assertFalse(adapt_gp_history(GP, "assets", proof({"ordinal": 12, "field": "gp"}))["usable"])

    def test_grid_locator_zero_and_mask_missing_or_conflicting_basis(self):
        ref = {"source_row_id": 0, "field": "closeadj"}
        evidence = proof(ref, currency="USD", unit="USD/share", adjustment="full", actions=[])
        quote = adapt_price_grid(GRID, "closeadj", evidence)
        self.assertTrue(quote["usable"])
        data = as_of([quote], at(13), "replay")["rows"][0]["data"]
        self.assertEqual(data["security_id"], SID)
        self.assertEqual(data["date"], GRID["date"])
        self.assertEqual(data["uses"], ["total_return"])
        self.assertEqual(data["source_ref"], ref)
        for changes in (dict(source_row_id=-1), dict(field_issue_mask=1), dict(closeadj=None),
                        dict(date=None), dict(currency="EUR"),
                        dict(permaticker=True), dict(date="2024-04-30")):
            self.assertFalse(adapt_price_grid(GRID | changes, "closeadj", evidence)["usable"])
        self.assertFalse(adapt_price_grid(GRID, "closeadj", evidence | dict(adjustment="raw"))["usable"])

    def test_future_split_cannot_rewrite_already_available_quote(self):
        split = dict(event_id="s2", type="reverse_split", effective_at=at(16), ratio="0.5")
        evidence = proof({"source_row_id": 0, "field": "closeadj"}, currency="USD",
                         unit="USD/share", adjustment="full", actions=[split])
        result = adapt_price_grid(GRID, "closeadj", evidence)
        self.assertFalse(result["usable"])
        self.assertEqual(result["data"]["uses"], [])
        self.assertEqual(as_of([result], at(6))["rows"], [])
        self.assertEqual(result["reason"], "future_adjustment")
        current = adapt_price_grid(GRID, "closeadj", price_proof(
            actions=[split], available_at=at(16), received_at=at(17), processed_at=at(18)))
        self.assertEqual(as_of([current], at(16))["rows"][0]["data"]["actions"], [split])

    def test_json_roundtrip_and_detached_snapshots(self):
        request = json.loads(json.dumps(dict(record=T7, proof=proof(SOURCE))))
        before = json.dumps(request, sort_keys=True)
        fact = adapt_t7_financial(**request)
        result = as_of([fact], at(6))
        result["rows"][0]["data"]["source_ref"].clear()
        self.assertEqual(json.dumps(request, sort_keys=True), before)
        self.assertEqual(fact["data"]["source_ref"], SOURCE)
