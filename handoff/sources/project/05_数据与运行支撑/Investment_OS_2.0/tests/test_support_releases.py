"""The normal tests use memory. A child also exercises the real catalog on a private T7 DuckDB."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from domains.control.storage import guard, PROJECT, PORTAL
from domains.data_support import releases as r

CLOCK = "2026-02-01T00:00:00Z"
QUERY = dict(purpose="ROC10", view="prices", mode="historical",
             selector=dict(security_id="S1", start="2026-01-02", end="2026-01-02", basis="split"),
             fields=["close"], as_of="2026-01-02T21:06:00Z")
SCOPE = dict(eligible=True, views=["prices"], start="2026-01-01", end="2026-01-31")
VERSION = dict(version="synthetic-v1", status="PUBLISHED", usage={"ROC10": SCOPE})
ROW = dict(security_id="S1", observation_date="2026-01-02", purpose="ROC10", basis="split",
           quality="VERIFIED", published_at="2026-01-02T21:04:00Z", available_at="2026-01-02T21:05:00Z",
           ingested_at="2026-01-02T21:12:00Z", processed_at="2026-01-02T21:13:00Z",
           close="10.50", field_quality={"close": ["A"]})
EXPECTED = [{"security_id": "S1", "observation_date": "2026-01-02", "close": "10.50"}]


def evidence(query):
    return dict(request_sha256=r._query_pin(query), version="synthetic-v1", purpose="ROC10",
                licensed=True, license_ref="fixture", valid_from="2026-01-01T00:00:00Z",
                valid_until="2026-03-01T00:00:00Z", key_fields=["security_id", "observation_date"],
                expected_keys=[["S1", "2026-01-02"]], rows_sha256=r._query_pin(EXPECTED))


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.catalog = Mock()
        self.catalog.get_version.return_value = deepcopy(VERSION)
        self.catalog.check_eligibility.return_value = deepcopy(SCOPE)
        self.reply = dict(version="synthetic-v1", purpose="ROC10", rows=[deepcopy(ROW)])
        self.catalog.get_prices.return_value = self.reply

    def read(self, request=QUERY, grant=None):
        return r.verify_query(self.catalog, request, approval_ref="test", now=CLOCK,
                              resolve=lambda _: grant or evidence(request))

    def test_unpublished_and_ineligible_sources_are_not_queried(self):
        with patch.object(r, "_official", return_value={"status": "UNPUBLISHED", "version": None}):
            self.assertEqual(r.release_status()["eligible"], [])
            self.assertEqual(len(r.release_status()["pending"]), 5)
        self.catalog.get_version.return_value = {"status": "UNPUBLISHED"}
        with self.assertRaises(PermissionError):
            self.read()
        self.catalog.get_version.return_value = VERSION
        self.catalog.check_eligibility.return_value = dict(SCOPE, eligible=False)
        with self.assertRaises(PermissionError):
            self.read()
        self.catalog.get_prices.assert_not_called()

    def test_license_purpose_scope_and_clock_checked_before_access(self):
        for changes in (dict(licensed=False), dict(version="old"), dict(valid_until=CLOCK),
                        dict(request_sha256="e"*64), dict(purpose="NATR14")):
            with self.subTest(change=changes), self.assertRaises(PermissionError):
                self.read(grant=evidence(QUERY) | changes)
        self.catalog.get_prices.assert_not_called()

    def test_quality_unknown_field_and_scope_are_not_masked_by_row_status(self):
        for changes in (dict(field_quality={"close": ["A", "P"]}), dict(field_quality={"close": ["C"]}),
                        dict(basis="other"), dict(close="10.51"), dict(security_id="S2"),
                        dict(available_at="2026-01-02T21:06:01Z"), dict(quality="UNVERIFIED")):
            self.reply["rows"] = [dict(ROW, **changes)]
            with self.subTest(change=changes), self.assertRaises(ValueError):
                self.read()

    def test_historical_replay_and_independently_expected_keys(self):
        self.assertEqual(self.read()["rows"], EXPECTED)
        with self.assertRaisesRegex(ValueError, "not in system"):
            self.read(dict(QUERY, mode="replay"))
        for values in ([], [ROW, ROW]):
            self.reply["rows"] = values
            with self.assertRaises(ValueError):
                self.read()

    def test_revised_record_not_backdated_to_first_publication(self):
        for time in [None, "2026-01-02T21:10:00Z"]:
            row = dict(ROW, quality="CORRECTED_VERIFIED", revised_at=time)
            self.reply["rows"] = [row]
            with self.subTest(time=time), self.assertRaisesRegex(ValueError, "revision"):
                self.read()
        self.reply["rows"] = [dict(ROW, revised_at="2026-01-02T21:05:00Z",
                                    quality="CORRECTED_VERIFIED")]
        self.assertEqual(self.read()["rows"], EXPECTED)

    def test_unlicensed_field_as_key_is_denied_before_read(self):
        grant = evidence(QUERY)
        grant["key_fields"].append("unlicensed_metric")
        grant["expected_keys"][0].append("77")
        grant["rows_sha256"] = r._query_pin([dict(EXPECTED[0], unlicensed_metric="77")])
        self.reply["rows"] = [dict(ROW, unlicensed_metric="77")]
        with self.assertRaisesRegex(ValueError, "keys"):
            self.read(grant=grant)
        self.catalog.get_prices.assert_not_called()

    def test_all_typed_views_and_five_purposes(self):
        day = ROW["observation_date"]
        for view, purpose, selector in (
                ("security", "ROC10", dict(security_id="S1", day=day)),
                ("universe", "MOM12_1", dict(day=day)),
                ("fundamentals", "GP_AT", dict(security_id="S1", day=day, dimension="ARQ")),
                ("actions", "RETURN_LABELS", dict(security_id="S1", start=day, end=day)),
                ("holdings", "NATR14", dict(investorid="I", day=day))):
            # Synthetic call shapes only. Permissions never substitute for a live usage receipt.
            with self.subTest(view=view):
                scope = dict(SCOPE, views=[view])
                q = dict(QUERY, purpose=purpose, view=view, selector=selector, fields=["item"])
                grant = dict(evidence(q), purpose=purpose)
                expected = [{"security_id":"S1", "observation_date":day, "item":"fixture"}]
                grant["rows_sha256"] = r._query_pin(expected)
                self.catalog.get_version.return_value = dict(VERSION, usage={purpose:scope})
                self.catalog.check_eligibility.return_value = scope
                row = dict(ROW, **selector, purpose=purpose, item="fixture", field_quality={"item":["B"]})
                getattr(self.catalog, "get_" + view).return_value = dict(self.reply, purpose=purpose, rows=[row])
                self.assertEqual(self.read(q, grant)["rows"], expected)
                getattr(self.catalog, "get_" + view).assert_called_once_with(**selector, purpose=purpose)

    def test_future_observation_cannot_be_backdated(self):
        request = dict(QUERY, selector=dict(QUERY["selector"], end="2026-01-05"))
        grant = evidence(request)
        grant.update(expected_keys=[["S1","2026-01-05"]],
                     rows_sha256=r._query_pin([dict(EXPECTED[0], observation_date="2026-01-05")]))
        self.reply["rows"] = [dict(ROW, observation_date="2026-01-05")]
        with self.assertRaisesRegex(ValueError, "future observation"):
            self.read(request, grant)

    def test_no_mixed_version(self):
        self.catalog.get_version.side_effect = [VERSION, dict(VERSION, version="next")]
        with self.assertRaisesRegex(ValueError, "changed"):
            self.read()
        with self.assertRaisesRegex(ValueError, "duplicate"):
            r._decode(b'{"usage":{},"usage":{}}')

    def test_view_must_be_explicitly_listed(self):
        for views in ("prices_archive", {"prices": False}, ["prices", "prices"], ["prices", None]):
            scope = dict(SCOPE, views=views)
            self.catalog.get_version.return_value = dict(VERSION, usage={"ROC10": scope})
            self.catalog.check_eligibility.return_value = scope
            with self.subTest(views=views), self.assertRaises((PermissionError, ValueError)):
                self.read()
        self.catalog.get_prices.assert_not_called()

    def test_status_keeps_invalid_scope_pending_without_hiding_valid_scopes(self):
        scopes = {"MOM12_1": SCOPE, "GP_AT": dict(SCOPE, views=[]),
                  "NATR14": dict(SCOPE, start="2026-02-01"), "ROC10": dict(SCOPE, views="prices"),
                  "RETURN_LABELS": dict(SCOPE, end="not-a-date")}
        with patch.object(r, "_official", return_value=dict(VERSION, usage=scopes)):
            status = r.release_status()
        self.assertEqual(status["eligible"], ["MOM12_1"])
        self.assertEqual(status["pending"], list(r.USES[1:]))
        self.assertFalse(status["automatic_updates"])

    def test_blank_version_and_license_reference_are_refused(self):
        for field in ("license_ref", "version"):
            grant = evidence(QUERY)
            grant[field] = "  "
            self.catalog.get_version.return_value = dict(VERSION, version=grant["version"])
            with self.subTest(field=field), self.assertRaises((PermissionError, ValueError)):
                self.read(grant=grant)
        self.catalog.get_prices.assert_not_called()

    def test_bad_reference_stops_before_resolving(self):
        resolve = Mock(return_value=evidence(QUERY))
        with self.assertRaises((PermissionError, ValueError)):
            r.verify_query(self.catalog, QUERY, approval_ref="", resolve=resolve, now=CLOCK)
        resolve.assert_not_called()
        self.catalog.get_prices.assert_not_called()

    def test_revocation_wins_over_cached_license_flag(self):
        for changes in (dict(revoked=True), dict(status="revoked"), dict(disposition="deny"),
                        dict(revoked_at="2026-01-30T10:10:10Z")):
            with self.subTest(changes=changes), self.assertRaises(PermissionError):
                self.read(grant=evidence(QUERY) | changes)
        self.catalog.get_prices.assert_not_called()

    def test_wrong_approved_identity_or_date_stops_before_read(self):
        for keys in ([["S2", "2026-01-02"]], [["S1", "2026-01-01"]], [["S1", "2026-01-02", "x"]],
                     [["", "2026-01-02"]], [["S1", "2026-01-02"], ["S1", "2026-01-02"]]):
            with self.subTest(keys=keys), self.assertRaises(ValueError):
                self.read(grant=dict(evidence(QUERY), expected_keys=keys))
        self.catalog.get_prices.assert_not_called()

    def test_blank_or_invalid_input_digest_stops_before_read(self):
        for pin in (" ", None, "g"*64):
            with self.subTest(pin=pin), self.assertRaises((PermissionError, ValueError)):
                self.read(grant=dict(evidence(QUERY), rows_sha256=pin))
        self.catalog.get_prices.assert_not_called()

    def test_read_cannot_turn_replay_into_historical(self):
        req = deepcopy(QUERY)
        req["mode"] = "replay"
        grant = evidence(req)

        def read(**params):
            req["mode"] = "historical"
            return self.reply

        self.catalog.get_prices.side_effect = read
        with self.assertRaises(ValueError):
            self.read(req, grant)
        self.catalog.get_prices.assert_called_once()

    def test_approval_cannot_substitute_selector(self):
        req = deepcopy(QUERY)
        grant = evidence(req)

        def resolve(ref):
            req["selector"]["basis"] = "other"
            return grant

        with self.assertRaises((ValueError, PermissionError)):
            r.verify_query(self.catalog, req, approval_ref="fixture", resolve=resolve, now=CLOCK)
        self.catalog.get_prices.assert_not_called()

    def test_withdrawal_on_final_check_does_not_alias_first_scope(self):
        scope = deepcopy(SCOPE)
        self.catalog.get_version.return_value = dict(VERSION, usage={"ROC10": scope})

        def lookup(purpose):
            if self.catalog.get_prices.called:
                scope["eligible"] = False
            return scope

        self.catalog.check_eligibility.side_effect = lookup
        with self.assertRaisesRegex(ValueError, "changed"):
            self.read()
        self.catalog.get_prices.assert_called_once()

    def test_approval_change_during_read_is_rejected(self):
        grant = evidence(QUERY)

        def read(**params):
            grant["licensed"] = False
            return self.reply

        self.catalog.get_prices.side_effect = read
        with self.assertRaisesRegex(ValueError, "changed"):
            self.read(grant=grant)

    def test_independent_scope_and_valid_replay_are_accepted(self):
        req = dict(QUERY, mode="replay", as_of=ROW["processed_at"])
        self.catalog.get_version.return_value = dict(VERSION, usage={
            "ROC10": deepcopy(SCOPE), "GP_AT": dict(SCOPE, eligible=False)})
        result = self.read(req)
        self.assertEqual(result["rows"], EXPECTED)
        self.assertEqual(result["purpose"], "ROC10")
        self.assertEqual(result["release_sha256"], r._query_pin(self.catalog.get_version.return_value))
        self.assertEqual(self.catalog.check_eligibility.call_count, 2)

    def test_withdrawn_or_ineligible_approval_prevents_access(self):
        for changes in (dict(eligible=False), dict(eligible=1), dict(eligible=None),
                        dict(withdrawn_at=CLOCK), dict(withdrawn_at="")):
            with self.subTest(changes=changes), self.assertRaises(PermissionError):
                self.read(grant=evidence(QUERY) | changes)
        self.catalog.get_prices.assert_not_called()

    def test_conflicting_use_flags_do_not_hide_other_approved_scopes(self):
        for changes in (dict(licensed=False), dict(disposition="deny"), dict(status="withdrawn"),
                        dict(revoked=True), dict(revoked_at=CLOCK), dict(withdrawn_at=CLOCK)):
            scope = SCOPE | changes
            version = dict(VERSION, usage={"MOM12_1": SCOPE, "ROC10": scope})
            self.catalog.get_version.return_value = version
            self.catalog.check_eligibility.return_value = scope
            with self.subTest(changes=changes), patch.object(r, "_official", return_value=version):
                self.assertEqual(r.release_status()["eligible"], ["MOM12_1"])
                with self.assertRaises(PermissionError):
                    self.read()
        self.catalog.get_prices.assert_not_called()

    def test_restrictions_checked_for_each_use_before_read_and_on_return(self):
        for purpose in r.USES:
            self.catalog.get_version.return_value = dict(VERSION, usage={purpose: SCOPE})
            request = dict(QUERY, purpose=purpose)
            grant = dict(evidence(request), purpose=purpose, eligible=True, withdrawn_at=None)
            self.reply["purpose"] = self.reply["rows"][0]["purpose"] = purpose
            with self.subTest(purpose=purpose):
                self.catalog.get_prices.reset_mock()
                with self.assertRaises(PermissionError):
                    self.read(request, dict(grant, withdrawn_at=CLOCK))
                self.catalog.get_prices.assert_not_called()
                self.assertEqual(self.read(request, grant)["rows"], EXPECTED)
                resolver = Mock(side_effect=[grant, dict(grant, withdrawn_at=CLOCK)])
                with self.assertRaisesRegex(ValueError, "release changed during read"):
                    r.verify_query(self.catalog, request, approval_ref="fixture", resolve=resolver, now=CLOCK)
                self.assertEqual(resolver.call_count, 2)

    def test_native_catalog_private_duckdb(self):
        python = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/environment/.venv/bin/python"
        root = guard.ROOT / ".临时计算"
        guard.require_external_output(root)
        with tempfile.TemporaryDirectory(dir=root, prefix="support-catalog-") as private:
            run = subprocess.run([str(python), "-B", str(Path(__file__).resolve()), private],
                                 cwd=PORTAL, text=True, capture_output=True, check=False, timeout=40,
                                 env=guard.calculation_environment(root))
            self.assertEqual(run.returncode, 0, run.stderr[-800:])
            result = json.loads(run.stdout)
            self.assertEqual(result["rows"], EXPECTED)
            self.assertEqual(result["version"], "synthetic-v1")


def _roundtrip(root):
    guard.require_external_output(root)
    if root.parent != guard.ROOT / ".临时计算" or root.resolve() != root or any(root.iterdir()):
        raise ValueError("only use a new private directory")
    sys.path.insert(0, str(PROJECT / "tools/金融数据中心"))
    import catalog
    import center
    import duckdb
    db = root / "fixture.duckdb"
    with duckdb.connect(str(db)) as cx:
        cx.execute("CREATE SCHEMA official")
        cx.execute("""CREATE TABLE official.prices AS SELECT 'S1' security_id, '2026-01-02' observation_date,
                   'ROC10' purpose, 'split' basis, 'VERIFIED' quality, '2026-01-02T21:04:00Z' published_at,
                   '2026-01-02T21:05:00Z' available_at, '10.50' AS close, {'close':['A']} field_quality""")
    manifest = root / "manifest.json"
    manifest.write_text(json.dumps(dict(VERSION, database=str(db), database_sha256=sha256(db.read_bytes()).hexdigest())))
    pointer = root / "current.json"
    pointer.write_text(json.dumps(dict(manifest=str(manifest), sha256=sha256(manifest.read_bytes()).hexdigest())))
    # center.guard captured its default path when imported. Pass the fixture
    # directory explicitly and run all original volume and free-space checks.
    checked = []

    def fixture_guard():
        center.guard(path=root)
        checked.append(root)

    with (patch.object(center, "O", root), patch.object(catalog, "O", root),
          patch.object(catalog, "LIVE", pointer), patch.object(catalog, "guard", fixture_guard)):
        result = r.verify_query(catalog, QUERY, approval_ref="fixture", resolve=lambda _: evidence(QUERY), now=CLOCK)
        if not checked:
            raise AssertionError("catalog did not check its isolated volume")
        manifest.write_bytes(b"{}")
        try:
            catalog.get_version()
        except ValueError:
            return result
        raise AssertionError("manifest tampering not detected")


if __name__ == "__main__":
    print(json.dumps(_roundtrip(Path(sys.argv[1]))))
