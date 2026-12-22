"""Read-only integration checks against the pinned T7 metadata and in-memory faults."""

import json
from pathlib import Path
import unittest
from unittest.mock import patch

from domains.portal import catalogue


class CatalogueTest(unittest.TestCase):
    def test_volume_unavailable_does_not_read_or_expose_exception(self):
        with patch.object(catalogue.guard, "require_external_output", side_effect=RuntimeError("/Users/private")), \
                patch.object(catalogue.releases, "_file") as read:
            result = catalogue.summary()
        read.assert_not_called()
        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["rows"], [])
        self.assertNotIn("/Users/", json.dumps(result))

    def test_frozen_catalogue(self):
        result = catalogue.summary()
        self.assertEqual(result["status"], "ok", result.get("message"))
        rows = result["rows"]
        self.assertEqual(len(rows), 578)
        self.assertEqual(len({r["factor_id"] for r in rows}), 527)
        self.assertEqual(len({r["definition_sha256"] for r in rows}), 24)
        self.assertEqual(len({(r["factor_id"], r["component_id"]) for r in rows}), 578)
        self.assertEqual(result["source_sha256"],
                         "c9a7d35c1ab9d5c95d624100afc9839f86efc071dcfc1f3c1339d76c4683a59f")
        self.assertNotRegex(json.dumps(result, ensure_ascii=False, allow_nan=False),
                            r"/Users/|/Volumes/|https?://|@|\.sqlite|\.parquet|\.py\b|\.csv|\.json")
        self.assertEqual({r["component_id"] for r in rows if r["factor_id"] == "TALIB::MACD"},
                         {"outMACD", "outMACDSignal", "outMACDHist"})
        factors = {r["factor_id"]: r for r in rows}
        self.assertIn("快减慢", factors["TALIB::MACD"]["formula"])
        self.assertIn("总资产", factors["JKP153:gp_at"]["purpose"])
        self.assertEqual(factors["TALIB::CDL2CROWS"]["name"], "两只乌鸦")
        self.assertEqual(json.loads(factors["TALIB::ROC"]["parameters"]), {"timeperiod": 10})
        for row in rows:
            self.assertTrue(all(row[k] for k in ("purpose", "formula", "version", "definition", "legacy_coverage")))
            self.assertIn("未核实", row["coverage"])
            self.assertIn("待核对", row["verification"])
            self.assertIn("待核对", row["effectiveness"])
            self.assertIn("未核实", row["adoption"])
            self.assertTrue({"score", "calculator", "entry", "factor_directory", "required_roles"}.isdisjoint(row))

    def test_changed_bytes_reject_whole_catalogue(self):
        read = Path.read_bytes
        for suffix in (".csv", ".json"):
            seen = []

            def changed(path):
                raw = read(path)
                if path.suffix == suffix:
                    seen.append(path.name)
                    return raw + b" "
                return raw

            with self.subTest(suffix=suffix), patch.object(Path, "read_bytes", changed):
                result = catalogue.summary()
                self.assertTrue(seen)
                self.assertEqual(result["status"], "unavailable")
                self.assertEqual(result["rows"], [])

    def test_matching_counts_do_not_hide_wrong_definition_version(self):
        decode = catalogue.releases._decode

        def mismatch(raw):
            document = decode(raw)
            spec = next(iter(document["definitions"].values()))
            spec["route_version"] = "unrelated"
            return document

        with patch.object(catalogue.releases, "_decode", mismatch):
            self.assertEqual(catalogue.summary()["status"], "unavailable")
