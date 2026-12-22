"""Only the pinned small metadata files may be opened by the quality subview."""

import json
from pathlib import Path
import unittest
from unittest.mock import patch

from domains.portal import quality


class QualityTest(unittest.TestCase):
    def test_frozen_metadata_only(self):
        opened = []
        read = Path.read_bytes

        def observe(path):
            opened.append(path)
            return read(path)

        with patch.object(Path, "read_bytes", observe):
            data = quality.summary()
        self.assertEqual(data["status"], "ok")
        self.assertEqual(len(opened), 6)
        self.assertEqual({p.name for p in opened}, {"版本清单.json", "候选目录.json", "Q01下载完整性.json",
                                                  "字段及用途边界.json", "20261213-条款与账户证据.json", "Q21_usage.json"})
        self.assertEqual((data["snapshot"], data["rules"]), ("20261213-r1", "quality-v2.1-r1"))
        self.assertEqual((data["tables"], data["fields"], data["partitions"]), (14, 303, 255))
        receipts = data["receipts"]
        q, b, a, u = (receipts[code] for code in ("Q01", "B07", "A07", "Q21"))
        self.assertEqual((q["verified"], q["rows"]), (255, 205208582))
        self.assertEqual(sum(b["rows"].values()), q["rows"])
        self.assertEqual((b["fields"]["E"], b["rows"]["E"]), (94, 43))
        self.assertEqual([a[k] for k in ("contract", "retention", "cloud")], [False]*3)
        uses = {x["purpose"]: x for x in u["purposes"]}
        self.assertEqual(len(uses), 5)
        self.assertTrue(all(x["eligible"] is False and x["gaps"] for x in uses.values()))
        self.assertIsNone(uses["RETURN_LABELS"]["keys"])
        self.assertEqual(uses["MOM12_1"]["unknown"], 55273)
        self.assertEqual(uses["ROC10"]["keys"], 7265747)
        self.assertNotRegex(json.dumps(data, ensure_ascii=False, allow_nan=False),
                            r"/Volumes/|/Users/|https?://|@|\.parquet|\.sqlite|\.html|recorded_plan|source_files")

    def test_drift_is_local_to_receipt(self):
        read = Path.read_bytes
        for code, (target, _) in quality._PINS.items():
            def corrupt(path):
                return read(path) + (b" " if path == target else b"")

            with self.subTest(code=code), patch.object(Path, "read_bytes", corrupt):
                result = quality.summary()
                self.assertEqual(result["status"], "partial")
                self.assertEqual(result["missing"], [code])
                self.assertEqual(set(result["receipts"]), set(quality._PINS) - {code})

    def test_unavailable_volume_or_plan(self):
        with patch.object(quality.guard, "require_external_output", side_effect=RuntimeError("/Volumes/private")), \
                patch.object(quality.r, "_file") as read:
            result = quality.summary()
        read.assert_not_called()
        self.assertEqual(result["status"], "unavailable")
        self.assertNotIn("/Volumes", str(result))
        with patch.object(Path, "read_bytes", return_value=b"{}"):
            self.assertEqual(quality.summary()["status"], "unavailable")

    def test_foreign_snapshot_and_unrelated_usage_rejected(self):
        with self.assertRaises(ValueError):
            quality._project("B07", dict(plan=quality._PLAN, snapshot="other", version=quality.r.RULESET), set(), {})
        with self.assertRaises(ValueError):
            quality._project("Q21", dict(catalog="other", purposes={}), set(), {"binding": {"catalog_db": "expected"}})
