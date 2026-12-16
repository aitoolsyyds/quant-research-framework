"""Run through tools/quant_results_volume.py. No real data or production paths."""
import hashlib
import json
import os
import runpy
import sqlite3
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

from domains.data_support import storage as s


class StoreTests(unittest.TestCase):
    def setUp(self):
        temp = s.guard.ROOT / ".临时计算"
        self.assertEqual(temp, temp.resolve(strict=True))
        s.guard.require_external_output(temp)
        self.assertEqual(temp.stat().st_dev, s.guard.MOUNT.stat().st_dev)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=temp, prefix="d09-")))
        self.path = self.root / "store"
        self.store = s.IsolatedStore(self.path)

    def publish(self, version="v1", inputs="r1", payload=None):
        return self.store.publish("units", version, inputs, s.fixed_input() if payload is None else payload,
                                  writer="fixture")

    def test_legacy_import_checks_volume_and_directory_replacement(self):
        state = self.root / "portal"
        state.mkdir()
        entry = self.root / "entry"
        entry.symlink_to(state)
        db = sqlite3.connect(state / "policies.sqlite3")
        try:
            db.execute("CREATE TABLE example (id INTEGER)")
        finally:
            db.close()
        with patch.object(s.control_storage, "STATE", state), patch.object(s.control_storage, "ENTRY", entry):
            self.assertEqual(runpy.run_module("domains.t7_storage")["STATE"], state)
            check = s.control_storage.verify_storage

            def change():
                check()
                state.rename(self.root / "moved")
                state.mkdir()

            with patch.object(s.control_storage, "verify_storage", side_effect=change):
                with self.assertRaisesRegex(RuntimeError, "changed during"):
                    runpy.run_module("domains.t7_storage")

    def test_D09_14_ok(self):
        """稳定只读引用及发布记录。"""
        ref = self.publish()
        self.assertEqual((ref["writer"], ref["policy"], ref["version"]), ("fixture", "keep", "v1"))
        self.assertEqual(self.store.lookup("units", "v1", "r1"), ref)
        self.assertEqual(len(ref["sha256"]), 64)
        artifact = self.path / (ref["key"] + ".json")
        self.assertEqual(stat.S_IMODE(artifact.stat().st_mode) & 0o222, 0)
        self.assertEqual(artifact.stat().st_nlink, 1)
        rows = self.store.read(json.loads(json.dumps(ref)))
        rows.clear()
        self.assertEqual(self.store.read(ref), s.fixed_input())
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("units", "v1", "r2")
        other = self.publish(inputs="r2", payload=[1])
        self.assertNotEqual(ref["key"], other["key"])
        self.assertEqual(self.store.read(other), [1])

    def test_D09_14_error(self):
        """写入中断不能留下看似完整的新版本。"""
        with patch.object(os, "fsync", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.publish()
        self.assertEqual(list(self.path.iterdir()), [])
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("units", "v1", "r1")

    def test_D09_14_acceptance(self):
        """发布时模拟中断，旧完整版本仍可读取。"""
        original = self.publish()
        with patch.object(os, "link", side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                self.publish("v2", payload=[2])
        self.assertEqual(self.store.read(original), s.fixed_input())
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("units", "v2", "r1")
        self.assertEqual(self.store.read(self.publish("v2", payload=[2])), [2])
        with self.assertRaises(FileExistsError):
            self.publish(payload=[0])
        self.assertEqual(self.store.read(original), s.fixed_input())

    def test_D09_15_ok(self):
        """备份索引、恢复差异和演练结果。"""
        ref = self.publish()
        index = self.store.backup(ref)
        data = (self.path / ("backup-" + ref["key"] + ".json")).read_bytes()
        self.assertEqual(index, dict(reference=ref, bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
        target = s.IsolatedStore(self.root / "drill")
        bad = dict(index, bytes=0, sha256="0" * 64)
        self.assertEqual(self.store.restore(bad, target), dict(ok=False, differences=["bytes", "sha256"]))
        self.assertEqual(list((self.root / "drill").iterdir()), [])
        self.assertEqual(self.store.restore(json.loads(json.dumps(index)), target),
                         dict(ok=True, differences=[], reference=ref))
        self.assertEqual(target.read(ref), s.fixed_input())

    def test_D09_15_error(self):
        """备份损坏或缺件不标成功；不覆盖当前有效状态。"""
        ref = self.publish()
        index = self.store.backup(ref)
        target = s.IsolatedStore(self.root / "drill")
        active = target.publish("units", "v1", "r1", [99], writer="current")
        with self.assertRaises(FileExistsError):
            self.store.restore(index, target)
        with self.assertRaises(ValueError):
            self.store.restore(index, self.store)
        backup = self.path / ("backup-" + ref["key"] + ".json")
        backup.unlink()
        backup.write_bytes(b"{}")
        for difference in ("corrupt backup", "missing backup"):
            self.assertEqual(self.store.restore(index, target), dict(ok=False, differences=[difference]))
            self.assertEqual(target.read(active), [99])
            self.assertEqual(self.store.read(ref), s.fixed_input())
            if backup.exists():
                backup.unlink()

    def test_D09_15_acceptance(self):
        """从副本恢复后，固定查询与原版一致。"""
        ref = self.publish()
        expected = s.fixed_query(self.store.read(ref))
        self.assertEqual(expected, 5)
        index = self.store.backup(ref)
        (self.path / (ref["key"] + ".json")).unlink()
        target = s.IsolatedStore(self.root / "drill")
        self.assertTrue(self.store.restore(index, target)["ok"])
        restored = target.lookup("units", "v1", "r1")
        self.assertEqual(restored, ref)
        self.assertEqual(s.fixed_query(target.read(restored)), expected)

    def test_intact_wrong_version_cannot_restore(self):
        first = self.store.backup(self.publish())
        second = self.store.backup(self.publish("v2"))
        original = self.path / ("backup-" + first["reference"]["key"] + ".json")
        other = self.path / ("backup-" + second["reference"]["key"] + ".json")
        original.unlink()
        other.rename(original)
        target = s.IsolatedStore(self.root / "drill")
        self.assertFalse(self.store.restore(first, target)["ok"])
        self.assertEqual(list((self.root / "drill").iterdir()), [])

    def test_D09_16_acceptance(self):
        """指定环境能读取固定输入并写出可核对产物。"""
        report = s.run_sample(self.store)
        self.assertTrue(report["ok"])
        self.assertEqual(report["node"], s.sys.executable)
        self.assertEqual(report["resources"]["volume"], s.guard.UUID)
        self.assertEqual(report["output"]["input_version"], report["source"]["sha256"])
        self.assertEqual(self.store.read(report["source"]), s.fixed_input())
        artifact = self.path / (report["output"]["key"] + ".json")
        record, payload = json.loads(artifact.read_bytes())
        self.assertEqual(record, report["output"])
        self.assertEqual(payload, {"A": 5})

    def test_reject_redirected_or_reused_directories(self):
        alias = self.root / "alias"
        alias.symlink_to(self.path, target_is_directory=True)
        for bad in (Path("relative"), Path("/tmp/rejected"), s.TEMP, self.path,
                    alias / "child", self.root / ".." / "escape"):
            with self.subTest(path=bad), self.assertRaises((OSError, ValueError, RuntimeError)):
                s.IsolatedStore(bad)
        self.assertEqual(list(self.path.iterdir()), [])
        self.path.rename(self.root / "original")
        self.path.mkdir()
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(list(self.path.iterdir()), [])

    def test_reject_linked_files_and_dangling_destination(self):
        ref = self.publish()
        data = self.path / (ref["key"] + ".json")
        other = self.root / "other"
        other.hardlink_to(data)
        with self.assertRaises(RuntimeError):
            self.store.read(ref)
        data.unlink()
        data.symlink_to(other)
        with self.assertRaises((OSError, RuntimeError)):
            self.store.read(ref)
        other.unlink()
        with self.assertRaises(FileExistsError):
            self.publish()
        self.assertFalse(other.exists())

    def test_device_or_volume_change_stops_publication(self):
        with patch.object(s.guard, "UUID", "wrong-volume"):
            with self.assertRaises(RuntimeError):
                self.publish()
        original = s.guard.require_external_output
        with patch.object(s.guard, "require_external_output",
                          side_effect=[original(self.path), RuntimeError("disconnected")]):
            with self.assertRaisesRegex(RuntimeError, "disconnected"):
                self.publish()
        self.assertEqual(list(self.path.iterdir()), [])

    def test_invalid_metadata_payload_and_tampering(self):
        for value in (float("nan"), float("inf"), {"a": object()}, {1: "ambiguous"}):
            with self.assertRaises((ValueError, TypeError)):
                self.publish(payload=value)
        for field in ({"writer": ""}, {"writer": "test", "policy": "overwrite"}):
            with self.assertRaises(ValueError):
                self.store.publish("x", "1", "i", [], **field)
        ref = self.publish()
        with self.assertRaises(ValueError):
            self.store.read(dict(ref, writer="another"))
        data = self.path / (ref["key"] + ".json")
        raw = data.read_bytes()
        data.unlink()
        data.write_bytes(raw.replace(b'"units":3', b'"units":9'))
        with self.assertRaises(ValueError):
            self.store.lookup("units", "v1", "r1")


class EnvironmentTests(unittest.TestCase):
    def test_D09_16_ok(self):
        """环境清单、可用项和缺依赖。"""
        inventory = {"python": {"version": "3.12", "ran": True}}
        report = s.environment_report("node", inventory, {"python": "3.12", "absent": "1"},
                                      resources={"cores": 2})
        self.assertEqual(report["inventory"], inventory)
        self.assertEqual(report["resources"], {"cores": 2})
        self.assertEqual(report["available"], ["python"])
        self.assertEqual(report["missing"], ["absent"])
        self.assertFalse(report["ok"])

    def test_D09_16_error(self):
        """工具安装存在但不能运行，标记未通过。"""
        for item in ({"version": "1", "ran": False}, {"version": "1"},
                     {"version": "1", "ran": "yes"}, {"version": "2", "ran": True}):
            report = s.environment_report("node", {"tool": item}, {"tool": "1"}, resources={})
            self.assertFalse(report["ok"])
            self.assertEqual(report["available"], [])
            self.assertEqual(report["failed"], ["tool"])
