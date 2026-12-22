"""Entirely in-memory evidence. Never open the real volume, accounts or logs."""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from domains.acceptance import delivery as d


AT = "2020-01-01T00:00:00+00:00"
NEW = "2020-01-02T00:00:00+00:00"
PRIVATE = "/Users/private/contact.invalid"
PIN = "b" * 64
read_pinned = d._read
detect_drift = d._drift


class Delivery(unittest.TestCase):
    def setUp(self):
        # All fifteen routes and shared upstream references, with no dependency on local specs.
        ids = ["D00-09", "D00-07", "D00-05", "D00-10", "F03-01", "S02-02", "S02-05",
               "S02-03", "S04-14", "S04-01", "R01", "X01", "X08", "S07-01", "S08-01",
               "D09-13", "S01-05"]
        ids.extend(f"S01-{i}" for i in range(100, 100 + 148 - len(ids)))
        self.features, self.rows, self.drift = {}, {}, {}
        self.paths = {i: {"source.py", "test.py"} for i in ids}
        self.files = {"source.py": "a" * 64, "test.py": "c" * 64}
        for key in ids:
            cases = [dict(name=key + suffix, expected="answer " + suffix)
                     for suffix in ("ok", "error", "acceptance")]
            deps = [] if key == "D09-13" else ["D09-13"]
            self.features[key] = dict(id=key, name=key, module="module", owner="00/tasks.py",
                                      input="input", handoff="handoff", case="scene", testDesign=cases,
                                      deps=deps, implementation=dict(sha256=PIN))
            status = "本次范围通过" if key == "D09-13" else "待正式数据交接"
            self.rows[key] = dict(name=key, module="00/tasks.py", source=PIN, depends=deps,
                                  criterion=cases[-1]["expected"], formal_dependencies=deps,
                                  formal_passed=False, status=status, observation=PRIVATE)
            self.drift[key] = {}
        self.drift["S01-05"] = {"changed": 1}
        self.last = dict(completed=AT, tests=2201)
        self.table = dict(items=self.rows, stage=dict(sha256=PIN, tested_at=AT), at=AT,
                          source_version=dict(sha256=d.BASELINE.mapping_sha256),
                          formal_business_passed=0, management_only=["D09-13"],
                          counts={"本次范围通过": 1, "待正式数据交接": 147})
        self.extra = dict(schema="delivery-recheck-v1", completed=NEW, stage_sha256=PIN,
                          checklist_sha256=d.BASELINE.checklist_sha256, files=self.files.copy(),
                          items={"S01-05": [c | dict(passed=True) for c in self.features["S01-05"]["testDesign"]]})
        self.guard = self.enterContext(patch.object(d.guard, "require_external_output"))
        self.enterContext(patch.object(d, "_design", return_value=self.features))
        self.enterContext(patch.object(d, "_isolation", return_value=(self.last, PIN)))
        self.enterContext(patch.object(d, "_drift", return_value=(self.drift, self.paths, self.files)))
        self.read = self.enterContext(patch.object(
            d, "_read", side_effect=lambda path, pin: self.table if path.name == d.BASELINE.checklist else self.extra))

    @staticmethod
    def hook():
        return "new.json", PIN

    def test_unique_primary_pages_and_independent_states(self):
        result = d.summary()
        self.assertEqual("ok", result["status"])
        self.assertEqual(148, result["total"])
        self.assertEqual(148, result["original_isolated"])
        self.assertEqual(147, result["counts"]["independent"])
        self.assertEqual(1, result["recheck"])
        self.assertEqual(set(d.PAGES), result["pages"].keys())
        self.assertCountEqual(self.features.keys(), [k for p in result["pages"].values() for k in p["ids"]])
        for axis in d.DIMENSIONS:
            self.assertEqual(result["counts"][axis], sum(p["counts"][axis] for p in result["pages"].values()))
        for axis in ("ui", "integration", "formal"):
            self.assertEqual(0, result["counts"][axis])
        rows = {r["id"]: r for r in result["items"]}
        self.assertEqual("仅管理行为通过", rows["D09-13"]["business_status"])
        self.assertEqual(["D09-13"], rows["S02-02"]["engineering_deps"])
        self.assertEqual("passed", rows["S02-02"]["states"]["program"])
        self.assertEqual("partial", rows["D00-07"]["states"]["program"])
        self.assertEqual("recheck", rows["S01-05"]["states"]["independent"])
        for row in rows.values():
            self.assertEqual(set(d.DIMENSIONS), set(row["states"]))
            for field in ("input", "case", "handoff", "testDesign"):
                self.assertEqual(self.features[row["id"]][field], row[field])
        self.assertNotIn(PRIVATE, json.dumps(result, allow_nan=False))

    def test_volume_failure_does_not_reuse_last_counts(self):
        self.assertEqual("ok", d.summary()["status"])
        self.guard.side_effect = RuntimeError(PRIVATE)
        result = d.summary(hooks=(self.hook,))
        self.assertEqual("partial", result["status"])
        self.assertEqual(148, result["counts"]["design"])
        self.assertEqual(0, result["original_isolated"])
        self.assertEqual(0, result["counts"]["independent"])
        self.assertNotIn(PRIVATE, json.dumps(result))

    def test_wrong_version_missing_row_or_forged_formal_pass(self):
        for change in (dict(source_version=dict(sha256=PIN)), dict(items={}),
                       dict(formal_business_passed=1), dict(counts={"本次范围通过": 148})):
            with self.subTest(change=change), patch.dict(self.table, change):
                result = d.summary(hooks=(self.hook,))
                self.assertIn("CHECKLIST_UNVERIFIED", result["issues"])
                self.assertEqual({}, result["business_counts"])
                self.assertEqual(0, result["counts"]["formal"])
                self.assertEqual(147, result["counts"]["independent"])

    def test_only_current_three_case_recheck_can_restore_independent(self):
        result = d.summary(hooks=(self.hook, self.hook))
        self.assertEqual(148, result["counts"]["independent"])
        self.assertEqual(0, result["recheck"])
        self.assertEqual(0, result["counts"]["formal"])
        self.assertEqual(0, result["counts"]["ui"])
        self.assertEqual(0, result["counts"]["integration"])
        self.assertEqual(100, result["pages"]["personal"]["percent"]["independent"])

    def test_recheck_rejects_stale_missing_mixed_and_failed_evidence(self):
        cases = self.extra["items"]["S01-05"]
        for change in (dict(completed=AT), dict(stage_sha256="other"), dict(files={"test.py": "c" * 64}),
                       dict(files=self.files | {"source.py": PIN}), dict(items={"S01-05": cases[:2]}),
                       dict(items={"S01-05": [cases[0]] * 3}),
                       dict(items={"S01-05": cases[:2] + [cases[2] | dict(passed=False)]})):
            with self.subTest(change=change), patch.dict(self.extra, change):
                self.assertEqual(1, d.summary(hooks=(self.hook,))["recheck"])

    def test_no_raw_errors_or_path_traversal(self):
        def broken():
            raise RuntimeError(PRIVATE)
        result = d.summary(hooks=(broken, lambda: ("../new.json", PIN)))
        self.assertEqual("partial", result["status"])
        self.assertEqual(1, self.read.call_count)
        self.assertNotIn(PRIVATE, json.dumps(result))

    def test_newer_failed_case_wins_in_either_order(self):
        failure = self.extra | dict(completed="2020-01-03T00:00:00+00:00")
        failure["items"] = {"S01-05": [c | dict(passed=False) for c in self.extra["items"]["S01-05"]]}
        receipts = {d.BASELINE.checklist: self.table, "new.json": self.extra, "failed.json": failure}
        self.read.side_effect = lambda path, pin: receipts[path.name]
        def failed():
            return "failed.json", "d" * 64
        for order in ((failed, self.hook), (self.hook, failed)):
            result = d.summary(hooks=order)
            self.assertEqual(1, result["recheck"])
            row = next(r for r in result["items"] if r["id"] == "S01-05")
            self.assertFalse(row["recheck_receipt"]["passed"])

    def test_source_drift_follows_files_not_engineering_dependencies(self):
        stable, changed = "tools/same.py", "tools/changed.py"
        self.features["D09-13"]["implementation"]["source"] = changed
        self.features["S01-05"]["implementation"]["source"] = stable
        last = dict(source={}, regression_source={stable: PIN, changed: "a" * 64})
        with patch.object(Path, "is_dir", return_value=False), patch.object(Path, "exists", return_value=False), \
                patch.object(d, "_digest", return_value=PIN):
            drift, _, _ = detect_drift(self.features, last)
        self.assertEqual({"changed": 1}, drift["D09-13"])
        self.assertEqual({}, drift["S01-05"])

    def test_duplicate_keys_and_receipt_hash_mismatch(self):
        with self.assertRaises(ValueError):
            json.loads('{"items":{"x":1,"x":2}}', object_pairs_hook=d._unique)
        with patch.object(Path, "is_file", return_value=True), patch.object(Path, "resolve", lambda p: p), \
                patch.object(Path, "read_bytes", return_value=b"{}"):
            with self.assertRaises(ValueError):
                read_pinned(Path("example"), PIN)

    def test_isolated_steps_cannot_change_approval_or_survive_partial_rerun(self):
        self.extra["items"] = {key:[dict(c,passed=True) for c in f["testDesign"]]
                               for key,f in self.features.items()}
        steps = [dict(label="固定样例",value=str(i),proof=f"fixture-{i}") for i in range(3)]
        self.extra["observations"] = {"D00-07":steps}
        with patch.object(d,"OBSERVED_KEYS",frozenset({"D00-07"})):
            result = d.summary(hooks=(self.hook,))
            row = next(r for r in result["items"] if r["id"]=="D00-07")
            self.assertEqual(steps,row["observations"])
            self.assertEqual("partial",row["states"]["program"])
            for axis in ("ui","integration","formal"):
                self.assertEqual(0,result["counts"][axis])
            self.extra["items"]["D00-05"][0]["passed"]=False
            self.assertFalse(any("observations" in r for r in d.summary(hooks=(self.hook,))["items"]))

    def test_mapped_program_evidence_requires_export_denials_and_supplementary_tests(self):
        tests = [t for ids in d.PROGRAM_TESTS.values() for t in ids]
        denied = dict(account=403,snapshot=409,history=[503]*3)
        checks=d.program_checks(tests,d.PAGES,denied)
        for args in ((tests[:-1],d.PAGES,denied),(tests,[],denied),(tests,d.PAGES,{})):
            with self.assertRaises(ValueError):
                d.program_checks(*args)
        self.extra["items"]={k:[dict(c,passed=True) for c in f["testDesign"]] for k,f in self.features.items()}
        self.extra["program_checks"]=checks
        self.extra["observations"]={k:[dict(label=f"记录{i}",value="仅隔离",proof="EXAMPLE") for i in range(3)]
                                    for k in d.PROGRAM_TESTS}
        with patch.object(d,"OBSERVED_KEYS",d.PROGRAM_TESTS.keys()):
            result=d.summary(hooks=(self.hook,))
            self.assertEqual(result["counts"]["program"],148)
            for axis in ("ui","integration","formal"):
                self.assertEqual(result["counts"][axis],0)
            del checks["D00-10"]
            self.assertIn("RECHECK_UNVERIFIED",d.summary(hooks=(self.hook,))["issues"])

    def test_invalid_replay_payload_never_discloses_raw_details(self):
        step = dict(label="来源",value="同一版本",proof="TEST-1")
        cases = [[step]*2, [step]*3+[dict(step,token=PRIVATE)],
                 [step]*3+[dict(step,proof=PRIVATE)], [step]*3+[dict(step,label=" ")],
                 [step]*3+[dict(step,value="x"*181)]]
        with patch.object(d,"OBSERVED_KEYS",frozenset({"S01-05"})):
            for steps in cases:
                self.extra["observations"] = {"S01-05":steps}
                result=d.summary(hooks=(self.hook,))
                self.assertIn("RECHECK_UNVERIFIED",result["issues"])
                self.assertNotIn(PRIVATE,json.dumps(result))

    def test_stage_case_swap_and_incomplete_regression(self):
        f = self.features["S01-05"]
        names = [case["name"] for case in f["testDesign"]]
        f["implementation"].update(testFile="test.py", receiptSha256=PIN,
                                   receipt=str(d.SUPPORT / "第一阶段独立验收/验收结果.json"))
        stage = dict(tests=3, success={"test.C." + k: 0.1 for k in names}, errors=[], failures=[],
                     skipped=[], started=AT, completed=AT, checks={f["id"]: names},
                     expected={f["id"]: f["testDesign"]})
        self.read.side_effect = None
        self.read.return_value = stage
        args = "00", {f["id"]: f}, set(), None
        self.assertEqual(3, len(d._stage(*args)[1]))
        for change in (dict(skipped=["one"]), dict(checks={f["id"]: names[::-1]}),
                       dict(success={"other.C." + k: 0.1 for k in names})):
            with patch.dict(stage, change), self.assertRaises(ValueError):
                d._stage(*args)


class BrowserReceipt(unittest.TestCase):
    def test_ui_does_not_imply_real_or_formal_use(self):
        stages = dict.fromkeys(d.DIMENSIONS, "unverified")
        row = dict(id="S01-01", page="personal", criterion="compare versions", states=stages)
        result = dict(items=[row], checklist_sha256=PIN, as_of=AT, issues=[])
        action = dict(page=row["page"], criterion=row["criterion"], scope="isolated_ui", verified=True,
                      action="compare", observed="before and after", boundary="draft")
        proof = dict(schema="portal-browser-v1", checklist=PIN, at=NEW,
                     actions={row["id"]:action}, files={"ui":PIN, "logic":PIN})
        paths = {"D00-09":{"ui"},row["id"]:{"logic"}}
        with patch.object(d, "_receipt", return_value=proof):
            args = (lambda:("ui.json", PIN),result,paths,dict(proof["files"]))
            d._browser(*args)
            self.assertEqual(stages["ui"], "passed")
            self.assertTrue(all(v=="unverified" for k,v in stages.items() if k!="ui"))
            stages["ui"]="unverified"
            proof["files"]["ui"]="a"*64
            d._browser(*args)
            self.assertEqual(stages["ui"], "unverified")
            self.assertEqual(result["issues"], ["BROWSER_UNVERIFIED"])
