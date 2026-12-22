import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from validate import (STAGE, checked_replay_events, coverage, exclusive_json, file_bytes, receipt,
                      rehash_replay_events, scheduler_context)


class ValidationBoundary(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory(dir=Path(__file__).resolve().parent / "runs")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.body = self.root / "result.parquet"
        self.commit = self.root / "COMMIT.json"
        self.body.write_bytes(b"real-data-fixture-a")
        self.commit.write_bytes(b'{"committed":true}')
        _, self.body_pin = file_bytes(self.body, 4096)
        _, self.commit_pin = file_bytes(self.commit, 4096)
        self.report = {"real_output_and_oracle_read_events": [
            self.body_pin | {"opens": 1, "role": "current_payload"},
            self.commit_pin | {"opens": 1, "role": "control"},
        ]}

    def test_body_drift_invalidates_reused_receipt_with_unchanged_manifest(self):
        acceptance = json.loads(json.dumps(self.report))
        valid = rehash_replay_events(self.report, acceptance)
        self.assertEqual(valid, {"files": 2, "encoded_bytes": self.body_pin["bytes"],
                                "control_bytes": self.commit_pin["bytes"]})
        unchanged_receipt = self.root / "verification.json"
        exclusive_json(unchanged_receipt, {"status": "passed", "complete": True})
        previous_control = self.commit.read_bytes(), unchanged_receipt.read_bytes()
        old_stat = self.body.stat()
        self.body.write_bytes(b"real-data-fixture-b")
        self.assertEqual(self.body.stat().st_size, old_stat.st_size)
        self.assertEqual((self.commit.read_bytes(), unchanged_receipt.read_bytes()), previous_control)
        with self.assertRaisesRegex(ValueError, r"FILE_VERSION_DRIFT: .*result\.parquet"):
            rehash_replay_events(self.report, acceptance)

    def test_missing_or_extra_or_duplicate_commit_and_over_budget(self):
        acceptance = json.loads(json.dumps(self.report))
        with self.assertRaisesRegex(ValueError, "EXACT_REPLAY_READSET"):
            checked_replay_events({"real_output_and_oracle_read_events": [self.report["real_output_and_oracle_read_events"][0]]},
                                  acceptance)
        self.report["real_output_and_oracle_read_events"].append(self.report["real_output_and_oracle_read_events"][0])
        with self.assertRaisesRegex(ValueError, "EXACT_REPLAY_READSET"):
            checked_replay_events(self.report, self.report)
        self.report["real_output_and_oracle_read_events"].pop()
        self.report["real_output_and_oracle_read_events"][0]["bytes"] = 32 * 2**20 + 1
        with self.assertRaisesRegex(ValueError, "REPLAY_BYTE_CAP"):
            checked_replay_events(self.report, self.report)

    def test_exact_receipt_structure_and_numeric_are_independently_required(self):
        args = ("sample", "1"*64, {"stage": STAGE, "efficacy_authorized": False})
        tail = ({"formula": "test"}, [self.commit_pin], [self.commit_pin], {"mode": "exact", "passed": True}, [])
        good = receipt(*args, coverage("full",2,2,0), coverage("prespecified_sample",1,1,0), *tail)
        self.assertIs(good["complete"], True)
        self.assertEqual(good["observed"]["counts"]["structure"]["checked"], 2)
        self.assertEqual(good["observed"]["counts"]["numeric"]["checked"], 1)
        for numeric in (coverage("prespecified_sample",0,1,0), coverage("prespecified_sample",1,1,1),
                        coverage("prespecified_sample",True,1,0), coverage("full",1,1,0)):
            with self.subTest(numeric=numeric):
                with self.assertRaisesRegex(ValueError, "INCOMPLETE_OR_DIFFERING_CHECK"):
                    receipt(*args, coverage("full",2,2,0), numeric, *tail)
        with self.assertRaisesRegex(ValueError, "CHECK_STAGE_MISMATCH"):
            receipt(*args[:2], {"stage": STAGE, "efficacy_authorized": True}, coverage("full",2,2,0),
                    coverage("prespecified_sample",1,1,0), *tail)

    def test_preclaimed_receipt_path_is_rejected_by_checker(self):
        output = self.root / "receipt.json"
        with patch.dict("os.environ", {"PIPELINE_TASK_ID":"sample", "PIPELINE_TASK_IDENTITY":"1"*64,
                                      "PIPELINE_ATTEMPT":"1", "PIPELINE_RUN_MODE":"fresh",
                                      "PIPELINE_RECEIPT":str(output)}, clear=True):
            self.assertEqual(scheduler_context("sample","2"*64), ("1"*64, output))
            exclusive_json(output, {"preclaimed":"producer"})
            with self.assertRaisesRegex(ValueError, "CHECK_RECEIPT_MUST_BE_FRESH"):
                scheduler_context("sample", "2"*64)
            self.assertEqual(json.loads(output.read_bytes()), {"preclaimed":"producer"})

    def test_forbidden_path_rejected_before_file_open(self):
        with patch.object(Path, "open", side_effect=AssertionError("opened")):
            with self.assertRaisesRegex(ValueError, "FORBIDDEN_INPUT"):
                file_bytes(self.root/"dependency_windows.json",4096)


if __name__ == "__main__":
    unittest.main(verbosity=2)
