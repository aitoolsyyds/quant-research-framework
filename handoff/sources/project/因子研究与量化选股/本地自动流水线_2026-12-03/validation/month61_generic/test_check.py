from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import check


def pin(path):
    buf = path.read_bytes()
    return dict(path=str(path), bytes=len(buf), sha256=sha256(buf).hexdigest())


def write(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n")
    return pin(path)


class NativeBoundary(unittest.TestCase):
    def setUp(self):
        td = TemporaryDirectory(dir=check.HERE/"runs")
        self.addCleanup(td.cleanup)
        self.root = Path(td.name)

    def make_product(self, bucket, year):
        out = self.root/f"native_{bucket}_{year}"
        out.mkdir()
        side = out/"native_coordinates"
        side.mkdir()
        native = 64+bucket
        versions = {"commit_schema_version": "fixture", "codec_schema_version": "fixture-v1"}
        coordinate = side/f"{native}.parquet"
        coordinate.write_bytes(b"ARTIFICIAL FIXTURE: no Arrow data")
        side_pin = pin(coordinate)
        write(side/f"{native}.json", side_pin)
        commits = []
        phases = {}
        for phase in ("H1", "H2"):
            part = out/"baseline"/f"{phase}_01"
            part.mkdir(parents=True,exist_ok=False)
            tables = {}
            for name in sorted(check.TABLES):
                dest = part/f"{name}.parquet"
                dest.write_bytes(b"fixture")
                tables[name] = pin(dest)
            pending = dict(sequence=1, native_ids=[native], keys=1,
                           expected_canonical_key_sha256=sha256(phase.encode()).hexdigest())
            phases[phase] = {"microbatches":[pending],"keys":1}
            commit = dict(identity="a"*64,phase=phase,part=part.name,keys=1,
                          key_sha256=pending["expected_canonical_key_sha256"],
                          complete_wire_match=True,no_intermediate_gzip=True,result_origin="REAL",
                          plain_sha256="b"*64,files=tables,coordinate_pins=[side_pin],
                          states={"SOURCE_NULL":1}, **versions)
            # REAL is the fixed input contract of inspect_product. These fixture bytes are never decoded.
            commits.append(write(part/"commit.json", commit))
        plan = {"phase_keys":phases,"exact_scope":{"native_ids":[native],"keys":2,"bucket":bucket,"year":year}}
        return out,plan,commits,versions

    def inspect(self, case):
        out, plan, commits, versions = case
        return check.inspect_product(check.Controls(), out, plan, commits, "a"*64, versions)

    def test_two_distinct_bucket_years_share_parser_no_numeric_reads(self):
        for scope,b,y in (("month61.04.2014",4,2014),("month61.59.2025",59,2025)):
            with self.subTest(scope=scope):
                self.assertEqual(check.slot_of(scope),(b,y))
                case = self.make_product(b,y)
                real = check.common.file_bytes
                def control_only(path, *args):
                    self.assertEqual(path.suffix,".json")
                    return real(path,*args)
                with patch.object(check.common,"file_bytes", side_effect=control_only):
                    product, bound = self.inspect(case)
                self.assertEqual(product["states"],{"SOURCE_NULL":2})
                self.assertEqual((len(bound[1]),len(bound[2])),(16,2))

    def test_wrong_stage_path_and_unregistered_year_are_rejected(self):
        for label in ("month61.64.2015","month61.63.2026","month61.00.2009",
                      "month61.3.2020","fiscal162.201002.201003", "month61.03.2020/ic"):
            with self.subTest(label=label), self.assertRaisesRegex(ValueError,"UNREGISTERED_MONTH61_SCOPE"):
                check.slot_of(label)

    def test_partial_extra_or_duplicate_commit_preflight_never_reads_payload(self):
        out,plan,commits,versions = self.make_product(4,2022)
        for partial in (commits[:1], [commits[0],commits[0]]):
            with self.subTest(partial=partial), self.assertRaisesRegex(ValueError,"COMMIT.*CLOSURE|COMMIT_SET"):
                self.inspect((out,plan,partial,versions))
        (out/"baseline/H2_02").mkdir()
        with self.assertRaisesRegex(ValueError,"FULL_COMMITTED_PART_SET"):
            self.inspect((out,plan,commits,versions))

    def test_relocated_or_wrong_size_payload_pin_rejected_by_metadata(self):
        out,plan,commits,versions = self.make_product(5,2021)
        p = Path(commits[0]["path"])
        content = json.loads(p.read_bytes())
        content["files"]["facts"]["path"] = str(out/"baseline/H2_01/facts.parquet")
        commits[0] = write(p,content)
        with self.assertRaisesRegex(ValueError,"PRODUCT_MEMBER_OWNERSHIP"):
            self.inspect((out,plan,commits,versions))
        content["files"]["facts"] = pin(p.parent/"facts.parquet")
        (p.parent/"facts.parquet").write_bytes(b"expanded-fixture")
        commits[0] = write(p,content)
        with self.assertRaisesRegex(ValueError,"PRODUCT_MEMBER_SIZE"):
            self.inspect((out,plan,commits,versions))

    def test_context_history_or_version_change_fails_even_with_fresh_manifest(self):
        out,plan,commits,versions = self.make_product(5,2011)
        p = Path(commits[0]["path"])
        good = json.loads(p.read_bytes())
        for change in ({"identity":"c"*64},{"phase":"H2"},{"codec_schema_version":"unknown"},
                       {"complete_wire_match":False},{"result_origin":"ARTIFICIAL"}):
            with self.subTest(change=change):
                commits[0] = write(p,good|change)
                with self.assertRaisesRegex(ValueError,"COMMIT_SCOPE_OR_CODE_DRIFT"):
                    self.inspect((out,plan,commits,versions))

    def test_producer_manifest_requires_actual_settled_compute_exit_and_matching_pins(self):
        out,plan,commits,_ = self.make_product(42,2024)
        plan_pin = write(out/"plan.json",plan)
        scope = "month61.42.2024"
        policy_pin = write(self.root/"policy.json", {"authorized":True})
        prepared = write(self.root/"prepared.json", {"inputs":"synthetic pins"})
        expected = write(self.root/"expected.json", {"expected":"synthetic"})
        write(out/"compute_binding.json",dict(policy=policy_pin,plan=plan_pin,expected_ready=expected,
                                                prepared_manifest=prepared,effects=False))
        note = dict(pid=81,phase="baseline",bucket=42,year=2024,origin="REAL",original_quote_opens=0,
                    emitted_intermediate_gzip=0,counts={"new_keys":2})
        write(out/"invocation_baseline_81.json",note)
        (out/"run.lock").touch()
        ready = dict(schema_version=1,status="PRODUCED_AWAITING_INDEPENDENT_CHECK",native_scope=scope,
                     policy=policy_pin,effects=False,input_io=note,commits=commits,key_count=2)
        write(out/"RESULT_READY.json",ready)
        exit_path = self.root/"exit.json"
        status = dict(pid=81,native_exit=0,phase="compute",mode="fresh",reason=None)
        call = lambda: check.bind_native(check.Controls(),out,scope,policy_pin,expected,prepared,plan_pin,exit_path)
        with self.assertRaises(FileNotFoundError):
            call()
        write(exit_path,status|{"native_exit":1})
        with self.assertRaisesRegex(ValueError,"ORIGINAL_NATIVE_COMPUTE_NOT_SUCCESSFUL"):
            call()
        write(exit_path,status)
        self.assertEqual(call()[:2],(ready,note))
        write(out/"RESULT_READY.json",ready|{"effects":True})
        with self.assertRaisesRegex(ValueError,"NATIVE_READY_IDENTITY_OR_SCOPE"):
            call()
        write(out/"RESULT_READY.json",ready|{"input_io":note|{"original_quote_opens":1}})
        with self.assertRaisesRegex(ValueError,"ACTUAL_INVOCATION_BINDING"):
            call()

    def test_check_cannot_adopt_wrong_scheduler_task_or_unsettled_compute(self):
        root = self.root
        scope = "month61.42.2023"
        attempt = root/"attempts"/scope/"check-007"
        attempt.mkdir(parents=True)
        with sqlite3.connect(root/"pipeline.sqlite3") as d:
            d.execute("CREATE TABLE tasks(id,identity,state,phase,mode,calculated,compute_attempts,check_attempts)")
            d.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)",(scope,"a"*64,"checking","check","fresh",0,2,7))
        with self.assertRaisesRegex(ValueError,"ACTUAL_SETTLED_COMPUTE_REQUIRED"):
            check.scheduler_exit(attempt/"receipt.json",scope,"a"*64)
        with sqlite3.connect(root/"pipeline.sqlite3") as d:
            d.execute("UPDATE tasks SET calculated=1")
        with self.assertRaisesRegex(ValueError,"ACTUAL_SETTLED_COMPUTE_REQUIRED"):
            check.scheduler_exit(attempt/"receipt.json",scope,"b"*64)
        self.assertEqual(check.scheduler_exit(attempt/"receipt.json",scope,"a"*64),
                         attempt.parent/"compute-002/exit.json")

    def test_checker_refuses_budget_overflow_before_loading_kernel(self):
        bodies = {name:{"bytes":12*check.MIB} for name in (
            "verified_input_v1/sample_prefix.parquet","expected_v1/expected_rows.jsonl.gz",
            "expected_v1/dependency_nodes.jsonl.gz")}
        ctx = dict(bucket=42,year=2025,annual={},refs=bodies)
        with self.assertRaisesRegex(ValueError,"COMBINED_OUTPUT_AND_EXPECTED_BYTE_PREFLIGHT"):
            check.compare_native(None,ctx,{},None,(self.root,[],[]),None,None,None,self.root,None)

    def test_native_bridge_publishes_exact_readset_and_propagates_comparator_result(self):
        out,plan,commits,versions = self.make_product(37,2019)
        product, bound = self.inspect((out,plan,commits,versions))
        names=("verified_input_v1/sample_prefix.parquet","expected_v1/expected_rows.jsonl.gz",
               "expected_v1/dependency_nodes.jsonl.gz")
        refs = {}
        for name in names:
            dest = self.root/Path(name).name
            dest.write_bytes(b"ARTIFICIAL-FIXTURE")
            refs[name] = pin(dest)
        summary = dict(full_keys=2,sample_keys=1,full_sha="1"*64,sample_sha="2"*64)
        context = dict(bucket=37,year=2019,annual={"plan":plan},refs=refs,
                       expected={"sha256":"5"*64},summary=summary)
        passed = {"full_keys":2,"sample_keys":1,"differences":{"structure":0,"sample":0},"max_abs_error":0}
        ready = write(self.root/"ready.json", {"fixture":True})
        work = self.root/"work"
        work.mkdir()
        class FixtureComparator:
            load_b72 = lambda self: (None,None,0)
            def compare_released(self, path, digest, destination):
                self.readset = json.loads(path.read_bytes())
                self.calls = 1
                assert digest == pin(path)["sha256"]
                actual = self.approved_product(None,self.readset["years"][0],context["annual"],summary,2019)
                assert actual == (product,bound)
                events = [p|{"opens":1,"role":role} for pins,role in (
                    (self.readset["expected_files"],"current_payload"),
                    (self.readset["actual_files"],"current_payload"),
                    (self.readset["actual_commits"],"control")) for p in pins]
                destination.mkdir()
                write(destination/"result.json",dict(status="fixture_pass", years={"2019":passed}, readset_sha256=digest,
                      real_output_and_oracle_read_events=events,raw_market_opens=0,A73_quote_payload_opens=0,
                      not_released_results_opened=0,labels_or_effects=0))
                return 0
        fixture=FixtureComparator()
        kernel=SimpleNamespace(engine_for=lambda ctx:(None,fixture), PASS="fixture_pass")
        codes={"axis_sha256":"c"*64,"commit_verifier_sha256":"d"*64,"checkpoint_launcher_sha256":"e"*64,
               "checkpoint_runtime_config_sha256":"f"*64,"commit_schema_version":"test"}
        row,result,readset = check.compare_native(check.Controls(),context,{},product,bound,ready,codes,[ready],work,kernel)
        self.assertEqual(row,passed)
        self.assertEqual(fixture.calls,1)
        self.assertEqual(fixture.readset["actual_commits"],commits)
        self.assertEqual(row["differences"],{"structure":0,"sample":0})
        self.assertEqual(result["sha256"],pin(Path(result["path"]))["sha256"])
        self.assertEqual(readset["sha256"],pin(Path(readset["path"]))["sha256"])

    def test_independent_receipt_retains_separate_structure_and_sample_contract(self):
        control = write(self.root/"control.json",{"fixture":True})
        summary = dict(full_keys=120, sample_keys=12, full_sha="1"*64, sample_sha="2"*64)
        row = dict(full_keys=120,sample_keys=12,differences={"structure":0,"sample":0},max_abs_error=1e-13)
        fn = lambda r: check.make_receipt("month61.07.2017","b"*64,summary,{},{"codec":"v"},r,[control],[control])
        receipt = fn(row)
        self.assertEqual(receipt["observed"]["counts"]["structure"]["checked"],120)
        self.assertEqual(receipt["observed"]["counts"]["numeric"]["checked"],12)
        for different in (row|{"sample_keys":11},row|{"differences":{"structure":0,"sample":1}}):
            with self.assertRaises(ValueError):
                fn(different)

    def test_approved_code_hash_cannot_select_other_module(self):
        fixture = self.root/"producer.py"
        fixture.write_text("raise AssertionError('wrong version executed')\n")
        with self.assertRaisesRegex(ValueError,"PINNED_SOURCE_DRIFT"):
            check.load_source("wrong",fixture,"2"*64)


if __name__ == "__main__":
    print(json.dumps({"pid":os.getpid(),"fixture_only":True}),flush=True)
    unittest.main(verbosity=2)
