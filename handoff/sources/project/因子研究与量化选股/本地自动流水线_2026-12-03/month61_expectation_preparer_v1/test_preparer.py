"""Exercise the local journal with artificial checkpoints and the exact public B101 binding."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import preparer as p
from b101_worker import load_owned

class Preparation(unittest.TestCase):
    def setUp(self):
        work=tempfile.TemporaryDirectory(prefix="month61-cohort-artificial-")
        self.addCleanup(work.cleanup)
        self.root=Path(work.name).resolve()
        self.own=self.root/"bucket_14"
        self.own.mkdir()
        self.fixture=dict(bucket=14,years={"2011":{"full_keys":4,"full_key_sha256":"full","sample_keys":2,
                  "sample_key_sha256":"samples"}},sources=["ART_FACTOR"],base_input_manifest={"sha256":"fake"},
                  expected_read_bytes=12,expected_frame_count=2,expected_frame_rows=51,independent_samples=2,
                  public_reference_pins={})
        src=self.own/"prespecified_scope.json"
        pin=p.save(src,self.fixture)
        rel=p.save(self.root/"release.json",{"scope":pin})
        self.release=dict(scope=pin,self_sha=rel["sha256"])
        self.calls=[]

    def artifact(self,path,content):
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)
        return dict(path=str(path),sha256=p.sha(content),bytes=len(content))

    def write_stage(self,phase):
        folder=self.own/p.PHASE_OUTPUT[phase]
        folder.parent.mkdir(exist_ok=True)
        receipt=dict(status=p.STATUS_BY_PHASE[phase],scope=self.release["scope"],
                  release_sha256=self.release["self_sha"],effects=False,original_source_opens=0,production_result_opens=0)
        if phase=="input":
            receipt.update(D75_manifest_sha256="fake",bytes={"payload":12},full_schema_fields=37,
              stats={"full_hash_frames":2,"decoded_rows":51},public_reference_checkpoints={},
              sample=self.artifact(folder.parent/"sample_prefix.parquet",b"artificial source checkpoint"))
        elif phase=="expected":
            receipt.update(keys=2,bytes={"payload":0},source_contracts={"ART_FACTOR":"ratio"},
                    fixed_tolerance={"abs":1e-12,"rel":1e-10},
                    artifacts=[self.artifact(folder.parent/name,raw) for name,raw in (
                        ("expected_rows.jsonl.gz",b"artificial+bitpattern"),
                        ("dependency_nodes.jsonl.gz",b"artificial+locator"))])
        else:
            receipt.update(keys=2,bytes={"payload":0},states_by_year={"2011":{"FINITE":1,"SOURCE_NULL":1}})
        pin=p.save(folder,receipt)
        if phase=="readback":
            files=[self.release["scope"],pin]
            for prev in ("input","expected"):
                ref,members=p.phase_members(prev,self.release,self.own,self.fixture)
                files.extend([ref,*members])
            p.save(self.own/"EXPECTED_READY.json",dict(status="EXPECTED_READY",bucket=14,scope=self.release["scope"],
               release_sha256=self.release["self_sha"],readback=pin,effects=False,original_source_opens=0,
               production_result_opens=0,independent_samples=2,files=files,years={"2011":{
                "full_keys":4,"full_key_sha256":"full","sample_keys":2,"sample_keys_sha256":"samples",
                "states":{"FINITE":1,"SOURCE_NULL":1}}}))
        return pin

    def worker(self,phase,*_):
        self.calls.append(phase)
        self.write_stage(phase)
        return {"native_exit":0,"artificial":True}

    def phase(self,phase,*,retry=False,runner=None):
        return p.drive_phase(self.root,phase,self.release,self.own,self.fixture,0,retry=retry,runner=runner or self.worker)

    def test_durable_pipeline_skips_committed_stages_and_rechecks_members(self):
        first=[self.phase(phase) for phase in p.PHASES]
        self.assertEqual([self.phase(phase) for phase in p.PHASES],first)
        self.assertEqual(self.calls,list(p.PHASES))
        f=self.own/"expected_v1/expected_rows.jsonl.gz"
        f.write_bytes(b"X"+f.read_bytes()[1:])
        with self.assertRaisesRegex(ValueError,"HASH_OR_STAT_DRIFT"):
            self.phase("readback")
        self.assertEqual(self.calls,list(p.PHASES))

    def test_process_interrupted_before_expected_keeps_input(self):
        done=self.phase("input")
        def interrupted(phase,*_):
            self.artifact(self.own/"expected_v1/expected_rows.jsonl.gz",b"partial")
            raise InterruptedError("artificial loss")
        with self.assertRaises(InterruptedError):
            self.phase("expected",runner=interrupted)
        with self.assertRaisesRegex(ValueError,"INCOMPLETE_PHASE_PRESERVED"):
            self.phase("expected")
        self.phase("expected",retry=True)
        self.assertEqual(self.phase("input"),done)
        self.assertEqual(self.calls,["input","expected"])
        self.assertEqual((self.root/"attempts/expected-01/retained_partial/expected_v1/expected_rows.jsonl.gz").read_bytes(),b"partial")

    def test_complete_after_wrapper_loss_never_claims_native_exit_zero(self):
        def interrupted(phase,*_):
            self.write_stage(phase)
            raise InterruptedError("artificial wrapper loss")
        with self.assertRaises(InterruptedError):
            self.phase("input",runner=interrupted)
        ref=self.phase("input")
        proof=p.bound(ref)["execution"]
        self.assertIsNone(proof["native_exit"])
        self.assertTrue(proof["recovered_receipt"])
        self.assertEqual(self.calls,[])

    def test_nonzero_output_is_never_adopted_and_retry_is_bounded(self):
        def nonzero(phase,*_):
            self.write_stage(phase)
            return {"native_exit":5}
        with self.assertRaisesRegex(ValueError,"NONZERO_NATIVE"):
            self.phase("input",runner=nonzero)
        with self.assertRaisesRegex(ValueError,"MUST_NOT_BECOME_COMMIT"):
            self.phase("input")
        with self.assertRaisesRegex(ValueError,"NONZERO_NATIVE"):
            self.phase("input",retry=True,runner=nonzero)
        with self.assertRaisesRegex(ValueError,"ATTEMPTS_EXHAUSTED"):
            self.phase("input",retry=True)
        self.assertFalse((self.root/"input.commit.json").exists())

    def test_missing_predecessor_member_cannot_publish_READY(self):
        self.phase("input")
        self.phase("expected")
        self.write_stage("readback")
        path=self.own/"EXPECTED_READY.json"
        raw=p.doc(path)[0]
        raw["files"].pop()
        path.unlink()
        p.save(path,raw)
        with self.assertRaisesRegex(ValueError,"CLOSURE"):
            p.phase_members("readback",self.release,self.own,self.fixture)

    def test_single_queue_lease(self):
        with p.queue_lease(self.root):
            with self.assertRaisesRegex(ValueError,"ALREADY_HAS_OWNER"):
                with p.queue_lease(self.root):
                    self.fail("parallel owner entered")

    def test_same_size_source_rewrite_breaks_fingerprint(self):
        ref=self.artifact(self.root/"artificial_source.bin",b"1234")
        f=p.stat_map([ref])
        Path(ref["path"]).write_bytes(b"4321")
        self.assertNotEqual(p.stat_map([ref]),f)

    def test_actual_B101_binding_compiles_without_running_input(self):
        mock=load_owned(self.root/"release.json",self.own)
        self.assertEqual(mock.OWNED_BUCKET,self.own)
        self.assertEqual(mock.phase_run.__code__.co_filename,str(p.B101/"adapter.py")+":owned_bucket_cohort")
        with self.assertRaisesRegex(Exception,"EXACT_EXISTING_PROJECT_SCOPE"):
            mock.phase_run("input",14,self.root/"outside.json","wrong")

    def test_metadata_only_campaign_matches_full_and_sample_axes(self):
        path=p.ROOT/"first_wave.json"
        plan,pin=p.doc(path)
        verified,_=p.campaign_plan(path,pin["sha256"])
        self.assertEqual(plan,verified)
        job,=plan["jobs"]
        self.assertEqual(job["years"],list(range(2011,2026)))
        self.assertEqual(job["scope"]["independent_samples"],21960)
        self.assertEqual(job["scope"]["full_structure_keys"],429074)
        self.assertEqual(job["scope"]["expected_frame_count"],669)
        self.assertEqual(job["scope"]["expected_read_bytes"],51200688)
        with patch.object(p,"stat_map",return_value={}):
            with self.assertRaisesRegex(ValueError,"INPUT_VERSION"):
                p.campaign_plan(path,pin["sha256"])

if __name__=="__main__":
    print(f"ARTIFICIAL_COHORT_TEST_PID={__import__('os').getpid()}",flush=True)
    unittest.main(verbosity=2)
