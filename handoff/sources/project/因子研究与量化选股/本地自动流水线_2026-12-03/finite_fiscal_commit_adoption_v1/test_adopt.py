"""Metadata finalization, budget, and independent-comparison wiring on fixtures."""
from contextlib import closing
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import os

import adopt as a
import recovery_queue as q


class Archive(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory(prefix="fiscal-archive-artificial-")
        self.addCleanup(directory.cleanup)
        self.root=Path(directory.name).resolve()

    def make(self,n,b):
        path=self.root/n
        path.write_bytes(b)
        return dict(path=str(path),bytes=len(b),sha256=a.sha(b))

    def test_meter_same_buffer_once_and_fail_closed(self):
        p=self.make("art.parquet",b"payload")
        o=self.make("art_expected.gz",b"expected")
        meter=a.Meter([p],[o])
        self.assertEqual(meter.checked(o),b"expected")
        with self.assertRaisesRegex(ValueError,"CONSUME_EVERY"):
            meter.complete()
        with self.assertRaisesRegex(ValueError,"EXACT_ONCE"):
            meter.checked(o)
        self.assertEqual(meter.checked(p),b"payload")
        self.assertEqual(meter.complete(),dict(outputs=1,output_bytes=7,oracle_files=1,oracle_bytes=8,total_bytes=15))
        Path(p["path"]).write_bytes(b"altered")
        with self.assertRaisesRegex(ValueError,"HASH_OR_STAT_DRIFT"):
            a.Meter([p],[o]).checked(p)
        with self.assertRaisesRegex(ValueError,"EXACT_ONCE"):
            a.Meter([p],[o]).checked(self.make("other.parquet",b"wrong"))

    def test_unchanged_comparator_wrapper_needs_both_periods_and_all_members(self):
        p=self.make("art.parquet",b"facts")
        o=self.make("art.gz",b"answers")
        meter=a.Meter([p],[o])
        mock=SimpleNamespace(checked=lambda _:None,comparator=lambda cfg:"frozen")
        calls=[]
        def compare(kernel,period,path,plan,ready,commits):
            self.assertEqual(kernel,"frozen")
            self.assertEqual(set(commits),{0})
            self.assertEqual(path.name,"period="+period)
            calls.append(period)
            mock.checked(p if period=="201202" else o)
            return dict(keys=1,independent_cases=1,states={"FINITE":1},difference_count=0,
                        all_keys_independent_arithmetic=False,effects=False)
        mock.compare_month=compare
        original=mock.checked
        expected=dict(calculation_plan={"months":{p:{} for p in a.PERIODS}},
                      independent_ready={p:{} for p in a.PERIODS})
        summary={"periods":{m:dict(buckets={"0":{}},keys=1,samples=1,states={"FINITE":1}) for m in a.PERIODS}}
        r,counts=a.perform_checks(mock,{},expected,summary,meter)
        self.assertEqual(len(r),2)
        self.assertEqual(counts["total_bytes"],12)
        self.assertEqual(calls,list(a.PERIODS))
        self.assertIs(mock.checked,original)

    def test_original_adapter_exit_one_is_preserved_on_isolated_sqlite(self):
        core=q.r.context()["core"]
        root=self.root/"sqlite"
        root.mkdir()
        previous="art.original"
        new="art.archive"
        plan={k:dict(task={"family":"ART","outputs":[str(self.root/k)],"resume_policy":"fresh_only"},
                     identity=k) for k in (previous,new)}
        with closing(core.state.connect(root,create=True)) as db:
            core.state.register(db,plan)
            core.state.claim(db,previous,"compute","fresh","toy")
            def reconcile(db,plan,root,*_):
                core.state.update(db,previous,"interrupted","known previously claimed adapter")
            with patch.object(q.a,"ORIGINAL",previous):
                q.original_failure({"core":core},reconcile)(db,plan,root,False)
            rows=core.state.records(db)
            self.assertEqual(rows[previous]["state"],"failed")
            self.assertEqual(rows[previous]["compute_attempts"],1)
            self.assertEqual(rows[previous]["check_attempts"],0)
            self.assertEqual(rows[previous]["calculated"],0)
            self.assertIsNone(rows[previous]["receipt"])
            self.assertEqual(rows[new]["state"],"pending")

    def test_frozen_archive_plan_preassigns_actual_raw_input_scope_without_reading_it(self):
        ctx,limits,nodes,versions,control=q.bound_config()
        self.assertEqual({k:nodes[k] for k in ctx["plan"]},ctx["plan"])
        self.assertEqual(len(nodes),10)
        self.assertEqual(nodes[a.TASK]["task"]["outputs"],[str(a.OUTPUT)])
        self.assertEqual(limits["production_slots"],1)
        self.assertEqual(limits["comparison_slots"],1)
        plan,p=a.doc(a.HERE/"adoption_plan.json")
        self.assertEqual(plan["finalize_and_check"]["total_declared_bytes"],89124863)
        self.assertEqual(plan["body_opens"],0)
        self.assertEqual(plan["oracle_ready"]["201202"],plan["oracle_ready"]["201203"])

    def test_missing_body_declared_incomplete_is_never_final_independent_check(self):
        m=a.Meter([self.make("fixture.parquet",b"one")],[])
        with self.assertRaisesRegex(ValueError,"CONSUME_EVERY"):
            m.complete()

if __name__=="__main__":
    print(f"ARTIFICIAL_ARCHIVE_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
