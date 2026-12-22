import gc
from pathlib import Path
import tempfile
import unittest
import weakref

from benchmark import Workload, run
from fixture import workload
from gc_scope import settings, shared_heap


class Candidate(unittest.TestCase):
    def test_gc_still_collects_transient_cycles_and_restores(self):
        class Cycle:
            pass
        self.assertTrue(gc.isenabled())
        before=settings()
        long_lived=Cycle()
        with shared_heap():
            self.assertEqual(gc.get_freeze_count(),before[2])
            self.assertEqual(gc.get_threshold()[:2], before[1][:2])
            self.assertGreaterEqual(gc.get_threshold()[2], 30)
            self.assertTrue(gc.isenabled())
            self.assertTrue(gc.is_tracked(long_lived))
            short=Cycle()
            short.link=short
            ref=weakref.ref(short)
            del short
            gc.collect(0)
            self.assertIsNone(ref())
        self.assertEqual(settings(),before)

    def test_scope_respects_existing_permanent_generation(self):
        before=settings()
        with shared_heap():
            self.assertEqual(gc.get_freeze_count(),before[2])
        self.assertEqual(settings(),before)

    def test_exception_restores_enable_threshold_and_freeze(self):
        before=settings()
        with self.assertRaisesRegex(ValueError,'fixture known failure'):
            with shared_heap():
                gc.disable()
                gc.set_threshold(12,13,14)
                raise ValueError('fixture known failure')
        self.assertEqual(settings(),before)

    def test_benchmark_records_producer_failure_and_restores_callbacks(self):
        initial=settings()
        callbacks=list(gc.callbacks)
        fixture=workload()
        def produce(*args):
            if gc.get_threshold()[2]>initial[1][2]:
                raise ValueError('fixture writer failed')
            return fixture.produce(*args)
        if initial[1][2]>=30:
            self.skipTest('test fixture requires original old generation threshold below 30')
        work=Workload(fixture.prepare,produce,fixture.verify,fixture.scope,'ARTIFICIAL')
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as tmp:
            out=Path(tmp)/'output'
            with self.assertRaisesRegex(ValueError,'fixture writer failed'):
                run(work,out,reserve=0)
            self.assertTrue((out/'FAILURE.json').exists())
            import json
            failure=json.loads((out/'FAILURE.json').read_bytes())
            self.assertEqual(failure['observed_completed_trials'],1)
            self.assertEqual(failure['partial']['arm'],'B')
            self.assertFalse((out/'SUMMARY.json').exists())
            self.assertEqual(settings(),initial)
            self.assertEqual(gc.callbacks,callbacks)


if __name__=='__main__':
    unittest.main(verbosity=2)
