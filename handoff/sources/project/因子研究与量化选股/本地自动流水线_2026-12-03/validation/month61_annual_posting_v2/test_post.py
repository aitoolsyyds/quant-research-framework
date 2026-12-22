import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import post as app


class Posting(unittest.TestCase):
    def setUp(self):
        out=TemporaryDirectory(dir=app.HERE)
        self.addCleanup(out.cleanup)
        self.ctl=Path(out.name)/"ctl"
        self.work=Path(out.name)/"work"
        self.ctl.mkdir()
        self.work.mkdir()
        self.five={"fixture":"prior five"}
        self.fiscal={"keys":110}
        self.record=app.verify(app.AWAIT/"month61_14_2010_root_acceptance.json",app.FIRST)
        m=dict(accepted_bucket_years=229,accepted_keys=6713721,total_bucket_years=1024,total_keys=29870297)
        (self.ctl/app.L.INDEX).write_bytes(b'{"original":1}\n')
        (self.ctl/app.L.EVENTS).write_text(json.dumps(dict(event=app.shared.EVENT,evidence=self.five))+"\n")
        (self.ctl/app.L.PROGRESS).write_bytes(app.L.wire({app.shared.AXIS:m,app.L.AXIS:self.fiscal}))

    def run_writer(self,records,hook=lambda _:None):
        return app.publish(self.ctl,records,work=self.work,hook=hook,verify_prior=lambda:self.five)

    def test_credit_once_and_preserve_fiscal_index_and_fields(self):
        got=self.run_writer([self.record])
        self.assertEqual(got["added"],["month61.14.2010"])
        self.assertEqual(got["progress"]["accepted_keys"],6746234)
        before=app.shared.snapshot(self.ctl)
        self.assertEqual(self.run_writer([self.record])["added"],[])
        self.assertEqual(before,app.shared.snapshot(self.ctl))
        self.assertEqual(before["raw"][app.L.INDEX],b'{"original":1}\n')
        self.assertEqual(json.loads(before["raw"][app.L.PROGRESS])[app.L.AXIS],self.fiscal)

    def test_duplicate_conflict_and_exact_retry_after_interrupt(self):
        def fail(n):
            if n==app.L.PROGRESS:
                raise InterruptedError(n)
        with self.assertRaises(InterruptedError):
            self.run_writer([self.record],hook=fail)
        after=self.run_writer([self.record])
        self.assertEqual(after["recovered"],["month61.14.2010"])
        self.assertEqual(after["added"],[])
        with self.assertRaisesRegex(ValueError,"ANNUAL_PRIOR_EVIDENCE_DRIFT"):
            self.run_writer([self.record|{"formal_keys":50}])

if __name__=="__main__":
    print(f"ISOLATED_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
