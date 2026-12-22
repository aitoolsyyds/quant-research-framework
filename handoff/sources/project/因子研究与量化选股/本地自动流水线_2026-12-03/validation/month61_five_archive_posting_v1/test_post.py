from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import post as app

L=app.ledger


class Posting(unittest.TestCase):
    def setUp(self):
        d=TemporaryDirectory(prefix="month61-fixture-",dir=app.HERE)
        self.addCleanup(d.cleanup)
        root=Path(d.name)
        self.ctl=root/"ctl"
        self.work=root/"work"
        self.ctl.mkdir()
        self.work.mkdir()
        m=dict(accepted_bucket_years=224,accepted_keys=6605934,total_bucket_years=1024,total_keys=29870297)
        self.other={"scope":"leave unchanged","keys":11232918}
        self.index=b'{"fiscal_only":"previous bytes"}\n'
        (self.ctl/L.INDEX).write_bytes(self.index)
        (self.ctl/L.EVENTS).write_bytes(b'{"event":"prior_fiscal"}\n')
        (self.ctl/L.PROGRESS).write_bytes(L.wire({app.AXIS:m,L.AXIS:self.other}))
        self.proof=app.verify()

    def test_posts_once_and_preserves_fiscal_fields_and_bytes(self):
        got=app.post(self.ctl,self.work,self.proof)
        self.assertEqual(len(got["added"]),5)
        self.assertEqual(got["axis"]["accepted_keys"],6713721)
        self.assertEqual(got["formal_fiscal_index_sha256"],sha256(self.index).hexdigest())
        self.assertEqual(json.loads((self.ctl/L.PROGRESS).read_bytes())[L.AXIS],self.other)
        before=app.snapshot(self.ctl)
        self.assertEqual(app.post(self.ctl,self.work,self.proof)["added"],[])
        self.assertEqual(before,app.snapshot(self.ctl))

    def test_duplicate_in_previous_official_log_stops_before_writes(self):
        with (self.ctl/L.EVENTS).open("ab") as f:
            f.write(b'{"event":"old","task_id":"month61.12.2010"}\n')
        before=app.snapshot(self.ctl)
        with self.assertRaisesRegex(ValueError,"MONTH61_SLOT_ALREADY_IN_OFFICIAL_LOG"):
            app.post(self.ctl,self.work,self.proof)
        self.assertEqual(before,app.snapshot(self.ctl))

    def test_interrupted_progress_recovers_without_double_credit(self):
        def crash(n):
            if n==L.PROGRESS:
                raise InterruptedError(n)
        with self.assertRaises(InterruptedError):
            app.post(self.ctl,self.work,self.proof,hook=crash)
        final=app.post(self.ctl,self.work,self.proof)
        self.assertEqual(len(final["recovered"]),5)
        self.assertEqual(final["added"],[])
        self.assertEqual(final["axis"]["accepted_bucket_years"],229)
        self.assertEqual(len((self.ctl/L.EVENTS).read_bytes().splitlines()),2)


if __name__=="__main__":
    print(f"ISOLATED_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
