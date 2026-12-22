"""Local artificial state/transaction fixtures, separate from official CTL."""
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
import unittest
from unittest.mock import patch

import collector
from evidence import FIRST, payload_inventory, verify_outputs
from ledger import (AXIS, BASE_KEYS, BASE_PERIODS, EVENTS, INDEX, NAMES, PROGRESS, commit,
                    ledger_snapshot, recover, wire, writer)

NEW='fiscal162.201106.201107'


class LedgerTest(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root=Path(tmp.name).resolve()
        self.ctl=root/'fixture-ctl'
        self.ctl.mkdir()
        self.work=root/'fixture-journal'
        self.work.mkdir()
        self.pilot=dict(path=str(self.ctl/'mock_pilot.json'),bytes=13,sha256='0'*64)
        values={p:400000 for p in BASE_PERIODS}
        values[BASE_PERIODS[0]]+=BASE_KEYS-sum(values.values())
        values.update({'201106':17,'201107':19})
        self.ctx=dict(pilot_pin=self.pilot,pilot={'scope':{'structure_keys':800000}},
            bundle={'fixture':True},nodes={FIRST:{'identity':'a'*64},NEW:{'identity':'b'*64}},
            months={k:{'total_keys':v} for k,v in values.items()})
        self.other={'keys':14,'nested':[{'retains':True}]}
        self.orig={
            PROGRESS:wire({AXIS:dict(accepted_keys=BASE_KEYS,accepted_periods=list(BASE_PERIODS),planned_keys=79327674,
                                    planned_periods=192,effects=False),'OTHER_FAMILY':self.other}),
            EVENTS:(json.dumps(dict(event='real_automatic_fiscal_pilot_root_acceptance',
                                     receipt=self.pilot,accepted_keys=800000))+'\n').encode()
        }
        for n,raw in self.orig.items():
            (self.ctl/n).write_bytes(raw)
        self.r=dict(task_id=NEW,identity='b'*64,sqlite_result_identity='c'*64,structure_keys=36,
                    prespecified_numeric_cases=5832,months={'201106':{'keys':17},'201107':{'keys':19}})
        self.first=dict(task_id=FIRST,identity='a'*64,sqlite_result_identity='f'*64,structure_keys=800000,
                    prespecified_numeric_cases=5832,months={'201104':{'keys':400000},'201105':{'keys':400000}})

    def apply(self, records=None):
        with writer(self.work):
            recover(self.ctl,self.work)
            return commit(self.ctl,self.work,ledger_snapshot(self.ctl,self.ctx),records or [self.r])

    def test_success_first_pair_no_recount_and_idempotent(self):
        self.assertEqual(self.apply([self.first,self.r]),[NEW])
        progress=json.loads((self.ctl/PROGRESS).read_bytes())
        self.assertEqual(progress[AXIS]['accepted_keys'],BASE_KEYS+36)
        self.assertEqual(progress['OTHER_FAMILY'],self.other)
        now={n:(self.ctl/n).read_bytes() for n in NAMES}
        self.assertEqual(self.apply([self.first,self.r]),[])
        self.assertEqual(now,{n:(self.ctl/n).read_bytes() for n in NAMES})
        self.assertEqual(len(now[EVENTS].splitlines()),2)

    def test_official_partial_month_conflicts_instead_of_overwriting(self):
        p=self.ctl/PROGRESS
        state=json.loads(p.read_bytes())
        state[AXIS]['accepted_periods'].append('201106')
        state[AXIS]['accepted_keys']+=17
        p.write_bytes(wire(state))
        with self.assertRaisesRegex(ValueError,'PROGRESS_BASELINE_CONFLICT'):
            self.apply()
        self.assertEqual(json.loads(p.read_bytes()),state)
        self.assertFalse((self.ctl/INDEX).exists())

    def interrupt(self):
        def fail(name):
            if name==EVENTS:
                raise InterruptedError('fixture crash after first rename')
        with writer(self.work),self.assertRaises(InterruptedError):
            commit(self.ctl,self.work,ledger_snapshot(self.ctl,self.ctx),[self.r],before_replace=fail)
        self.assertTrue((self.ctl/INDEX).exists())
        self.assertEqual((self.ctl/EVENTS).read_bytes(),self.orig[EVENTS])
        self.assertTrue((self.work/'active.json').exists())

    def test_interrupted_multi_file_publish_recovers_once(self):
        self.interrupt()
        self.assertEqual(self.apply(),[])
        self.assertEqual(len((self.ctl/EVENTS).read_bytes().splitlines()),2)
        self.assertFalse((self.work/'active.json').exists())

    def test_recovery_refuses_external_edit(self):
        self.interrupt()
        p=self.ctl/PROGRESS
        d=json.loads(p.read_bytes())
        d['OTHER_FAMILY']['keys']+=1
        p.write_bytes(wire(d))
        with self.assertRaisesRegex(ValueError,'RECOVERY_CONFLICT'):
            self.apply()
        self.assertEqual(json.loads(p.read_bytes()),d)
        self.assertEqual((self.ctl/EVENTS).read_bytes(),self.orig[EVENTS])

    def test_two_simultaneous_collectors_add_one_event(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            result=list(pool.map(lambda _:self.apply(),range(2)))
        self.assertCountEqual(result,[[NEW],[]])
        self.assertEqual(len((self.ctl/EVENTS).read_bytes().splitlines()),2)

    def test_accepted_period_with_new_identity_rejected(self):
        self.apply()
        changed=self.r | {'sqlite_result_identity':'d'*64}
        with self.assertRaisesRegex(ValueError,'PREVIOUSLY_ACCEPTED_RESULT_DRIFT'):
            self.apply([changed])

    def test_byte_level_parquet_mismatch(self):
        p=self.ctl/'volume.parquet'
        p.write_bytes(b'artificial payload')
        encode=lambda x:wire(x)
        ref={str(p):dict(bytes=p.stat().st_size,sha256=sha256(p.read_bytes()).hexdigest())}
        root=self.ctl
        passed,_=payload_inventory(root,1<<20,ref,encode)
        self.assertGreater(passed['payload_bytes'],p.stat().st_size)
        p.write_bytes(b'artificial payloae')
        with self.assertRaisesRegex(ValueError,'PHYSICAL_PARQUET_SHA_MISMATCH'):
            payload_inventory(root,1<<20,ref,encode)

    def test_partial_bucket_list_refuses_pair(self):
        manifest={p:{'pending':[],'uncommitted':[],'commits':{}} for p in ('201106','201107')}
        produced={p:{'buckets':[]} for p in manifest}
        with self.assertRaisesRegex(ValueError,'COMPLETE_64_BUCKETS'):
            verify_outputs(self.ctl,{'commits':manifest},{'months':produced},tuple(manifest),{})


class FollowTest(unittest.TestCase):
    def fixture(self, state,paused=False):
        return dict(states={NEW:state},paused=paused,exceptions=[],verified=[],
                    eligible_new_pairs=[],eligible_new_keys=0,official=None)

    def follow(self,fixture):
        buffer=StringIO()
        with patch.object(collector,'load',return_value={}),patch.object(collector,'collect',return_value=fixture), \
             patch.object(collector,'add_baseline',side_effect=lambda _,r:r), \
             patch.object(sys,'argv',['collector.py','follow','--interval','1','--timeout','1']),redirect_stdout(buffer):
            exit_code=collector.main()
        return exit_code,[json.loads(line) for line in buffer.getvalue().splitlines()]

    def test_follow_finishes_at_terminal_or_explicit_pause(self):
        code,events=self.follow(self.fixture('passed'))
        self.assertEqual((code,events[-1]['status']),(0,'FOLLOW_TERMINAL'))
        code,events=self.follow(self.fixture('paused',True))
        self.assertEqual((code,events[-1]['status']),(3,'FOLLOW_SUSPENDED_BY_EXISTING_PAUSE'))

    def test_follow_waits_and_exits_after_pending_clears(self):
        advancing=self.fixture('pending')
        done=self.fixture('passed')
        with patch.object(collector,'load',return_value={}),patch.object(collector,'collect',side_effect=[advancing,done]), \
             patch.object(collector,'add_baseline',side_effect=lambda _,r:r),patch.object(collector.time,'sleep') as wait, \
             patch.object(sys,'argv',['collector.py','follow','--interval','1','--timeout','60']),redirect_stdout(StringIO()):
            self.assertEqual(collector.main(),0)
            wait.assert_called_once()


if __name__=='__main__':
    unittest.main(verbosity=2)
