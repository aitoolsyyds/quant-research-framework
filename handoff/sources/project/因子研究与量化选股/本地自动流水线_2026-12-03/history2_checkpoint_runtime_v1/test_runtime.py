"""Synthetic local native process interruption and typed checkpoint readback."""
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from phases import copy_object, frozen_roster, scope
from runtime import HERE, metadata, pin
from typed import pack, unpack

ENTRY=HERE/'runtime.py'


def cmd(root,*args):
    return [sys.executable,'-B',str(ENTRY),'run','--root',str(root),'--mode','synthetic',*args]


def execute(root,*args):
    return subprocess.run(cmd(root,*args),capture_output=True,text=True,timeout=20)


def wait_for(path,state,timeout=8):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if path.exists():
            val=metadata(path)
            if val.get('state')==state:
                return val
        time.sleep(.02)
    raise AssertionError(f'timeout {path}, {state}')


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder=Path(self.temp.name).resolve()

    def test_repeat_and_phase_hash_guard(self):
        root=self.folder/'job'
        self.assertEqual(execute(root).returncode,0)
        once=pin(root/'READY.json')
        res=execute(root)
        self.assertEqual(res.returncode,0)
        self.assertEqual(res.stdout.count('SKIP_COMMITTED'),4)
        self.assertEqual(pin(root/'READY.json'),once)
        p=root/'expected'/'work_01'/'fixture.typed.json'
        b=p.read_bytes()
        p.write_bytes(bytes([b[0]^1])+b[1:])
        self.assertIn('COMMIT_MEMBER_HASH',execute(root).stderr)

    def test_active_lock_and_resuming_same_worker(self):
        root=self.folder/'job'
        parent=subprocess.Popen(cmd(root,'--fixture','pause-expected'),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        receipt=root/'expected'/'attempts'/'1.json'
        try:
            child=wait_for(receipt,'STARTED')['pid']
            self.assertEqual(execute(root).returncode,75)
            os.kill(child,signal.SIGCONT)
            out,err=parent.communicate(timeout=10)
            self.assertEqual(parent.returncode,0,(out,err))
            self.assertEqual(metadata(receipt)['exit'],0)
            self.assertEqual(len(list((root/'expected'/'attempts').glob('*.json'))),1)
        finally:
            if parent.poll() is None:
                if receipt.exists() and 'pid' in metadata(receipt):
                    os.kill(metadata(receipt)['pid'],signal.SIGKILL)
                parent.kill()
                parent.communicate(timeout=5)

    def test_killed_worker_isolated_and_owned_restart(self):
        root=self.folder/'job'
        p=subprocess.Popen(cmd(root,'--fixture','pause-expected'),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        receipt=root/'expected'/'attempts'/'1.json'
        try:
            child=wait_for(receipt,'STARTED')['pid']
            input_pin=pin(root/'input'/'COMMIT.json')
            os.kill(child,signal.SIGKILL)
            p.communicate(timeout=10)
            self.assertEqual(p.returncode,137)
            self.assertEqual(metadata(receipt)['exit'],-signal.SIGKILL)
            self.assertFalse((root/'expected'/'COMMIT.json').exists())
            result=execute(root)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(pin(root/'input'/'COMMIT.json'),input_pin)
            self.assertEqual(metadata(root/'expected'/'attempts'/'2.json')['exit'],0)
        finally:
            if p.poll() is None:
                p.kill()
                p.communicate(timeout=5)

    def test_supervisor_death_child_still_owns_lock(self):
        root=self.folder/'job'
        parent=subprocess.Popen(cmd(root,'--fixture','pause-expected'),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        receipt=root/'expected'/'attempts'/'1.json'
        child=wait_for(receipt,'STARTED')['pid']
        try:
            parent.kill()
            parent.communicate(timeout=5)
            self.assertEqual(execute(root).returncode,75)
        finally:
            os.kill(child,signal.SIGKILL)
        end=time.monotonic()+5
        while (result:=execute(root)).returncode==75 and time.monotonic()<end:
            time.sleep(.02)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(metadata(receipt)['state'],'INTERRUPTED_UNOBSERVED_EXIT')
        self.assertIsNone(metadata(receipt)['exit'])

    def test_boundary_pause_and_input_binding_drift(self):
        root=self.folder/'job'
        root.mkdir()
        (root/'PAUSE').touch()
        self.assertEqual(execute(root).returncode,75)
        self.assertFalse((root/'input').exists())
        (root/'PAUSE').unlink()
        self.assertEqual(execute(root).returncode,0)
        bind=metadata(root/'BINDING.json')
        bind['config']['profile']='UNAPPROVED'
        (root/'BINDING.json').write_text(__import__('json').dumps(bind))
        self.assertIn('RUN_BINDING_CHANGED',execute(root).stderr)

    def test_failure_output_isolation_and_bounded_retry(self):
        root=self.folder/'job'
        first=execute(root,'--fixture','fail-compute')
        self.assertEqual(first.returncode,1)
        partial=root/'compute'/'work_01'/'failure_retained.json'
        evidence=pin(partial)
        self.assertFalse((root/'compute'/'COMMIT.json').exists())
        self.assertEqual(execute(root,'--fixture','fail-compute').returncode,1)
        self.assertEqual(execute(root,'--fixture','fail-compute').returncode,2)
        self.assertEqual(pin(partial),evidence)
        self.assertFalse((root/'READY.json').exists())

    def test_completed_expected_data_does_not_publish_partial(self):
        root=self.folder/'job'
        self.assertEqual(execute(root,'--fixture','exit-after-decode').returncode,1)
        old=root/'expected'/'work_01'/'fixture.typed.json'
        evidence=pin(old)
        self.assertEqual(execute(root).returncode,0)
        self.assertEqual(pin(old),evidence)
        self.assertIn('work_02/fixture.typed.json',metadata(root/'expected'/'COMMIT.json')['members'])

    def test_safe_checkpoint_input_resume_and_corrupt_copy(self):
        src=self.folder/'source.parquet'
        src.write_bytes(b'ARTIFICIAL SOURCE KEY AND QUALITY')
        ref=dict(path=str(src),**pin(src))
        out=self.folder/'copy.blob'
        copy_object(src,ref,out)
        src.unlink()
        receipt=copy_object(src,ref,out)
        self.assertEqual(receipt['original_bytes'],ref['bytes'])
        out.write_bytes(b'corruption')
        with self.assertRaisesRegex(ValueError,'COMPLETED_INPUT_DRIFT'):
            copy_object(src,ref,out)
        out2=self.folder/'second.blob'
        out2.with_suffix('.started.json').write_text('{}')
        out2.with_suffix('.partial').write_bytes(b'partial')
        with self.assertRaisesRegex(ValueError,'INPUT_STARTED_INCOMPLETE_NO_SOURCE_REPLAY'):
            copy_object(src,ref,out2)

    def test_exact_typed_wire_and_parquet_checkpoint(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        src=self.folder/'source.parquet'
        raw=pa.table({'native':pa.array([7,8],pa.int64()),'ordinal':pa.array([101,203],pa.int64()),
                      'revenue':pa.array([Decimal('0.123456789012345678'),None],pa.decimal256(76,18)),
                      'quality':pa.array([0,1],pa.uint8()),'unknown':pa.array([False,True]),
                      'model_at':pa.array([datetime(2010,1,1,tzinfo=timezone.utc),None],pa.timestamp('us','UTC')),
                      'actual_at':pa.array([None,None],pa.timestamp('us','UTC'))})
        pq.write_table(raw,src)
        ref=dict(path=str(src),**pin(src))
        dst=self.folder/'copy.blob'
        copy_object(src,ref,dst)
        self.assertTrue(pq.read_table(pa.BufferReader(dst.read_bytes())).equals(raw,check_metadata=True))
        item={'$history2':'literal','f':Fraction(2**20000+1,17), 'n':Decimal('-0E-18'),'id':(1,'ARY'),'null':None}
        self.assertEqual(pack(unpack(pack(item))),pack(item))

    def test_real_shaped_roster_adapter_on_synthetic_raster(self):
        import numpy as np
        from datetime import timedelta
        from phases import locals_for_real
        adapter,entry,_=locals_for_real()
        book=adapter.ProofBook([],'ARTIFICIAL_TEST','ARTIFICIAL')
        _,_,service,_,_=entry.producer_runtime(book)
        days=tuple(date(2008,1,1)+timedelta(days=i) for i in range(20))
        hours=tuple(datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc) for d in days)
        ids=np.arange(1,21053,dtype=np.int64)
        st=np.zeros((19,21052),dtype=np.uint8)
        st[:,0]=1
        st[:,1]=2
        loc=np.zeros(st.shape,dtype=np.int32)
        nodes={}
        for i,(d,t) in enumerate(zip(days[:18],hours[:18],strict=True)):
            k=f'HISTORY:{2000+i:04d}01'
            node=dict(key=k,date_key=d.isoformat(),observation=d.isoformat(),policy=adapter.POLICY,
                      known_at_model=t.isoformat(),asof_at=hours[i+1].isoformat(),
                      actual_published_at=None,actual_available_at=None)
            nodes[k]=dict(node=node,census={'EXCLUDED':21050,'ELIGIBLE':1,'UNKNOWN':1},
                          uses=[],necessary_numeric_fields=['revenueusd'])
        idx=dict(nodes=nodes,state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},
                 reason_codes={'OUT':0,'IN':1,'UNKNOWN':2})
        axes=dict(native=ids,date=np.array([d.isoformat() for d in days[:19]]),state=st,reason=st.copy(),
                  master_line=np.zeros(21052,dtype=np.int32),exchange_line=loc,sic_line=loc,life_line=loc)
        obj=frozen_roster(service,idx,axes,(days,hours))
        self.assertEqual((len(obj.nodes),len(obj.positions),len(obj.days)),(18,21052,19))
        self.assertEqual(obj.members(next(iter(nodes))),('SHARADAR:1',))
        self.assertEqual(obj.slot(next(iter(nodes)),'SHARADAR:2')['state'],'UNKNOWN')

    def test_no_body_real_bound_plan(self):
        cfg=scope('real')
        self.assertEqual(len(cfg['snapshots']),717)
        self.assertEqual(len(cfg['sample']),48)
        self.assertEqual(cfg['first_task']['planned_keys'],5190)


if __name__=='__main__':
    unittest.main(verbosity=2)
