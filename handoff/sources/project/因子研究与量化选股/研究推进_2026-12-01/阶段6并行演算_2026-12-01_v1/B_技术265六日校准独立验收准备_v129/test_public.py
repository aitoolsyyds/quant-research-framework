"""Public contract readback and synthetic independent audit fixtures, no real rows."""
from collections import Counter
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import unittest

from audit_c127 import READSET, HOME_DIR, preflight, read, setup
from independent_core import (
    CODEC, check_locators, expand, expected_sample, pack_from_gzip,
    validate_grid, verify_seed, window_result, wire, within,
)

TEST_RESULT=HOME_DIR/'public_test_result.json'
SRC={a:'TALIB::'+a for a in ('SMA','EMA','RSI')}
PUBLIC_USES=[]


class Checks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw=read(READSET,Path(READSET['path']),PUBLIC_USES)
        plan=json.loads(raw)
        ref=plan['calendar']
        calendar=list(csv.DictReader(gzip.decompress(read(ref,Path(ref['path']),PUBLIC_USES)).decode('utf-8-sig').splitlines()))
        cls.catalog,cls.bounds,cls.schedule,_,_,_,cls.samples=setup(plan,calendar)

    def setUp(self):
        self.days=[(date(2018,1,2)+timedelta(days=i)).isoformat() for i in range(33)]
        self.positions={d:i for i,d in enumerate(self.days)}
        self.clocks={d:datetime.fromisoformat(d+'T21:00:00+00:00')+timedelta(days=1) for d in self.days}
        self.rows={d:dict(close=float(100+i),field_issue_mask=0,assumed_available_at=self.clocks[d])
                   for i,d in enumerate(self.days)}
        self.cut=self.clocks[self.days[-1]]+timedelta(seconds=1)

    def test_public_axes(self):
        self.assertEqual({b:len(x['targets']) for b,x in self.bounds.items()},{35:74,44:63})
        self.assertEqual(Counter(b for b,n,d in self.samples),{35:4,44:4})
        self.assertEqual({d for b,n,d in self.samples},{'2010-01-29','2020-12-31'})
        self.assertEqual(self.schedule['2020-12-31']['decision_session'],'2021-01-04')
        self.assertEqual(self.catalog['TALIB::STC']['parameters'],{'fast':23,'slow':50,'cycle':10})

    def test_ordered_gzip_signed_zero_and_duplicate_leaf(self):
        obj=dict(codec=CODEC,atoms=['alpha','beta','gamma'],rows=[
            dict(raw=-0.0,dependency_locators=[[0,2],[0,1],[2,1],[1,1]])])
        b=gzip.compress(wire(obj),mtime=0)
        row,=expand(pack_from_gzip(b,1024))
        self.assertEqual(row['dependency_locators'],['alpha','beta','alpha','gamma','beta'])
        self.assertEqual(struct.pack('>d',row['raw']).hex(),'8000000000000000')
        self.assertEqual(sha256(wire(row)+b'\n').hexdigest(),
                         sha256(b'{"dependency_locators":["alpha","beta","alpha","gamma","beta"],"raw":-0.0}\n').hexdigest())
        with self.assertRaisesRegex(ValueError,'BOUNDED_ORDERED_CODEC'):
            pack_from_gzip(b,20)

    def test_illegal_runs(self):
        for runs in [[[0,0]],[[False,1]],[[0,3]],[[-1,2]],[[0,1,2]],[[1,2]],[['0',1]]]:
            with self.subTest(runs=runs),self.assertRaises(ValueError):
                list(expand(dict(codec=CODEC,atoms=['A','B'],rows=[dict(dependency_locators=runs)])))
        with self.assertRaisesRegex(ValueError,'UNIQUE_ATOM'):
            list(expand(dict(codec=CODEC,atoms=['A','A'],rows=[])))

    def test_duplicate_wrong_and_reordered_keys(self):
        k=[('2010-01-29','SHARADAR:1','IND','X'),('2010-01-29','SHARADAR:2','IND','X')]
        validate_grid(k,set(k))
        for bad in [k[:1],k[:1]*2,[k[0],('2010-01-29','SHARADAR:2','IND','Y')],k[::-1]]:
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                validate_grid(bad,set(k))

    def test_literal_sma_exact_fraction(self):
        state,value=window_result(SRC['SMA'],self.days[-30:],self.rows,self.clocks,self.cut)
        self.assertEqual((state,value),('FINITE',Fraction(235,2)))
        self.assertTrue(within(117.5,value))
        self.assertFalse(within(117.5000005,value))

    def test_literal_ema_arithmetic_linear_solution(self):
        self.assertEqual(window_result(SRC['EMA'],self.days,self.rows,self.clocks,self.cut),
                         ('FINITE',Decimal('117.5')))

    def test_literal_rsi_one_sided_and_flat(self):
        self.assertEqual(window_result(SRC['RSI'],self.days,self.rows,self.clocks,self.cut),
                         ('FINITE',Decimal(100)))
        for d,r in self.rows.items():
            r['close']=float(200-self.positions[d])
        self.assertEqual(window_result(SRC['RSI'],self.days,self.rows,self.clocks,self.cut),
                         ('FINITE',Decimal(0)))
        for r in self.rows.values():
            r['close']=42.
        self.assertEqual(window_result(SRC['RSI'],self.days,self.rows,self.clocks,self.cut),
                         ('FINITE',Decimal(50)))

    def test_fixed_seed_and_gap_no_restart(self):
        for sid in (SRC['EMA'],SRC['RSI']):
            self.assertEqual(expected_sample(sid,'2010-01-29',['2010-01-29'],{'2010-01-29':0},{},{},self.cut),
                             ('SOURCE_NULL',None))
            row=dict(period_id='2010-01-29',status='SOURCE_NULL',raw=None,
                     reason_codes=['BEFORE_REGISTERED_SEED'],dependency_locators=[],seed_identity={'seed_date':'2018-01-02'})
            verify_seed(row,self.catalog[sid],self.positions)
            with self.assertRaisesRegex(ValueError,'BEFORE_REGISTERED_SEED'):
                verify_seed(row|dict(raw=0),self.catalog[sid],self.positions)
            sample=self.rows.copy(); del sample[self.days[0]]
            self.assertEqual(window_result(sid,self.days,sample,self.clocks,self.cut),('SOURCE_NULL',None))
            sample=self.rows.copy(); bad=self.days[1]
            sample[bad]=sample[bad]|dict(field_issue_mask=8)
            self.assertEqual(window_result(sid,self.days,sample,self.clocks,self.cut),('SOURCE_NULL',None))

    def test_late_clock_keeps_held_even_with_internal_gap(self):
        del self.rows[self.days[4]]
        d=self.days[10]
        self.rows[d]['assumed_available_at']=self.cut+timedelta(seconds=1)
        for sid in (SRC['EMA'],SRC['RSI']):
            self.assertEqual(window_result(sid,self.days,self.rows,self.clocks,self.cut),('HELD',None))

    def test_physical_locator_clock_and_repeat(self):
        d=self.days[30];prev=self.days[29]
        loc=f'B54_REAL:P:0:3:4:close'; missing=f'B54_REAL:ABSENT:71:{d}:close'
        row=dict(period_id=d,signal_available_at=self.clocks[d]+timedelta(seconds=1),native_security_id=71,
                 latest_input_available_at=self.clocks[d],dependency_locators=[loc,missing,loc])
        self.assertEqual(check_locators(row,{(0,3,4):(prev,self.clocks[prev])},{prev:{}},self.clocks,{}),1)
        with self.assertRaisesRegex(ValueError,'AFTER_OBSERVATION'):
            check_locators(row,{(0,3,4):(self.days[31],self.clocks[self.days[31]])},{},self.clocks,{})
        with self.assertRaisesRegex(ValueError,'MODEL_CLOCK'):
            check_locators(row|dict(latest_input_available_at=self.clocks[prev]),
                           {(0,3,4):(prev,self.clocks[prev])},{prev:{}},self.clocks,{})

    def test_commit_preflight_partial_and_wrong_path(self):
        folder=HOME_DIR/'public_fixture_nonexistent'
        fake=lambda p:dict(path=str(p),bytes=5,sha256='a'*64)
        t=dict(native=71,dates=['2010-01-29'])
        bound=dict(keys=316,keys_sha256='a'*64,targets=[t],parts=[])
        f=folder/'71.native.json.gz'
        commit=dict(files=[fake(f)|dict(keys=316)],keys=316,keys_sha256='a'*64,
                    role='C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1',cache_objects=[])
        idx=[dict(native=71,manifest=fake(folder/'native_checkpoints/71/window_manifest.json'),
                  body=dict(bytes=5,sha256='a'*64))]
        self.assertEqual(set(preflight(commit,idx,bound,folder)[0]),{71})
        with self.assertRaisesRegex(ValueError,'FILE_SET'):
            preflight(commit,[],bound,folder)
        with self.assertRaisesRegex(ValueError,'MEMBER_PINS'):
            preflight(commit|dict(files=[fake(folder.parent/f.name)|dict(keys=316)]),idx,bound,folder)


if __name__=='__main__':
    program=unittest.main(exit=False,verbosity=2)
    outcome=program.result
    result=dict(pid=os.getpid(),checks=outcome.testsRun,failures=len(outcome.failures),errors=len(outcome.errors),
                public_reads=PUBLIC_USES,real_output_or_checkpoint_reads=0,other_cache_reads=0,effects=False,
                success=outcome.wasSuccessful())
    print(json.dumps(result,ensure_ascii=False),flush=True)
    if outcome.wasSuccessful():
        with TEST_RESULT.open('x') as f:
            json.dump(result,f,ensure_ascii=False,indent=2)
    raise SystemExit(not outcome.wasSuccessful())
