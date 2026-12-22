"""Synthetic responses only. No model values, real windows or prepared data."""
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from codec import Window, decode, encode, pack, publish_year, resume_year, table_from_pin, window, wire, write_parquet

S='SYNTHETIC:101'
T='SYNTHETIC:102'
A='SYN:PACK1:RG0:O10:PHYS100:close'
B='SYN:PACK1:RG0:O10:PHYS100:volume'
C='SYN:PACK1:RG0:O11:PHYS101:close'
D='SYN:PACK2:RG0:O10:PHYS100:close'
CAP=2<<20


def value(day, source, raw, deps, **extra):
    state=extra.pop('status','FINITE' if raw is not None else 'SOURCE_NULL')
    return dict(security_id=S,native_security_id=101,period_id=day,source_id=source,component_id='value',
        origin='ARTIFICIAL',route_id='exact:scope',source_version='fixture-v1',project_version='fixture-project-v2',
        input_basis={'close':{'unit':'split-adjusted'}},unit='index-point',output_unit='ratio',
        parameters={'x':30,'nested':['ok',None]},raw=raw,scalar_kind='integer' if type(raw) is int else 'float64',
        status=state,dependency_locators=deps,observation_endpoint=day,history_profile='test-fixed',
        actual_available_at=None,actual_published_at=None,score=None,reason_codes=[],
        signal_available_at='2021-01-04T21:00:01+00:00',
        qualification_asof_at='2021-01-04T21:00:00+00:00',**extra)


class Public(unittest.TestCase):
    def setUp(self):
        t=TemporaryDirectory(prefix='price265_codec_artificial_')
        self.addCleanup(t.cleanup)
        self.root=Path(t.name).resolve()
        self.atoms=window({S:[A,B,C,D],T:[B,A]})
        self.win=Window(self.atoms)
        self.window_pin=write_parquet(self.root/'shared_native_window.parquet',self.atoms)
        one='2020-12-31'
        two='2021-01-04'
        self.old=[value(one,'SYN::EMA',-0.0,[A,B,B,C,A,D],latest_input_available_at=None,
                        certificate=dict(method='interval',interval=['0x2','0x3'],metadata=dict(proof=None)),
                        seed_identity=dict(seed_date='2018-01-02',seed_index=0),prefix_bars=751),
                  value(one,'SYN::SUM',0,[C],latest_input_available_at='2021-01-04T21:00:00+00:00'),
                  value(one,'SYN::WARMUP',None,[],status='HELD')]
        self.new=[value(two,'SYN::EMA',0.0,[A,B,C,D,A],certificate=None),
                  value(two,'SYN::MISSING',None,None)]
        del self.new[1]['raw']
        self.pin={'public':'fixture identity', 'snapshot':'no-real-data', 'input_sha':'c'*64}

    def test_raw_float_bits_signedzero_and_integer(self):
        tabs,_=encode(self.old,self.win)
        rows=list(decode(tabs,self.win))
        self.assertEqual(tabs['facts']['raw_tag'].to_pylist(),[2,3,1])
        self.assertEqual(tabs['facts']['raw_bits'][0].as_py(),1<<63)
        self.assertEqual(rows[0]['raw'].hex(),'-0x0.0p+0')
        self.assertIs(type(rows[1]['raw']),int)
        self.assertEqual(rows[1]['raw'],0)
        self.assertIsNone(rows[2]['raw'])

    def test_wire_order_repeat_role_and_namespace_roundtrip(self):
        tabs,digest=encode(self.old,self.win)
        restored=list(decode(tabs,self.win))
        self.assertEqual([wire(x) for x in restored],[wire(x) for x in self.old])
        self.assertEqual(digest,sha256(b''.join(wire(r)+b'\n' for r in self.old)).hexdigest())
        self.assertEqual(restored[0]['dependency_locators'],[A,B,B,C,A,D])

    def test_explicit_null_absence_and_empty_are_distinct(self):
        src=[*self.new,value('2021-01-05','SYN::NO_CLOCK',None,[])]
        del src[2]['actual_available_at']
        del src[2]['dependency_locators']
        tabs,_=encode(src,self.win)
        restored=list(decode(tabs,self.win))
        self.assertEqual([wire(x) for x in restored],[wire(x) for x in src])
        self.assertNotIn('raw',restored[1])
        self.assertIsNone(restored[1]['dependency_locators'])
        self.assertNotIn('actual_available_at',restored[2])
        self.assertNotIn('dependency_locators',restored[2])

    def test_crossyear_same_dictionary_recovery_and_no_overwrite(self):
        a=publish_year(self.root/'2020','2020',self.old,self.window_pin,self.pin,CAP)
        b=publish_year(self.root/'2021','2021',self.new,self.window_pin,self.pin,CAP)
        self.assertEqual(a['window'],b['window'])
        for name,res in [('2020',a),('2021',b)]:
            self.assertEqual(res,resume_year(self.root/name,authority=self.pin,window_pin=self.window_pin,cap=CAP))
        with self.assertRaises(FileExistsError):
            publish_year(self.root/'2020','2020',self.old,self.window_pin,self.pin,CAP)
        with self.assertRaisesRegex(ValueError,'NO_STALE_YEAR_OR_WINDOW_RESUME'):
            resume_year(self.root/'2020',authority={'different':True},window_pin=self.window_pin,cap=CAP)

    def test_partial_does_not_commit_and_valid_first_exists(self):
        publish_year(self.root/'2020','2020',self.old,self.window_pin,self.pin,CAP)
        with self.assertRaisesRegex(ValueError,'OBSERVATION_YEAR_OUTSIDE_COMMIT'):
            publish_year(self.root/'2021','2021',self.old,self.window_pin,self.pin,CAP)
        self.assertFalse((self.root/'2021/COMMIT.json').exists())
        self.assertTrue((self.root/'2021/facts.parquet').is_file())
        with self.assertRaisesRegex(ValueError,'NO_PUBLISHED_COMMIT'):
            resume_year(self.root/'2021',authority=self.pin,window_pin=self.window_pin,cap=CAP)
        self.assertEqual(resume_year(self.root/'2020',authority=self.pin,window_pin=self.window_pin,cap=CAP)['keys'],3)

    def test_invalid_span_other_security_and_out_of_range(self):
        tabs,_=encode(self.old,self.win)
        original=tabs['paths'].to_pylist()
        for start,length,reason in [(4,1,'EXACT_NATIVE_WINDOW_REFERENCE'), (3,99,'EXACT_ORDERED_SPAN_BOUND')]:
            changed=[dict(x) for x in original]
            changed[0]=dict(starts=[start],lengths=[length])
            with self.assertRaisesRegex(ValueError,reason):
                list(decode(tabs|{'paths':pack('paths',changed)},self.win))
        with self.assertRaisesRegex(ValueError,'ATOM_NOT_IN_NATIVE_WINDOW'):
            encode([self.old[0]|dict(dependency_locators=['absent'])],self.win)

    def test_commit_data_tamper_detectable(self):
        recorded=publish_year(self.root/'2020','2020',self.old,self.window_pin,self.pin,CAP)
        target=Path(recorded['tables']['facts']['path'])
        payload=target.read_bytes()
        target.write_bytes(payload[:-1]+bytes((payload[-1]^1,)))
        with self.assertRaisesRegex(ValueError,'EXACT_TABLE_PAYLOAD'):
            resume_year(self.root/'2020',authority=self.pin,window_pin=self.window_pin,cap=CAP)

    def test_encountered_exact_uint64_doesnt_accept_nan(self):
        with self.assertRaisesRegex(ValueError,'EXPECTED_FINITE_FLOAT64_OR_NULL'):
            encode([self.old[0]|dict(raw=float('nan'))],self.win)
        with self.assertRaisesRegex(ValueError,'RAW_INT64_OR_FLOAT64'):
            encode([self.old[0]|dict(raw=True)],self.win)


if __name__=='__main__':
    print(f'C139_PUBLIC_TEST pid={os.getpid()}',flush=True)
    unittest.main(verbosity=2)
