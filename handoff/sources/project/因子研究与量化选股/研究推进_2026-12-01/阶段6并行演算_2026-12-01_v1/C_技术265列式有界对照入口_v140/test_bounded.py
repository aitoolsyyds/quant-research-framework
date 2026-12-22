"""Additional tests for predecode admission and the actual adapter on invented rows."""
from hashlib import sha256
import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import codec
import run_compare as driver
from original_public import A,B,C,value


class Bounded(unittest.TestCase):
    def test_total_of_six_footers_stops_before_any_decode(self):
        # Each declared footer fits alone. Even the original reader would have
        # decoded its first table; aggregate admission must call read zero times.
        reads=[]
        footers=[]
        class Reader:
            def read(self, **kwargs):
                reads.append(True)
                raise AssertionError('ANY_READ_WAS_PREMATURE')
        def footer(ref,name,cap):
            footers.append(name)
            return Reader(),150<<20
        refs={n:{'bytes':1024} for n in codec.SCHEMAS if n!='window'}
        with patch.object(codec,'parquet_footer',side_effect=footer):
            with self.assertRaisesRegex(ValueError,'PREDECODE_CUMULATIVE_FOOTER_CAP'):
                codec.read_partition(refs,100<<10)
        self.assertEqual(len(footers),6)
        self.assertEqual(reads,[])

    def test_resident_window_is_charged_before_decode(self):
        reads=[]
        class Reader:
            def read(self,**kwargs):
                reads.append(True)
        with patch.object(codec,'parquet_footer',return_value=(Reader(),90<<20)):
            with self.assertRaisesRegex(ValueError,'PREDECODE_CUMULATIVE_FOOTER_CAP'):
                codec.read_partition({'facts':{'bytes':100}},100<<10,resident=170<<20)
        self.assertEqual(reads,[])

    def test_real_parquet_admits_footers_first(self):
        with TemporaryDirectory(prefix='price140_footer_fixture_') as directory:
            path=Path(directory).resolve()
            refs={}
            facts={'window':codec.window({'synthetic':[A,B,C]}),
                   'contract':codec.pack('contract',[{'wire':b'{}'}])}
            for key,table in facts.items():
                refs[key]=codec.write_parquet(path/(key+'.parquet'),table)
            events=[]
            got=codec.read_partition(refs,128<<10,observe=events.append)
            self.assertEqual(events,['all_parquet_footers_admitted','parquet_table_decoded:window',
                                      'parquet_table_decoded:contract'])
            self.assertEqual(got['window'].to_pylist(),facts['window'].to_pylist())

    def test_compact_old_native_adapter_spans_cross_year(self):
        # Invented values with original wire tag, only to exercise the same branch.
        ys=['2020-12-31','2021-01-04']
        actual=[value(ys[0],'SYN::EMA',-0.0,[A,B,B,C]),value(ys[1],'SYN::EMA',0.0,[C,A])]
        for row in actual:
            row.update(origin='REAL',security_id='SHARADAR:101',native_security_id=101)
        key_digest=sha256(b''.join(codec.fiscal.line(x) for x in actual)).hexdigest()
        compact=[]
        for row,atoms in zip(actual,([[0,2],[1,2]],[[2,1],[0,1]]),strict=True):
            compact.append(row|{'dependency_locators':atoms})
        source=gzip.compress(codec.wire(dict(codec='C125_ORDERED_ATOM_RUNS_V1',atoms=[A,B,C],rows=compact)))
        original,size=driver.unpack_gzip(source,1<<20,1<<30)
        ticket=dict(native=101,bucket=35,full_fixed_dates=ys,ref=dict(path='invented',keys=2,canonical_sha256=key_digest))
        caps=dict(output_bytes=2<<20,peak_rss=1<<30,reserve=0)
        events=[]
        with TemporaryDirectory(prefix='price140_adapter_fixture_') as directory:
            result=driver.convert_native(Path(directory).resolve(),original,ticket,[('SYN::EMA','value')],caps,events)
            self.assertEqual(result['keys'],2)
            self.assertEqual([r['year'] for r in result['commits']],['2020','2021'])
            self.assertEqual([r['canonical'] for r in result['commits']],
                             [sha256(codec.fiscal.line(row)).hexdigest() for row in actual])
            self.assertEqual(sum(r['stage']=='all_parquet_footers_admitted' for r in events),2)
            self.assertGreater(size,len(source))
        self.assertTrue(any(x['arrow_allocated']>0 for x in events))
        self.assertTrue(all(x['peak_rss']>0 and x['seconds_since_native_start']>=0 for x in events))

    def test_inflate_and_source_wire_mismatch_preserve_boundary(self):
        source=gzip.compress(b'x'*4096)
        with self.assertRaisesRegex(ValueError,'C127_COMPACT_INFLATE_CAP'):
            driver.unpack_gzip(source,1024,1<<30)
        ticket=dict(native=101,bucket=35,full_fixed_dates=['2020-12-31'],ref={'keys':1,'canonical_sha256':'0'*64})
        row=value('2020-12-31','SYN::C',None,[])
        row.update(origin='REAL',security_id='SHARADAR:101',native_security_id=101)
        pack={'atoms':[],'rows':[row]}
        with self.assertRaisesRegex(ValueError,'EXACT_ORIGINAL_KEYSET_ORDER_AND_WIRE'):
            driver.original_digests(pack,ticket,[('SYN::C','value')])


if __name__=='__main__':
    unittest.main(verbosity=2)
