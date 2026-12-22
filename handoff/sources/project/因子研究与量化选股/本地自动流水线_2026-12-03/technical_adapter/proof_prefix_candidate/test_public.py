"""Exact prefix, fork, missing/NULL, and corruption regression tests."""
from copy import deepcopy
from hashlib import sha256
import os
from pathlib import Path
import unittest

import pyarrow as pa

from prefix_codec import BOOK_SCHEMA, HISTORIES, ROW_SCHEMA, decode, encode, evidence_sha, wire


def evidence(first,second,seed=None):
    return dict(reason_codes=['valid'],prefix_bars=12,seed_identity=seed,
                certificate={HISTORIES[0]:first,HISTORIES[1]:second,'export_certificate':{'raw':-0.0}})


class Prefix(unittest.TestCase):
    def setUp(self):
        seed=dict(source_id='TALIB::STC',seed_date='2009-12-31')
        a=dict(branch='hold',input_ordinal=100)
        b=dict(branch='positive',input_ordinal=101)
        self.parts=[[wire(evidence(['held','held'],[a,a],seed)),
                     wire(evidence(['held','held','positive'],[a,a,b],seed)),
                     wire(dict(certificate=None,seed_identity=None,reason_codes=None))],
                    [wire(evidence(['held','fork'],[a,b],seed)),
                     wire(evidence([],[],seed)),wire(dict(certificate={},reason_codes=[])),
                     wire(dict(prefix_bars=None))]]
        self.rows,self.books,self.stats=encode(self.parts)
        self.sizes=[len(x) for x in self.parts]
        self.h=evidence_sha(self.parts)

    def changed_rows(self,mutate):
        records=self.rows.to_pylist()
        mutate(records)
        return pa.Table.from_pylist(records,schema=ROW_SCHEMA)

    def changed_books(self,mutate):
        values=self.books.to_pylist()
        mutate(values)
        return pa.Table.from_pylist(values,schema=BOOK_SCHEMA)

    def test_lossless_with_ordered_duplicates_fork_and_cross_year(self):
        self.assertEqual(decode(self.rows,self.books,self.sizes,self.h),self.parts)
        self.assertEqual(self.stats['seed_objects'],1)
        self.assertEqual(self.stats['first_range_branches_sequences'],2)
        self.assertEqual(self.stats['first_range_branches_stored_atoms'],5)
        self.assertLess(self.stats['first_range_branches_stored_atoms'],self.stats['first_range_branches_logical_atoms'])

    def test_out_of_range_reference(self):
        rows=self.changed_rows(lambda r:r[0].update(first_range_branches=2**32-1))
        with self.assertRaisesRegex(ValueError,'PREFIX_TYPED_REFERENCE'):
            decode(rows,self.books,self.sizes,self.h)

    def test_wrong_prefix_length(self):
        for wrong in (1,100,None):
            rows=self.changed_rows(lambda r:r[0].update(first_range_branches_length=wrong))
            with self.assertRaisesRegex(ValueError,'BYTES_CHANGED|PREFIX_END_OR_COLLISION|LENGTH_PRESENCE'):
                decode(rows,self.books,self.sizes,self.h)

    def test_wrong_reference_type(self):
        rows=self.changed_rows(lambda r:r[0].update(first_range_branches=r[0]['seed']))
        with self.assertRaisesRegex(ValueError,'PREFIX_TYPED_REFERENCE'):
            decode(rows,self.books,self.sizes,self.h)

    def test_proof_substitution_preserves_schema_but_fails_evidence_hash(self):
        ref=self.rows['second_range_certificates'][0].as_py()
        book=self.changed_books(lambda r:r[ref].update(value=wire([{'branch':'forged'},3,4])))
        with self.assertRaisesRegex(ValueError,'ORIGINAL_EVIDENCE_BYTES_CHANGED'):
            decode(self.rows,book,self.sizes,self.h)

    def test_missing_reordered_and_duplicated_ordinal(self):
        with self.assertRaisesRegex(ValueError,'PREFIX_EVIDENCE_ROW_COUNT'):
            decode(self.rows.slice(0,6),self.books,self.sizes,self.h)
        for source in ([1,0,2,3,4,5,6],[0,0,2,3,4,5,6]):
            with self.assertRaisesRegex(ValueError,'PREFIX_OWNED_DICTIONARY_ORDER'):
                decode(self.rows.take(source),self.books,self.sizes,self.h)

    def test_restored_STC_certificate_passes_same_frozen_independent_checker(self):
        from types import ModuleType
        here=Path(__file__).resolve().parent
        older=here.parent/'price_production_adopted_stc/public_result/stc_fixture_expected.json'
        actual=here.parent/'price_production_adopted/public_final/produced'
        from measure_sample import CODE,CODE_SHA,blob
        ref=here.parents[1]/'validation/price265_2010_44/stc_supplement/stc_reference.py'
        frozen=blob(ref,'ee21c834027e5faa5364521c0765db72965d244ebd1fad64237fa696d1bd7a76')
        checker=ModuleType('frozen_stc_checker')
        exec(compile(frozen,str(ref),'exec'),vars(checker))
        import json
        expected={tuple(r['key']):r for r in json.loads(older.read_bytes())}
        codec=ModuleType('c140_public_codec')
        codec.__file__=str(CODE/'codec.py')
        exec(compile(blob(CODE/'codec.py',CODE_SHA),codec.__file__,'exec'),vars(codec))
        checked=0
        ready=json.loads((actual/'READY.json').read_bytes())
        for f in ready['files']:
            if not f['path'].endswith('/COMMIT.json'):
                continue
            commit=json.loads(blob(Path(f['path']),f['sha256']))
            tables,window=codec.verify_payload(commit,32<<20)
            wires=[tables['evidence']['wire'].to_pylist()]
            r,b,_=encode(wires)
            [recovered]=decode(r,b,[len(wires[0])],evidence_sha(wires))
            tables['evidence']=codec.pack('evidence',[dict(wire=x) for x in recovered])
            for row in codec.decode(tables,window):
                key=tuple(row[k] for k in codec.KEY)
                if key in expected:
                    checker.check_result_certificate(expected[key],row)
                    checked+=1
        self.assertEqual(checked,2)


if __name__=='__main__':
    print(f'public_pid={os.getpid()}',flush=True)
    unittest.main(verbosity=2)
