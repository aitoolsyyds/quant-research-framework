"""Apply the two policies to pinned C125 control metadata without opening any output."""
from collections import Counter
import copy
import csv
import gzip
import json
import os
from pathlib import Path
import unittest

from audit_with_sample_policy import bind, original_audit, policy_for, read
from sample_policy import ANCHOR, EXTENDED, request_keys, select

HERE=Path(__file__).resolve().parent


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base=original_audit()
        ref=base.READSET
        cls.plan=json.loads(read(ref,Path(ref['path'])))
        ref=cls.plan['calendar']
        cls.cal=list(csv.DictReader(gzip.decompress(read(ref,Path(ref['path']))).decode('utf-8-sig').splitlines()))
        cls.original=base.setup(cls.plan,cls.cal)
        cls.policy=policy_for(base,cls.plan,cls.cal)

    def test_counts_and_original_coordinates(self):
        anchor=self.original[-1]
        self.assertEqual({
            (35,188067,'2010-01-29'),(35,199779,'2010-01-29'),
            (44,180332,'2010-01-29'),(44,194668,'2010-01-29'),
            (35,187747,'2020-12-31'),(35,110115,'2020-12-31'),
            (44,197356,'2020-12-31'),(44,110508,'2020-12-31'),
        },anchor)
        self.assertEqual(len(self.policy['samples'][ANCHOR]),24)
        self.assertEqual(len(self.policy['samples'][EXTENDED]),72)

    def test_no_new_native_all_three_eligible_days_each(self):
        anchor=self.original[-1]
        new=select(self.plan,anchor)
        self.assertEqual({(b,n) for b,n,d in new},{(b,n) for b,n,d in anchor})
        self.assertEqual(set(Counter((b,n) for b,n,d in new).values()),{3})
        self.assertTrue(anchor<new)
        self.assertEqual({d for b,n,d in new if n==110115},{'2020-12-30','2020-12-31','2021-01-04'})
        self.assertEqual({d for b,n,d in new if n==188067},{'2010-01-28','2010-01-29','2010-02-01'})
        self.assertEqual(Counter(b for b,n,d,f in request_keys(new)),{35:36,44:36})

    def test_rng_unused_bad_mode_and_missing_eligible_day(self):
        with self.assertRaisesRegex(ValueError,'EXACT_SAMPLE_MODE'):
            select(self.plan,self.original[-1],'arbitrary')
        plan=copy.deepcopy(self.plan)
        cohort=next(b for b in plan['expected_bucket_bounds'] if b['bucket']==35)
        native=next(t for t in cohort['targets'] if t['native']==188067)
        native['dates'].remove('2010-02-01')
        with self.assertRaisesRegex(ValueError,'EXACT_THREE_ELIGIBLE'):
            select(plan,self.original[-1])

    def test_real_adapter_callable_on_plan_and_refuses_scope_mutation(self):
        base=original_audit()
        bind(base,self.policy,EXTENDED)
        selected=base.setup(self.plan,self.cal)
        self.assertEqual(selected[:-1],self.original[:-1])
        self.assertEqual(len(selected[-1]),24)
        base2=original_audit()
        bind(base2,self.policy,ANCHOR)
        self.assertEqual(base2.setup(self.plan,self.cal),self.original)
        mutated=copy.deepcopy(self.policy)
        mutated['samples'][EXTENDED].pop()
        base3=original_audit(); bind(base3,mutated,EXTENDED)
        with self.assertRaisesRegex(ValueError,'EXACT_FROZEN_COORDINATES'):
            base3.setup(self.plan,self.cal)


if __name__=='__main__':
    program=unittest.main(exit=False,verbosity=2)
    ok=program.result.wasSuccessful()
    if ok:
        with (HERE/'SAMPLE_POLICY.json').open('x') as f:
            json.dump(Tests.policy,f,ensure_ascii=False,indent=2)
            f.write('\n')
    print(json.dumps(dict(pid=os.getpid(),checks=program.result.testsRun,success=ok,
        frozen_axes={'anchor':24,'all_eligible':72},real_output_or_checkpoint_reads=0,effects=False)),flush=True)
    raise SystemExit(not ok)
