import unittest
from copy import deepcopy
from versioned import replace_ready

class ExpectationBinding(unittest.TestCase):
    def setUp(self):
        self.period='201206';self.prior={'path':'old','sha256':'old'};self.new={'path':'new','sha256':'new'}
        self.frozen={'independent_ready':{self.period:self.prior},'calculation_plan':{'untouched':True}}
        self.meta=dict(keys=2916,source_count=162,native_count=18,decision_at='2012-07-02T20:00:01+00:00',expected_key_sha256='fixed',c110_tab_key_sha256='fixed_tab')
        self.map=dict(status='VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2',effects=False,months={self.period:dict(original_ready=self.prior,ready=self.new)})
        self.docs={'old':dict(months={self.period:self.meta}),'new':dict(status='INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2',effects=False,months={self.period:deepcopy(self.meta)})}
    def read(self,ref):return self.docs[ref['path']]
    def test_versioned_replacement_preserves_production_and_old_input(self):
        got=replace_ready(self.map,[self.period],self.frozen,self.read)
        self.assertEqual(got['independent_ready'][self.period],self.new)
        self.assertIs(got['calculation_plan'],self.frozen['calculation_plan'])
        self.assertEqual(self.frozen['independent_ready'][self.period],self.prior)
    def test_reject_changed_sample_or_clock(self):
        for field in ['keys','native_count','decision_at','expected_key_sha256']:
            with self.subTest(field=field):
                value=self.docs['new']['months'][self.period][field];self.docs['new']['months'][self.period][field]='changed'
                with self.assertRaises(ValueError):replace_ready(self.map,[self.period],self.frozen,self.read)
                self.docs['new']['months'][self.period][field]=value
    def test_reject_changed_original_source_and_missing_month(self):
        self.map['months'][self.period]['original_ready']={'path':'other'}
        with self.assertRaises(ValueError):replace_ready(self.map,[self.period],self.frozen,self.read)
        with self.assertRaises(ValueError):replace_ready(self.map,['202001'],self.frozen,self.read)

if __name__=='__main__':unittest.main(verbosity=2)
