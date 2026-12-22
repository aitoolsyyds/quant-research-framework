import unittest,json,copy
import run as R
class LiveThree(unittest.TestCase):
 def fixture(self,bucket=2):
  b=R.doc(R.pin(R.H/'scopes'/f'cross26.{bucket:02d}.2011'/'BINDING.json'));return b,R.doc(b['selection']),R.doc(b['scope_queue'])
 def test_exact_selection_only_and_service_objects(self):
  for bucket in [1,2,3]:R.selection_contract(*self.fixture(bucket))
  self.assertIs(R.full_collect_plan.__code__,R.C.full_collect_plan.__code__);self.assertIs(R.supervisor_factory.__code__,R.C.supervisor_factory.__code__);self.assertIs(R.owner_identity.__code__,R.old.owner_identity.__code__)
 def test_wrong_scope_rejected(self):
  a=list(self.fixture());a[1]['scope']='cross26.03.2011'
  with self.assertRaisesRegex(ValueError,'THREE_SCOPE'):R.selection_contract(*a)
 def test_partial_selection_not_whole_rejected(self):
  a=list(self.fixture());a[1]['allowed_segments']=a[1]['allowed_segments'][:1]
  with self.assertRaisesRegex(ValueError,'ALL16'):R.selection_contract(*a)
 def test_missing_attempt_group_rejected(self):
  b,_,_=self.fixture();started=R.doc(b['started']);groups=[{'ARTIFICIAL':i}for i in range(16)];terminal=dict(scope=b['scope'],validated_groups=groups[:-1],whole_scope_collected=False,monolithic_compute_success_claimed=False,formal_credit=0)
  with self.assertRaisesRegex(ValueError,'TERMINAL_ALL_GROUPS'):R.attempt_contract(b,started,terminal,groups)
 def test_wrong_attempt_identity_rejected(self):
  b,_,_=self.fixture();started=R.doc(b['started']);started['identity']=[b['owner']['pid'],'WRONG'];terminal=dict(scope=b['scope'],validated_groups=[],whole_scope_collected=False,monolithic_compute_success_claimed=False,formal_credit=0)
  with self.assertRaisesRegex(ValueError,'ATTEMPT_START'):R.attempt_contract(b,started,terminal,[])
 def test_no_parent_zero_inference_from_gone(self):self.assertFalse(R.owner_identity({'identity':[90369,'ARTIFICIAL']},None))
 def test_pid_reuse_rejected(self):
  with self.assertRaisesRegex(ValueError,'PID_REUSED'):R.owner_identity({'identity':[90369,'OLD']},(90369,'NEW'))
 def test_real_first_segment_wrong_scope_gold_rejected(self):
  b,_,q=self.fixture(1);job=q['jobs'][0];item=R.doc(R.pin(R.Path(job['directory'])/'COMPLETED.json'))['validated_group'];R.C.validated_job(q,job,item)
  other=self.fixture(2)[2];bad=copy.deepcopy(q);bad['gold']=other['gold']
  with self.assertRaisesRegex(ValueError,'EXACT_SEGMENT_JOB_SCOPE'):R.C.validated_job(bad,job,item)
 def test_real_first_segment_wrong_actual_case_count_rejected(self):
  _,_,q=self.fixture(1);job=copy.deepcopy(q['jobs'][0]);item=R.doc(R.pin(R.Path(job['directory'])/'COMPLETED.json'))['validated_group'];job['sample_count']+=1
  with self.assertRaisesRegex(ValueError,'EXACT_SEGMENT_JOB_SCOPE'):R.C.validated_job(q,job,item)
if __name__=='__main__':unittest.main()
