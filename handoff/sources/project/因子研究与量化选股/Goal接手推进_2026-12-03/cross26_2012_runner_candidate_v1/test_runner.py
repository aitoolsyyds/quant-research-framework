import unittest,json,copy
import runner as R
import handoff as F
class Thin2012(unittest.TestCase):
 def selection(self):
  q=R.doc(R.pin(R.PLAN/'QUEUE.json'));s=dict(candidate_release=R.pin(R.H/'RELEASE.json'),scope=R.A.SCOPE,scope_queue=R.pin(R.PLAN/'QUEUE.json'),allowed_segments=[q['jobs'][0]['id']]);return s,q
 def test_original_objects_and_private_globals(self):
  self.assertIs(R.run_segments.__code__,R.C.run_segments.__code__);self.assertIs(R.run_segments.__globals__['original'].job,R.A.job);self.assertEqual(R.run_segments.__globals__['H'],R.H);self.assertNotEqual(R.C.run_segments.__globals__['H'],R.H)
  for n in ['make_validation','validated_job','segment_invocation','full_collect_plan']:self.assertIs(getattr(R,n),getattr(R.C,n))
 def test_first_selection_actual_native_cube_metadata(self):R.selection_contract(*self.selection())
 def test_wrong_year_or_queue_rejected(self):
  s,q=self.selection();s['scope']='cross26.00.2011'
  with self.assertRaisesRegex(ValueError,'2012_ONLY'):R.selection_contract(s,q)
 def test_fake_reuse_rejected(self):
  s,q=self.selection();q['year_input_reuse']=True
  with self.assertRaisesRegex(ValueError,'NATIVE_INPUT'):R.selection_contract(s,q)
 def test_noncontiguous_segment_rejected(self):
  s,q=self.selection();s['allowed_segments']=[q['jobs'][1]['id']]
  with self.assertRaisesRegex(ValueError,'CONTIGUOUS'):R.selection_contract(s,q)
 def fullfixture(self):
  s,q=self.selection();s['allowed_segments']=[j['id']for j in q['jobs']];ref={'path':'ARTIFICIAL_SELECTION','bytes':1,'sha256':'fixture'};b=dict(candidate_release=R.pin(R.H/'RELEASE.json'),scope=R.A.SCOPE,scope_queue=s['scope_queue'],selection=ref,owner={'pid':777,'identity':[777,'ARTIFICIAL']});started=dict(candidate_release=b['candidate_release'],scope=b['scope'],scope_queue=b['scope_queue'],selection=ref,pid=777,identity=b['owner']['identity']);groups=[{'ARTIFICIAL':i}for i in range(16)];terminal=dict(scope=R.A.SCOPE,validated_groups=groups,whole_scope_collected=False,monolithic_compute_success_claimed=False);return b,started,s,q,terminal,groups
 def test_full_handoff_only_exact_whole_selection(self):F.full_selection(*self.fullfixture())
 def test_partial_selection_cannot_full_handoff(self):
  a=list(self.fullfixture());a[2]['allowed_segments']=a[2]['allowed_segments'][:1]
  with self.assertRaisesRegex(ValueError,'FULL16'):F.full_selection(*a)
 def test_owner_identity_mismatch_rejected(self):
  a=list(self.fullfixture());a[1]['identity']=[777,'DIFFERENT']
  with self.assertRaisesRegex(ValueError,'IDENTITY'):F.full_selection(*a)
if __name__=='__main__':unittest.main()
