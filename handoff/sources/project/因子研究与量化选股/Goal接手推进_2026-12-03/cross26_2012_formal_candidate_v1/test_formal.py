import copy,unittest
import formal as R
class Native2012Formal(unittest.TestCase):
 def fixture(self):
  job=R.A.job(R.SCOPE);scope={'year':'2012','bucket':0};states={'HELD':job['keys']};keys=[['2012-01-03',i,'source','raw']for i in range(7)];root=dict(status=R.F.ROOT_STATUS,scope=scope,keys=job['keys'],states=states,prespecified_state_samples=7,finite_arithmetic_sample_cases=0,accepted_usable_factor_definitions=0,all_keys_independent_arithmetic=False,full_reference_pool_confirmed=False,efficacy_authorized=False);q=dict(scope=R.SCOPE,validated_prefix_groups=[],original_failed_prefix_reused=False,sample_count=7,keys=job['keys'],input_provenance_kind='ORIGINAL_NATIVE_YEAR_INPUT',same_year_hardlink_reuse=False,input_source_binding=R.pin(R.PLAN_ADAPTER/'INPUT_SOURCE_BINDING.json'));gold=dict(values=[{'key':k}for k in keys],sample_count=7);samples=dict(samples=[{'key':k}for k in keys],sample_count=7);full=dict(scope=scope,independent_samples=7,full_keys=job['keys'],states=states,status='passed',complete=True,differences=0);return [job,root,{'scope':scope},gold,samples,q,{'scope':scope,'expected_keys':job['keys']},full,{'keys':job['keys'],'states':states,'sources':26}]
 def test_2012_domain_and_actual_count_not312(self):self.assertEqual(R.scope_contract(*self.fixture()),7)
 def test_2011_cannot_adopt_as2012(self):
  a=self.fixture();a[0]['year']='2011'
  with self.assertRaisesRegex(ValueError,'ORIGINAL63_TASK_ONLY'):R.scope_contract(*a)
 def test_fake_reuse_rejected(self):
  a=self.fixture();a[5]['year_input_reuse']={}
  with self.assertRaisesRegex(ValueError,'NATIVE_INPUT_PROVENANCE'):R.scope_contract(*a)
 def test_wrong_keys_rejected(self):
  a=self.fixture();a[1]['keys']+=1
  with self.assertRaisesRegex(ValueError,'PLANNED_KEYS'):R.scope_contract(*a)
 def test_wrong_gold_cases_rejected(self):
  a=self.fixture();a[1]['prespecified_state_samples']=312
  with self.assertRaisesRegex(ValueError,'GOLD_SAMPLE'):R.scope_contract(*a)
 def test_original_generic_contracts_and_axis_shared(self):
  self.assertIs(R.native_contract,R.F.native_contract);self.assertIs(R.member_contract,R.F.member_contract);self.assertIs(R.changes,R.F.changes);self.assertEqual(R.AXIS,'OTHER39_cross26_formal_state_axis_current')
 def test_source_native_wrong_pid_or_argv_rejected(self):
  e=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=47932,identity=[47932,'ARTIFICIAL'],peak_sampled_rss=1);l=dict(pid=47932,identity=e['identity'],argv=['ARTIFICIAL'],rss_cap=1<<30);R.source_native_contract(e,l,['ARTIFICIAL'],47932)
  for bad_pid,bad_argv in [(47933,['ARTIFICIAL']),(47932,['WRONG'])]:
   with self.assertRaisesRegex(ValueError,'NATIVE_PHASE'):R.source_native_contract(e,l,bad_argv,bad_pid)
 def test_no_fullscope_binding_no_eligible_post(self):
  p=R.plan();self.assertEqual(p['eligible'],[]);self.assertTrue(p['waiting_root_binding']);self.assertFalse(p['official_write'])
 def test_only_scope_task_not_expected_task(self):
  with self.assertRaisesRegex(ValueError,'FORMAL_ONLY'):R.formal_job(R.EXPECTED_TASK)
 def test_original_in_memory_replay_index_unchanged(self):
  a=self.fixture();rec=dict(task=R.SCOPE,root_document=a[1],prespecified_cases=7,evidence={'path':'ARTIFICIAL_ROOT','bytes':1,'sha256':'fixture'});before={'raw':{R.L.PROGRESS:b'{}',R.L.EVENTS:b'',R.L.INDEX:b'UNCHANGED'}};added,after=R.changes(None,before,[rec]);self.assertEqual(added,[R.SCOPE]);self.assertEqual(after[R.L.INDEX],before['raw'][R.L.INDEX]);self.assertEqual(R.changes(None,{'raw':after},[rec]),([],{}))
 def test_actual_four_source_native_metadata_and_wrong_argv(self):
  for phase,pid,owner,task in [('prepare',47932,R.INPUT,'cross26.2012.bucket00.input'),('input_qa',68730,R.INPUT,'cross26.2012.bucket00.input'),('expected',93061,R.PREP,R.EXPECTED_TASK),('promotion',93172,R.PREP,R.EXPECTED_TASK)]:
   d=owner/'native'/task;e=R.doc(R.pin(d/(phase+'.exit.json')));l=R.doc(R.pin(d/(phase+'.launch.json')));argv=l['argv'];R.source_native_contract(e,l,argv,pid)
   with self.assertRaisesRegex(ValueError,'NATIVE_PHASE'):R.source_native_contract(e,l,argv+['WRONG_SUFFIX'],pid)
if __name__=='__main__':unittest.main()
