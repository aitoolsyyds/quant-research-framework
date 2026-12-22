import copy,json,pathlib,tempfile,unittest
from unittest.mock import patch
import formal as F
class ScopedContract(unittest.TestCase):
 def fixture(self):
  job=copy.deepcopy(next(j for j in F.preparation.original.jobs()if j['bucket']==37));scope={'year':'2011','bucket':37};states={'HELD':job['keys']};keys=[['2011-01-03',101+i,'s','raw']for i in range(7)]
  root=dict(status=F.ROOT_STATUS,scope=scope,keys=job['keys'],states=states,prespecified_state_samples=7,finite_arithmetic_sample_cases=0,accepted_usable_factor_definitions=0,all_keys_independent_arithmetic=False,full_reference_pool_confirmed=False,efficacy_authorized=False)
  request={'scope':scope};gold=dict(values=[{'key':k}for k in keys],sample_count=7);samples=dict(samples=[{'key':k}for k in keys],sample_count=7);queue=dict(scope=job['scope'],validated_prefix_groups=[],original_failed_prefix_reused=False,sample_count=7,keys=job['keys']);plan=dict(scope=scope,expected_keys=job['keys']);full=dict(scope=scope,independent_samples=7,full_keys=job['keys'],states=states,status='passed',complete=True,differences=0);ready=dict(keys=job['keys'],states=states,sources=26)
  return [job,root,request,gold,samples,queue,plan,full,ready]
 def test_bucket37_actual7_not312(self):self.assertEqual(F.scope_contract(*self.fixture()),7)
 def test_wrong_scope_rejects(self):
  a=self.fixture();a[1]=copy.deepcopy(a[1]);a[1]['scope']['bucket']=38
  with self.assertRaisesRegex(ValueError,'EXACT_SCOPE'):F.scope_contract(*a)
 def test_wrong_keys_rejects(self):
  a=self.fixture();a[-1]['keys']+=1
  with self.assertRaisesRegex(ValueError,'PLANNED_KEYS'):F.scope_contract(*a)
 def test_hardcoded312_rejects_actual7(self):
  a=self.fixture();a[1]['prespecified_state_samples']=312
  with self.assertRaisesRegex(ValueError,'SAMPLE_COUNT_NOT312'):F.scope_contract(*a)
 def test_other_coordinates_same_count_rejects(self):
  a=self.fixture();a[4]=copy.deepcopy(a[4]);a[4]['samples'][0]['key'][1]=999999
  with self.assertRaisesRegex(ValueError,'PRESPEC_GOLD_COORDINATES'):F.scope_contract(*a)
 def test_failed_prefix_in_fresh_scope_rejects(self):
  a=self.fixture();a[5]['original_failed_prefix_reused']=True
  with self.assertRaisesRegex(ValueError,'NO_FAILED_PREFIX'):F.scope_contract(*a)
 def test_no_usable_factor_claim(self):
  a=self.fixture();a[1]['accepted_usable_factor_definitions']=1
  with self.assertRaisesRegex(ValueError,'STATE_ONLY'):F.scope_contract(*a)
 def test_original_changes_variable_sample_and_idempotence(self):
  a=self.fixture();record=dict(task=a[0]['scope'],root_document=a[1],evidence={'path':'ARTIFICIAL_ROOT','bytes':1,'sha256':'fixture'},prespecified_cases=7);before={'raw':{F.L.PROGRESS:b'{}',F.L.EVENTS:b'',F.L.INDEX:b'UNCHANGED'}};added,after=F.changes(None,before,[record]);self.assertEqual(added,[record['task']]);self.assertEqual(json.loads(after[F.L.EVENTS])['samples'],7);self.assertEqual(after[F.L.INDEX],before['raw'][F.L.INDEX]);self.assertEqual(F.changes(None,{'raw':after},[record]),([],{}))
 def test_reuse_exact_original_changes_and_transaction(self):self.assertIs(F.changes.__code__,F.base.changes.__code__)
class ActualEntryContract(unittest.TestCase):
 def write(self,p,r):p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(r));return F.pin(p)
 def fixture(self,h):
  target=h/'collect';target.mkdir();wrapper=h/'PLAN_REF.json';pref=self.write(h/'PLAN.json',{'ARTIFICIAL':True});self.write(wrapper,pref);full=self.write(target/'FULL_CHECK.json',{'ARTIFICIAL':True});collection=dict(metadata_merge_pid=777,full_check=full)
  cref=self.write(target/'COMPOSITE_COLLECTION.json',collection);argv=[str(F.G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(F.V/'execution.py'),'collect',str(wrapper),str(target)]
  l=dict(pid=777,identity=[777,'ARTIFICIAL_NOT_REAL_NATIVE'],argv=argv,rss_cap=1<<30);e=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=777,identity=l['identity'],peak_sampled_rss=1)
  binding=dict(collect_plan=pref,collect_launch=self.write(h/'launch.json',l),collect_exit=self.write(h/'exit.json',e),collect_plan_ref_file=str(wrapper),collect_target=str(target),collection=cref,code_release=F.pin(F.V/'RELEASE.json'))
  return binding,collection,l,e
 def test_exact_fixture_native_contract(self):
  with tempfile.TemporaryDirectory()as tmp:
   b,c,l,e=self.fixture(pathlib.Path(tmp));self.assertEqual(F.native_contract(b,c)[1],pathlib.Path(b['collect_target']))
 def test_wrong_argv_samepid_rejected(self):
  with tempfile.TemporaryDirectory()as tmp:
   h=pathlib.Path(tmp);b,c,l,e=self.fixture(h);l['argv'][3]='/wrong/program.py';b['collect_launch']=self.write(h/'launch.json',l)
   with self.assertRaisesRegex(ValueError,'NATIVE_ENTRY'):F.native_contract(b,c)
 def test_wrong_identity_rejected(self):
  with tempfile.TemporaryDirectory()as tmp:
   h=pathlib.Path(tmp);b,c,l,e=self.fixture(h);e['identity']=[777,'DIFFERENT'];b['collect_exit']=self.write(h/'exit.json',e)
   with self.assertRaisesRegex(ValueError,'WAIT_IDENTITY'):F.native_contract(b,c)
 def test_wrong_code_release_rejected(self):
  with tempfile.TemporaryDirectory()as tmp:
   h=pathlib.Path(tmp);b,c,l,e=self.fixture(h);b['code_release']=dict(b['code_release'],sha256='wrong')
   with self.assertRaisesRegex(ValueError,'CODE_RELEASE'):F.native_contract(b,c)
class MemberContract(unittest.TestCase):
 def fixture(self):
  a=dict(path='/ARTIFICIAL/source/part000.jsonl.gz',bytes=1,sha256='same');b=dict(a,path='/ARTIFICIAL/target/pairs/part000.jsonl.gz');return {'source_member_mapping':[{'original':a,'merged':b}]},[{'pairs':[a]}],{'files':[b]},pathlib.Path('/ARTIFICIAL/target')
 def test_complete_member_mapping(self):
  with patch.object(F,'checked',return_value=None):F.member_contract(*self.fixture())
 def test_missing_member_map_rejected(self):
  a=list(self.fixture());a[0]['source_member_mapping']=[]
  with self.assertRaisesRegex(ValueError,'MEMBER_COUNT'):F.member_contract(*a)
 def test_samecount_wrong_source_rejected(self):
  a=list(self.fixture());a[0]['source_member_mapping'][0]['original']=dict(a[0]['source_member_mapping'][0]['original'],path='/FOREIGN/part000.jsonl.gz')
  with self.assertRaisesRegex(ValueError,'ORIGINAL_TO_MERGED'):F.member_contract(*a)
if __name__=='__main__':unittest.main()
