import copy,unittest,tempfile,pathlib,fcntl
import run as R
class Entry(unittest.TestCase):
 def fixture(self,bucket=2):
  job=R.C.original.job(f'cross26.{bucket:02d}.2011');selref={'path':'ARTIFICIAL_SELECTION','bytes':1,'sha256':'fixture'};qref={'path':f'/ARTIFICIAL/{bucket}/QUEUE.json','bytes':1,'sha256':'fixture'};selection=dict(candidate_release=R.pin(R.CROOT/'RELEASE.json'),scope=job['scope'],scope_queue=qref,allowed_segments=['000_008'])
  q=dict(scope=job['scope'],request={'path':str(R.Path(job['owner'])/'REQUEST.json')},gold={'path':str(R.Path(job['owner'])/'GOLD_READY.json')},keys=job['keys'],sample_count=7,jobs=[dict(id='000_008',expected_keys=job['keys'],sample_count=7)],validated_prefix_groups=[],original_failed_prefix_reused=False)
  registry=dict(schema='ROOT_UNIQUE_CROSS2011_SCOPE_DISPATCH_V1',candidate_release=R.pin(R.H/'RELEASE.json'),max_new_lanes=2,entries=[dict(scope=job['scope'],slot=0,source_owner=job['owner'],scope_queue=qref,selection=selref)])
  return registry,selref,selection,q
 def test_valid_exact_selection_and_original_objects(self):
  self.assertEqual(R.selection_contract(*self.fixture())[1]['bucket'],2);self.assertIs(R.run_segments.__code__,R.C.run_segments.__code__);self.assertIs(R.supervisor_factory.__code__,R.C.supervisor_factory.__code__)
 def test_exclude_active_bucket01(self):
  with self.assertRaisesRegex(ValueError,'EXCLUDE_ACTIVE'):R.selection_contract(*self.fixture(1))
 def test_wrong_selection_pin(self):
  a=list(self.fixture());a[1]=dict(a[1],sha256='wrong')
  with self.assertRaisesRegex(ValueError,'SELECTED_PLAN_PIN'):R.selection_contract(*a)
 def test_duplicate_scope_or_slot(self):
  a=list(self.fixture());a[0]['entries'].append(copy.deepcopy(a[0]['entries'][0]))
  with self.assertRaisesRegex(ValueError,'UNIQUE_SCOPE'):R.selection_contract(*a)
 def test_wrong_queue_scope(self):
  a=list(self.fixture());a[3]['scope']='cross26.03.2011'
  with self.assertRaisesRegex(ValueError,'QUEUE_SCOPE'):R.selection_contract(*a)
 def test_prefix_or_shared_owner_rejected(self):
  a=list(self.fixture());a[3]['original_failed_prefix_reused']=True
  with self.assertRaisesRegex(ValueError,'NO_PREFIX'):R.selection_contract(*a)
 def test_scope_lease_refuses_second_holder(self):
  with tempfile.TemporaryDirectory()as tmp:
   path=pathlib.Path(tmp)/'scope.lock'
   with R.lease(path):
    with self.assertRaises(BlockingIOError):
     with R.lease(path):pass
if __name__=='__main__':unittest.main()
