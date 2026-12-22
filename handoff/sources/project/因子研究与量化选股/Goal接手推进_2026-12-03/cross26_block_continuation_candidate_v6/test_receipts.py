import copy,json,pathlib,tempfile,unittest
import receipts as R
from unittest.mock import patch

def write(p,data):
 p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(data));return R.pin(p)

class ReceiptBinding(unittest.TestCase):
 def setUp(self):
  self.runtime_patch=patch.object(R,'expected_runtime',side_effect=lambda argv,v:([argv[0]+'#runtime']+argv[1:],{'snapshot':{}}));self.runtime_patch.start();self.addCleanup(self.runtime_patch.stop)
  self.output_patch=patch.object(R,'output_contract',return_value=None);self.output_patch.start();self.addCleanup(self.output_patch.stop)
  self.tmp=tempfile.TemporaryDirectory();self.h=pathlib.Path(self.tmp.name);h=self.h;owner=h/'original';task='cross26.00.2011';native=owner/'native'/task
  self.argv=[R.PYTHON,'-B','-u',str(owner/'recover.py'),'compute',task]
  self.launch={'pid':321,'identity':[321,'native-start'],'argv':self.argv,'rss_cap':1<<30}
  self.exit={'pid':321,'identity':[321,'native-start'],'native_exit':-15,'reason':'RESOURCE_OR_TIME_LIMIT','source':'OWN_SUBPROCESS_WAIT'}
  lp=write(native/'compute.launch.json',self.launch);ep=write(native/'compute.exit.json',self.exit);req=write(h/'request.json',{'scope':'artificial_fixture'})
  self.plan={'scope':{'year':'2011','bucket':0},'request':req,'gold':write(h/'gold.json',{}),'kind':'FAILED_ORIGINAL_PREFIX','launch':lp,'exit':ep,'owner_failure':ep,'original_argv':self.argv,'offsets':[0]}
  binding=dict(schema='ROOT_ORIGINAL_FAILURE_BINDING_V1',owner_dir=str(owner),task=task,scope=self.plan['scope'],request=req,launch=lp,exit=ep,owner_failure=ep,original_argv=self.argv,pid=321,identity=self.launch['identity'],failure_document=self.exit)
  self.plan['original_failure_binding']=write(h/'binding.json',binding)
  self.plan['owner_output_binding']=write(h/'output_binding.json',{})
  v=dict(kind='DIRECT_CLI',program=R.pin(R.PROGRAM),release=R.pin(R.RELEASE),plan_ref_file=str(h/'plan_ref.json'),target=str(h/'result'))
  v['expected_validation_argv']=[R.PYTHON,'-B','-u',str(R.PROGRAM),v['plan_ref_file'],v['target']];self.plan['validation_invocation']=v
  ref=write(h/'plan.json',self.plan);write(h/'plan_ref.json',ref)
  self.proof={k:self.plan[k] for k in ['kind','scope','request','gold','launch','exit','offsets','original_failure_binding','owner_output_binding']}
  self.proof.update(validation_plan=ref,validation_program=v['program'],validation_release=v['release'],validation_argv=v['expected_validation_argv'],validation_pid=444,validation_launch_argv=v['expected_validation_argv'],validation_runtime_argv=[v['expected_validation_argv'][0]+'#runtime']+v['expected_validation_argv'][1:],validation_runtime_identity={})
  self.item={'validation_plan':ref,'expected_validation_argv':v['expected_validation_argv'],'proof':{'path':str(h/'result/PAIR_VALIDATION.json')}}
  self.check_launch={'pid':444,'identity':[444,'check-start'],'argv':v['expected_validation_argv'],'rss_cap':1<<30}
  self.check_exit={'pid':444,'identity':[444,'check-start'],'source':'OWN_SUBPROCESS_WAIT','native_exit':0,'reason':None}
 def tearDown(self):self.tmp.cleanup()
 def test_valid_direct_cli_and_failed_owner_link(self):
  self.assertEqual(R.collect_receipt(self.item,self.proof,self.check_exit,self.check_launch),self.plan)
 def test_wrong_check_argv_rejected(self):
  l=copy.deepcopy(self.check_launch);l['argv']=['python3','unrelated.py']
  with self.assertRaisesRegex(ValueError,'ACTUAL_CHECK_ARGV'):R.collect_receipt(self.item,self.proof,self.check_exit,l)
 def test_wrong_plan_rejected(self):
  p=copy.deepcopy(self.proof);p['validation_plan']=dict(p['validation_plan'],sha256='bad')
  with self.assertRaisesRegex(ValueError,'ACTUAL_CHECK_PLAN'):R.collect_receipt(self.item,p,self.check_exit,self.check_launch)
 def test_wrong_program_rejected(self):
  p=copy.deepcopy(self.proof);p['validation_program']=dict(p['validation_program'],sha256='bad')
  with self.assertRaisesRegex(ValueError,'PROGRAM_RELEASE'):R.collect_receipt(self.item,p,self.check_exit,self.check_launch)
 def test_wrong_release_rejected(self):
  p=copy.deepcopy(self.proof);p['validation_release']=dict(p['validation_release'],sha256='bad')
  with self.assertRaisesRegex(ValueError,'PROGRAM_RELEASE'):R.collect_receipt(self.item,p,self.check_exit,self.check_launch)
 def test_wrong_failed_owner_rejected(self):
  plan=copy.deepcopy(self.plan);b=R.doc(plan['original_failure_binding']);b['owner_dir']=str(self.h/'different_owner');plan['original_failure_binding']=write(self.h/'badbinding.json',b)
  with self.assertRaisesRegex(ValueError,'FAILURE_NATIVE_OWNER_TASK'):R.failure_contract(plan,self.launch,self.exit)
 def test_wrong_failed_task_rejected(self):
  plan=copy.deepcopy(self.plan);b=R.doc(plan['original_failure_binding']);b['task']='cross26.99.2011';plan['original_failure_binding']=write(self.h/'badtaskbinding.json',b)
  with self.assertRaisesRegex(ValueError,'FAILURE_NATIVE_OWNER_TASK'):R.failure_contract(plan,self.launch,self.exit)
 def test_original_failure_cannot_become_exit_zero(self):
  e=dict(self.exit,native_exit=0)
  with self.assertRaisesRegex(ValueError,'FAILURE_ACTUAL_NATIVE_IDENTITY'):R.failure_contract(self.plan,self.launch,e)
 def test_wrong_phase_proof_rejected(self):
  p=copy.deepcopy(self.proof);p['offsets']=[8]
  with self.assertRaisesRegex(ValueError,'PROOF_MATCHES_FROZEN_PLAN:offsets'):R.collect_receipt(self.item,p,self.check_exit,self.check_launch)
if __name__=='__main__':unittest.main()
