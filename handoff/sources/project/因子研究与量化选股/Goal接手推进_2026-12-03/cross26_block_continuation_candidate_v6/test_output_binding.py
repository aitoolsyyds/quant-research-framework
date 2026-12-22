import copy,json,pathlib,tempfile,unittest
from unittest.mock import patch
import receipts as R

def write(p,data):
 p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(data));return R.pin(p)
class OutputBinding(unittest.TestCase):
 def setUp(self):
  self.runtime_patch=patch.object(R,'expected_runtime',side_effect=lambda argv,v:([argv[0]+'#runtime']+argv[1:],{'snapshot':{}}));self.runtime_patch.start();self.addCleanup(self.runtime_patch.stop)
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);h=pathlib.Path(self.tmp.name);self.h=h;out=h/'native_segment_output';out.mkdir()
  req=write(h/'req.json',{});gold=write(h/'gold.json',{});self.common=dict(scope={'year':'2011','bucket':0},request=req,gold=gold,offsets=[0])
  inv=dict(kind='DIRECT_CLI_SEGMENT',program=R.pin(R.SEGMENT_PROGRAM),release=R.pin(R.RELEASE),plan_ref_file=str(h/'spref.json'),target=str(out))
  inv['expected_segment_argv']=[R.PYTHON,'-B','-u',str(R.SEGMENT_PROGRAM),'segment',inv['plan_ref_file'],str(out)]
  sp=self.common|dict(execution_invocation=inv);spref=write(h/'sp.json',sp);write(h/'spref.json',spref)
  part=write(out/'part000.jsonl.gz',{'fixture':True});rank=write(out/'ranks000.json.gz',{'fixture':True});files=[part,rank]
  ready=write(out/'SEGMENT_READY.json',dict(files=files))
  side=write(out/'SEGMENT_EXECUTION.json',dict(segment_plan=spref,program=R.pin(R.SEGMENT_PROGRAM),release=R.pin(R.RELEASE),argv=inv['expected_segment_argv'],target=str(out),ready=ready,pid=789,launch_argv=inv['expected_segment_argv'],runtime_argv=[inv['expected_segment_argv'][0]+'#runtime']+inv['expected_segment_argv'][1:],runtime_identity={}))
  b=self.common|dict(schema='ROOT_SEGMENT_EXECUTION_BINDING_V1',segment_plan=spref,program=R.pin(R.SEGMENT_PROGRAM),release=R.pin(R.RELEASE),expected_segment_argv=inv['expected_segment_argv'],pair_directory=str(out))
  self.plan=self.common|dict(kind='NEW_NATIVE_SEGMENT',pair_directory=str(out),segment_ready=ready,segment_execution=side,segment_execution_binding=write(h/'binding.json',b),original_argv=inv['expected_segment_argv'],pairs={'0':files})
  self.launch=dict(pid=789,argv=inv['expected_segment_argv']);self.exit=dict(pid=789)
 def test_exact_segment_output_and_original_program(self):R.output_contract(self.plan,self.launch,self.exit)
 def test_wrong_pairdir_rejected(self):
  p=copy.deepcopy(self.plan);p['pair_directory']=str(self.h/'other')
  with self.assertRaisesRegex(ValueError,'SEGMENT_EXACT_PAIR_DIRECTORY'):R.output_contract(p,self.launch,self.exit)
 def test_ready_files_replaced_rejected(self):
  p=copy.deepcopy(self.plan);path=pathlib.Path(p['segment_ready']['path']);p['segment_ready']=write(path,{'files':[]})
  with self.assertRaisesRegex(ValueError,'SEGMENT_READY_EXACT_PAIRS'):R.output_contract(p,self.launch,self.exit)
 def test_segment_argv_target_replaced_rejected(self):
  launch=copy.deepcopy(self.launch);launch['argv'][-1]=str(self.h/'elsewhere')
  with self.assertRaisesRegex(ValueError,'ACTUAL_SEGMENT_COMPUTE_ARGV'):R.output_contract(self.plan,launch,self.exit)
 def test_other_scope_same_pairs_rejected(self):
  p=copy.deepcopy(self.plan);p['scope']['bucket']=1
  with self.assertRaisesRegex(ValueError,'SEGMENT_PLAN_SCOPE:scope'):R.output_contract(p,self.launch,self.exit)
 def test_wrong_ready_owner_rejected(self):
  p=copy.deepcopy(self.plan);p['segment_ready']=write(self.h/'foreign/SEGMENT_READY.json',R.doc(p['segment_ready']))
  with self.assertRaisesRegex(ValueError,'SEGMENT_READY_OWNER'):R.output_contract(p,self.launch,self.exit)
 def test_failed_original_output_hard_mapping(self):
  owner=R.GOAL/'cross26_2010_execution_v1/lane_0';scope={'year':'2010','bucket':35};out=owner/'outputs/bucket_35'
  p=dict(kind='FAILED_ORIGINAL_PREFIX',scope=scope,request={'path':'req'},launch={'path':'launch'},exit={'path':'exit'},pair_directory=str(out),original_failure_binding={'path':'failure'},owner_output_binding={'path':'binding'})
  f=dict(owner_dir=str(owner),task='cross26.35.2010');b={k:p[k] for k in ['scope','request','launch','exit','pair_directory']};b.update(schema='ROOT_ORIGINAL_OWNER_OUTPUT_BINDING_V1',owner_dir=str(owner),task=f['task'],original_failure_binding=p['original_failure_binding'])
  with patch.object(R,'doc',side_effect=lambda ref:f if ref==p['original_failure_binding'] else b):
   R.output_contract(p,{},{});p['pair_directory']=str(owner/'outputs/bucket_36')
   with self.assertRaisesRegex(ValueError,'FAILED_OWNER_EXACT_PAIR_DIRECTORY'):R.output_contract(p,{},{})
if __name__=='__main__':unittest.main()
