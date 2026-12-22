import unittest,json,pathlib,tempfile,copy,sys
from unittest.mock import patch
import run as D
from receipts import output_contract

def write(p,data):
 p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(data));return D.pin(p)
class Driver(unittest.TestCase):
 def test_frozen_disjoint_axis_and_existing_prefix(self):
  q=json.loads((D.H/'QUEUE.json').read_text());self.assertEqual([i for j in q['jobs'] for i in j['offsets']],list(range(128,252,8)));self.assertEqual(sum(j['expected_keys'] for j in q['jobs']),143000);self.assertEqual(sum(j['sample_count'] for j in q['jobs']),162)
  item=D.prefix_gate({'prefix_adoption':q['prefix_adoption']},q);self.assertEqual(D.doc(item['proof'])['keys'],150202)
 def test_original_supervisor_only_two_exact_boundary_changes(self):
  q=json.loads((D.H/'QUEUE.json').read_text());s=D.phase_supervisor(D.checked(q['supervisor']));self.assertTrue(callable(s.phase));self.assertEqual(s.HERE,D.H)
 def fixture(self,h):
  sp=json.loads((D.H/'segments/128_136/PLAN.json').read_text());owner=h/'segment';owner.mkdir();out=owner/'output';out.mkdir();wrapper=owner/'PLAN_REF.json'
  inv=sp['execution_invocation'];inv['target']=str(out);inv['plan_ref_file']=str(wrapper);inv['expected_segment_argv']=[inv['expected_segment_argv'][0],'-B','-u',str(D.V/'execution.py'),'segment',str(wrapper),str(out)];inv['expected_runtime_argv']=[inv['expected_runtime_argv'][0]]+inv['expected_segment_argv'][1:]
  ref=write(owner/'PLAN.json',sp);write(wrapper,ref);files=[]
  for i in sp['offsets']:
   for name in [f'part{i:03d}.jsonl.gz',f'ranks{i:03d}.json.gz']:
    p=out/name;p.write_bytes(b'ARTIFICIAL_METADATA_ONLY_NOT_REAL_GZIP');files.append(D.pin(p))
  readyref=write(out/'SEGMENT_READY.json',dict(native_pid=777,request=sp['request'],offsets=sp['offsets'],files=files))
  from runtime_binding import expected_runtime
  runtime,b=expected_runtime(inv['expected_segment_argv'],inv)
  write(out/'SEGMENT_EXECUTION.json',dict(segment_plan=ref,program=D.pin(D.V/'execution.py'),release=D.pin(D.V/'RELEASE.json'),argv=inv['expected_segment_argv'],launch_argv=inv['expected_segment_argv'],runtime_argv=runtime,runtime_identity=b['snapshot'],target=str(out),ready=readyref,pid=777))
  launch=write(h/'compute.launch.json',dict(pid=777,identity=[777,'ARTIFICIAL'],argv=inv['expected_segment_argv'],rss_cap=1<<30));exit=write(h/'compute.exit.json',dict(pid=777,identity=[777,'ARTIFICIAL'],source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None))
  return dict(directory=str(owner),plan=ref),launch,exit
 def test_generated_validation_preserves_native_plan_and_pair_owner(self):
  with tempfile.TemporaryDirectory() as tmp:
   job,l,e=self.fixture(pathlib.Path(tmp));ref,argv=D.make_validation(job,l,e);p=D.doc(ref);self.assertEqual(p['original_argv'],D.doc(job['plan'])['execution_invocation']['expected_segment_argv']);output_contract(p,D.doc(l),D.doc(e));self.assertEqual(len(p['pairs']),2);self.assertFalse(pathlib.Path(p['validation_invocation']['target']).exists())
 def test_ready_member_substitution_rejected_before_validation_plan(self):
  with tempfile.TemporaryDirectory() as tmp:
   job,l,e=self.fixture(pathlib.Path(tmp));owner=pathlib.Path(job['directory']);p=owner/'output/SEGMENT_READY.json';r=json.loads(p.read_text());r['files']=[];write(p,r)
   with self.assertRaisesRegex(ValueError,'EXACT_READY_PAIRS'):D.make_validation(job,l,e)
   self.assertFalse((owner/'VALIDATION_PLAN.json').exists())
if __name__=='__main__':unittest.main()
