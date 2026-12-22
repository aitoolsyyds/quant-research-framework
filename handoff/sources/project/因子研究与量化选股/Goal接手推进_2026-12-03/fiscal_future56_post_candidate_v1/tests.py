"""Synthetic new record through original transaction planner; zero formal writes."""
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import unittest,json,sqlite3,tempfile,os,time,resource
import post as P
class Cases(unittest.TestCase):
 def test_original_changes_positive_once_replay_old31_and_other_axes_unchanged(self):
  # Read real baseline control files only; synthetic new pair never receives production PASS.
  context,before=P.T.lc.load();self.assertEqual(len(before['index']['pairs']),31);old=deepcopy(before['index']['pairs']);issues=P.doc(P.G/'fiscal201606_201607_orphan_readback_v1/ROOT_POST_PLAN.json')['exceptions'];self.assertEqual(len(issues),59)
  key='fiscal162.201608.201609';self.assertNotIn(key,old);record=dict(task_id=key,identity='SYNTHETIC_NOT_NATIVE',sqlite_result_identity='SYNTHETIC_NOT_NATIVE',months={'201608':dict(keys=100),'201609':dict(keys=200)},structure_keys=300,prespecified_numeric_cases=5832,all_keys_independent_arithmetic=False,effects=False)
  changes=P.N['changes_for'](old[P.T.TASK]);state=deepcopy(before);added,after=changes(P.T.v1.evidence.CTL,state,[record]);self.assertEqual(added,[key]);P.compare(before,after,added,[record]);self.assertEqual(before['index']['pairs'],old)
  self.assertEqual(json.loads(after[P.L.INDEX])['pairs'],old|{key:record});state['raw']=after;state['index']=json.loads(after[P.L.INDEX]);state['progress']=json.loads(after[P.L.PROGRESS]);state['official']|={'201608':100,'201609':200};self.assertEqual(changes(P.T.v1.evidence.CTL,state,[record]),([],{}));self.assertEqual(P.doc(P.G/'fiscal201606_201607_orphan_readback_v1/ROOT_POST_PLAN.json')['exceptions'],issues)
  bad=deepcopy(after);progress=json.loads(bad[P.L.PROGRESS]);progress['FIXTURE_UNRELATED_AXIS_CHANGED']=True;bad[P.L.PROGRESS]=json.dumps(progress).encode()
  with self.assertRaises(AssertionError):P.compare(before,bad,added,[record])
 def test_selected_only_passed_not_already_official(self):
  b={'selected56':dict(a='i',b='j',c='k')};rows={'a':dict(state='passed'),'b':dict(state='running'),'c':dict(state='passed')};self.assertEqual(P.eligible(b,rows,{'c':{}}),['a'])
 def test_small_state_rejects_wrong_identity_and_owner(self):
  with tempfile.TemporaryDirectory()as d:
   db=Path(d)/'s.sqlite';con=sqlite3.connect(db);con.execute('create table tasks(id text,identity text,state text)');con.execute("insert into tasks values('a','identity','passed')");con.commit();con.close();b=dict(database=str(db),selected56={'a':'identity'},pid=54806,identity=[54806,'real'])
   with patch.object(P,'process_identity',return_value=(54806,'real')):self.assertEqual(P.small_state(b)[0]['a']['state'],'passed')
   with patch.object(P,'process_identity',return_value=(54806,'wrong')):
    with self.assertRaises(AssertionError):P.small_state(b)
   with patch.object(P,'process_identity',return_value=None):self.assertIsNone(P.small_state(b)[1])
   b['selected56']['a']='wrong'
   with self.assertRaises(AssertionError):P.small_state(b)
 def test_actual_binding_config_and_runtime_owner(self):
  b=P.binding();rows,owner=P.small_state(b);self.assertEqual(len(b['selected56']),56);self.assertEqual(owner,tuple(b['identity']));self.assertTrue(all(k not in[P.T.TASK,'fiscal162.201204.201205']for k in b['selected56']))
 def test_wrong_source_pin_rejected(self):
  b=P.binding();bad=deepcopy(b);bad['pins'][0]['sha256']='0'*64
  with patch.object(P,'doc',return_value=bad):
   with self.assertRaises(AssertionError):P.binding()
 def test_prior_source_failure_is_fatal_not_exception_projection(self):
  b={'selected56':{'x':'id'}};rows={'x':dict(state='passed')};ctx=dict(base={});official=dict(index=dict(pairs={}))
  with patch.object(P,'binding',return_value=b),patch.object(P,'small_state',return_value=(rows,None)),patch.object(P.T.lc,'load',return_value=(ctx,official)),patch.dict(P.N,{'verify_recovery':lambda base:{}}),patch.object(P.T,'verify_prior',side_effect=ValueError('PRIOR_SOURCE_DRIFT')):
   with self.assertRaisesRegex(ValueError,'PRIOR_SOURCE_DRIFT'):P.collect(['x'])
if __name__=='__main__':
 start=time.time();result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));report=dict(status='SYNTHETIC_NEW_PAIR_ORIGINAL_IN_MEMORY_PLANNER_AND_REAL_FRONTDOOR_TESTS',pid=os.getpid(),tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),seconds=time.time()-start,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,actual_new_pair_pass=False,real_prior31_payload_reverified=False,formal_writes=0)
 with(P.H/'TEST_RESULT.json').open('x')as f:json.dump(report,f,indent=2)
 raise SystemExit(not result.wasSuccessful())
