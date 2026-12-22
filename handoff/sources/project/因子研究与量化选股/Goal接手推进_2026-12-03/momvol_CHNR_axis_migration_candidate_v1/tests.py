import unittest,json,copy
import post as p
class Cases(unittest.TestCase):
 @classmethod
 def setUpClass(cls):cls.r=p.collect();cls.before=p.S.snapshot(p.S.CTL)
 def test_real_once_replay_old_event_and_nontarget_bytes(self):
  added,a=p.changes(p.S.CTL,self.before,[self.r]);self.assertEqual(added,[p.TASK]);self.assertEqual(p.changes(p.S.CTL,{'raw':a},[self.r]),([],{}));self.assertTrue(a[p.L.EVENTS].startswith(self.before['raw'][p.L.EVENTS]));self.assertEqual(a[p.L.INDEX],self.before['raw'][p.L.INDEX]);b=json.loads(self.before['raw'][p.L.PROGRESS]);n=json.loads(a[p.L.PROGRESS]);old=b.pop(p.AXIS);new=n.pop(p.AXIS);self.assertEqual(p.L.wire(b),p.L.wire(n));self.assertEqual(new['prior_axis_version_preserved']['metric'],old);self.assertEqual(new['accepted_keys'],489869);self.assertEqual(new['accepted_usable_factor_definitions'],0);self.assertFalse(new['qualification_globally_deployed']);self.assertFalse(new['strict_historical_PIT'])
 def test_record_wrong_scope_global_deploy_or_version_rejected(self):
  for change in [dict(keys=489677),dict(global_qualification_deployed=True),dict(axis_version='wrong'),dict(qualification_scope='GLOBAL'),dict(states={'FINITE':489869})]:
   with self.assertRaises(ValueError):p.changes(p.S.CTL,self.before,[self.r|change])
 def test_old_metric_drift_or_duplicate_old_event_rejected(self):
  raw=self.before['raw'];q=json.loads(raw[p.L.PROGRESS]);q[p.AXIS]['accepted_keys']=123
  with self.assertRaises(ValueError):p.changes(p.S.CTL,{'raw':raw|{p.L.PROGRESS:p.L.wire(q)}},[self.r])
  events=[json.loads(x)for x in raw[p.L.EVENTS].splitlines()];e=next(x for x in events if x.get('event')==p.O.EVENT)
  with self.assertRaises(ValueError):p.changes(p.S.CTL,{'raw':raw|{p.L.EVENTS:raw[p.L.EVENTS]+(json.dumps(e)+'\n').encode()}},[self.r])
 def test_replay_changed_evidence_rejected(self):
  _,a=p.changes(p.S.CTL,self.before,[self.r]);r=self.r|{'evidence':self.r['evidence']|{'sha256':'0'*64}}
  with self.assertRaises(ValueError):p.changes(p.S.CTL,{'raw':a},[r])
if __name__=='__main__':
 r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));(p.H/'TEST_RESULT.json').write_text(json.dumps(dict(tests=r.testsRun,errors=len(r.errors),failures=len(r.failures),official_write=False),indent=2));raise SystemExit(not r.wasSuccessful())
