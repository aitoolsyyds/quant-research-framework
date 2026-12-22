"""Offline V3.1 policy tests. No returns or live data."""
import unittest
from research_v31 import MOM,GP,NATR,ROC,after_sessions,grade,warning,research_scopes,usable,registry

CAL=[f'2025-11-{d}T21:00:00+00:00' for d in (24,25,26)]+['2025-11-28T18:00:00+00:00']+[
    f'2025-12-{d:02}T21:00:00+00:00' for d in (1,2,3,4,5,8,9,10,11)]
OPTS=dict(cutoff='2025-11-28T18:00:01+00:00',verified=True,public_day='2025-11-25',
          calibrated=True,frozen=True,delay=2,closes=CAL)


def scenario(**kw):
    return grade(**(OPTS|kw))


class Policy(unittest.TestCase):
    def test_real(self):
        self.assertEqual(scenario(actual=CAL[3]),'A')
        self.assertEqual(scenario(actual=CAL[4]),'C')
        self.assertEqual(scenario(actual=CAL[3],public_time=CAL[4]),'C')
        self.assertEqual(scenario(actual=CAL[3],error=True),'D')
        self.assertEqual(scenario(actual=CAL[3],verified=False),'C')
    def test_delays(self):
        self.assertEqual(scenario(),'B')
        self.assertEqual(scenario(delay=5),'C')
        for d,i in [(2,3),(5,6),(10,11)]:
            self.assertEqual(after_sessions('2025-11-25',CAL,d),CAL[i])
        self.assertEqual(after_sessions('2025-11-28',CAL,10),None)
        self.assertEqual(scenario(public_day=None,public_time='2025-11-26T01:00:00+00:00'),'B')
        self.assertEqual(scenario(cutoff='2025-11-28T17:59:59+00:00'),'C')
    def test_missing(self):
        for k in ('calibrated','frozen','verified'):
            self.assertEqual(scenario(**{k:False}),'C')
        self.assertEqual(scenario(public_day=None),'C')
        with self.assertRaises(ValueError):scenario(delay=1)
        with self.assertRaises(ValueError):scenario(actual='2025-11-27')
        with self.assertRaises(ValueError):scenario(closes=CAL[::-1])
    def test_channels(self):
        for g in [[],['D'],['A','C'],['A',None],['HELD_CLOCK']]:
            self.assertFalse(usable(g,current=False))
        self.assertTrue(usable(['A','B'],current=False))
        self.assertFalse(usable(['A','B'],current=True))
    def test_independent(self):
        rows={'a':{MOM:'A',GP:'B',ROC:'A'},'b':{MOM:'A',GP:'C'},'c':{GP:'A',ROC:'D'}}
        current=research_scopes(rows,current=True)
        self.assertEqual(current,{MOM:{'a','b'},GP:{'c'},ROC:{'a'},'long_common':set()})
        self.assertEqual(research_scopes(rows,current=False)['long_common'],{'a'})
        rows['a'][NATR]='D'
        self.assertEqual(current,research_scopes(rows,current=True))
    def test_warnings(self):
        for k,n in [(MOM,90),(GP,80),('equal_weight',80),(ROC,98),(NATR,90)]:
            self.assertTrue(warning(k,n-1,100))
            self.assertFalse(warning(k,n,100))
        with self.assertRaises(ValueError):warning(GP,0,0)
    def test_registry(self):
        r=registry()
        self.assertEqual([r[k] for k in ('steps','gates','review','deferred')],[10,5,528,523])
        self.assertFalse(r['formal_execution'] or r['auto_expand'])


if __name__=='__main__':
    unittest.main()
