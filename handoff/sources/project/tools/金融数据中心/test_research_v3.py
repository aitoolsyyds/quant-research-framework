"""Independent comparisons on artificial inputs. No client, trading engine or service."""
import json
from pathlib import Path
import sys
import unittest

from research_v3 import observation, MOM, GP, ROC, NATR

# Do not shadow the framework namespace with the data center's domains.py.
sys.path = [p for p in sys.path if Path(p).resolve() != Path(__file__).resolve().parent]
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'05_数据与运行支撑/Investment_OS_2.0'))
from domains.portal.research_watch_v3 import preview

AT = '2025-12-31T21:00:01+00:00'
VERSION = 'fixture-v3'
BOARDS = dict(long=['momentum_12_1','gross_profit_assets','equal_weight'],
              short=['roc10_trend','roc10_reversal'])


def example(i):
    return {'security_id':f'S{i:03d}','ticker':f'T{i}', 'available_at':AT,
            MOM:i, GP:-i, ROC:i, NATR:None}


def board(line, rows):
    return observation(line, AT, VERSION, rows)


def render(line, variant, payload):
    return preview(json.dumps(payload), line=line, variant=variant, as_of=AT, source_version=VERSION)


class TestObservation(unittest.TestCase):
    def test_all_five(self):
        rows = [example(i) for i in range(23)]
        for line,variants in BOARDS.items():
            result = board(line,rows)
            self.assertEqual(result,board(line,rows[::-1]))
            self.assertEqual(list(result),variants)
            for name in variants:
                out=result[name]
                self.assertEqual(len(out['full']),23)
                packet=out['preview']
                self.assertIn('已评分 23 / 符合条件 23',render(line,name,packet))
                self.assertEqual(len(packet['rows']),20)
                first = 22 if name in ('momentum_12_1','roc10_trend') else 0
                self.assertEqual(packet['rows'][0]['security_id'],example(first)['security_id'])
                with self.assertRaises(ValueError):
                    render(line,name,dict(packet,source_version='prior'))
                for k in ('order','target_weight','funds'):
                    with self.assertRaises(ValueError):
                        render(line,name,{**packet,k:1})

    def test_average_ties_and_risk(self):
        rows = [example(i) for i in range(4)]
        rows[1][MOM]=0
        p = board('long',rows)
        self.assertEqual([r['score'] for r in p['momentum_12_1']['full']], [100,75,37.5,37.5])
        self.assertEqual([r['score'] for r in p['equal_weight']['full']], [68.75,62.5,62.5,56.25])
        rows[0][NATR]=400
        q = board('long',rows)
        for k in p:
            self.assertEqual([(r['rank'],r['score']) for r in p[k]['full']],
                             [(r['rank'],r['score']) for r in q[k]['full']])

    def test_late_missing_and_identity(self):
        rows=[example(i) for i in range(5)]
        rows[0][GP]=None
        rows[1]['available_at']='2025-12-31T16:00:02-05:00'
        rows[2]['excluded']='身份待核'
        rows[3]['available_at']=None
        p=board('long',rows)
        self.assertTrue(all(len(r['excluded'])==4 and len(r['full'])==1 for r in p.values()))
        self.assertEqual(len(board('short',rows)['roc10_trend']['full']),2)
        for line in BOARDS:
            for k,r in board(line,rows[1:4]).items():
                self.assertIn('资料不足',render(line,k,r['preview']))

    def test_wrong_inputs(self):
        for r in ([example(0)]*2,[{**example(0),MOM:float('nan')}],
                  [{**example(0),'available_at':'2025-12-31'}],[{**example(0),NATR:-1}]):
            with self.assertRaises(ValueError):
                board('long',r)


if __name__=='__main__':
    unittest.main(verbosity=2)
