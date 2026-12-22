from copy import deepcopy
from datetime import datetime, timezone, timedelta
import json
import random
import unittest

import numpy as np
import pandas as pd
from plan_reference import AUTHOR, author_controls, read
from reference import DECILE, LONG, REV, SHORT, VOL, VOLUME, cut, evaluate, volume_month


class Reference(unittest.TestCase):
    def test_frozen_author_literals_and_expected_nodes(self):
        _,refs=author_controls()
        for case in ('base','confirmed_partial_volume','late_reference','missing_volume'):
            with self.subTest(case=case):
                def doc(name):
                    key=f'synthetic_inputs/{name}.json'
                    return json.loads(read(AUTHOR/key,refs[key])[0])
                rows,nodes=evaluate(doc(case))
                expected=doc(case+'_expected')
                actual=[{k:r[k] for k in ('source','native','status','raw')} for r in rows]
                self.assertEqual(actual,expected['rows'])
                self.assertEqual({k:len(v.rank) for k,v in nodes.items()},
                                 {k:0 if case=='late_reference' or (case=='missing_volume' and k==VOLUME)
                                  else 10 for k in (SHORT,LONG,DECILE,VOLUME)})
                self.assertTrue(all(r['latest_input_available_at']==expected['eligibility'] for r in rows))

    def test_qcut_boundary_scalar_independently_against_source_api(self):
        self.assertEqual((pd.__version__,np.__version__),('3.1.1','2.5.5'))
        rng=random.Random(20061229)
        probes=[[0]*6,[0]*5+[1,2,2,3,3,4,float(np.nextafter(4,5))],
                [None,None],[0,1,2,3,4,5,6,7,8,9,None]]
        for _ in range(50):
            n=rng.randrange(1,60)
            probes.append([rng.choice([None, float(rng.randint(-10,20)), rng.random()]) for j in range(n)])
        for q in (3,5,10):
            for values in probes:
                got,edges=cut(dict(enumerate(values)),q)
                if all(v is None for v in values):
                    self.assertEqual(edges,[])
                    self.assertTrue(all(v is None for v in got.values()))
                    continue
                codes, bins=pd.qcut(pd.Series(values,dtype=float),q=q,labels=False,duplicates='drop',retbins=True)
                self.assertEqual(list(got.values()),[None if pd.isna(v) else int(v)+1 for v in codes])
                self.assertEqual(edges,bins.tolist())

    def test_volume_zero_known_missing_and_future_clock(self):
        ready=datetime(2010,2,1,21,tzinfo=timezone.utc)
        cutoff=ready+timedelta(seconds=1)
        sessions=['2010-01-28','2010-01-29']
        base=[dict(date=d,volume=0.0,field_issue_mask=0,assumed_available_at=ready.isoformat(),
                   available_at=None,published_at=None) for d in sessions]
        self.assertEqual(volume_month(base,sessions,ready,cutoff,census_complete=True),('VALID',0.0,ready))
        self.assertEqual(volume_month(base[:1],sessions,ready,cutoff,census_complete=True),('SOURCE_NULL',None,ready))
        self.assertEqual(volume_month(base[:1],sessions,ready,cutoff,census_complete=False),('HELD',None,None))
        base[1]['assumed_available_at']=(cutoff+timedelta(seconds=1)).isoformat()
        self.assertEqual(volume_month(base,sessions,ready,cutoff,census_complete=True),('HELD',None,None))

    def test_full_pool_known_missing_vs_unproved_peer_and_age(self):
        _,refs=author_controls()
        key='synthetic_inputs/base.json'
        base=json.loads(read(AUTHOR/key,refs[key])[0])
        # A non-target peer supplies a material rank parent for every target.
        peer='ARTIFICIAL:02'
        self.assertNotIn(peer,base['schedule']['output_ids'])
        row=next(i for i,x in enumerate(base['cells']) if x['native']==peer and x['month']==base['calendar'][33]['month']
                 and x['field']=='monthly_volume')
        pending=deepcopy(base); pending['cells'].pop(row)
        values,nodes=evaluate(pending)
        self.assertEqual(nodes[VOLUME].valid,0)
        self.assertTrue(all(r['status']=='HELD' for r in values if r['source']==VOL))
        pending=deepcopy(base)
        pending['cells'][row].update(value=None,state='SOURCE_NULL',reason='INDEPENDENT_KNOWN_MISSING')
        values,nodes=evaluate(pending)
        self.assertEqual(nodes[VOLUME].valid,10)
        self.assertFalse(nodes[VOLUME].held)
        self.assertEqual(next(r['status'] for r in values if r['source']==VOL and r['native']=='ARTIFICIAL:10'),'HELD')
        pending['counts'][-1].update(lower=24,upper=27,model_at=base['calendar'][-2]['input_ready_at'])
        self.assertEqual(next(r['status'] for r in evaluate(pending)[0]
                              if r['source']==VOL and r['native']=='ARTIFICIAL:10'),'FINITE')
        self.assertTrue(all(r['status']!='HELD' for r in values if r['source']==REV))

if __name__=='__main__':
    unittest.main(verbosity=2)
