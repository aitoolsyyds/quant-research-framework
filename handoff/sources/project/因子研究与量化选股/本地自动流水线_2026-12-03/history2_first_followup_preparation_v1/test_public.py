from collections import Counter
from pathlib import Path
import unittest

import numpy as np

from prepare import (PLAN, MONTHS, control, histories, live_beta, modules,
                     role_months, sha, wire)


class Public(unittest.TestCase):
    def test_gate_rejects_process_group_and_other_beta_worker(self):
        t=dict(scheduler=dict(pid=31,pgid=31),supervisor_pid=30)
        self.assertFalse(live_beta(t,[(1,0,1,'Ss','launchd')]))
        workers=[(35,1,31,'R','/tmp/runner'),(81,1,81,'R',
                   '/bin/python '+str(__import__('prepare').BETA)+'/receipt.json')]
        self.assertEqual(live_beta(t,workers),workers)
        self.assertEqual(len(live_beta(t,[(57,30,9,'S','child')])),1)

    def test_frozen_public_components_and_roles(self):
        _,_,w=modules()
        self.assertEqual(role_months('HISTORY:201003','RD_COHORT'),['2009-09','2009-09'])
        self.assertEqual(role_months('HISTORY:201003','CARRIER'),['2008-10','2009-09'])
        self.assertEqual(w.ABSENT,'SNAPSHOT_NO_ARY_CANDIDATE_VISIBLE_IN_ROLE_WINDOW')

    def test_raster_synthetic_full_output_binding_and_peer_role_union(self):
        h=control(PLAN/'FIRST_WAVE_HANDOFF.json')
        g=control(PLAN/'MONTH_NODE_PLAN.json')
        allkeys=set(h['reuse_d66_reference_nodes'])|{r['node'] for r in h['requested_qualification']}
        keys=np.asarray(sorted(allkeys))
        native=np.arange(1,3001,dtype=np.int64)
        pg={}
        meta={}
        st=np.ones((len(keys),len(native)),dtype=np.uint8)
        for j,k in enumerate(keys):
            if k.startswith('DELAYED:'):
                p=k.split(':')[1]
                m=g['months'][p]
                meta[k]=dict(node=m['delayed_output'],roles=[])
                n=m['task']['target_count']
                st[j,n:]=2
                pg[p]=list(map(int,native[:n]))
            else:
                meta[k]=dict(node=g['history_nodes'][k]['request'],roles=[],
                             census={'ELIGIBLE':3000,'EXCLUDED':0,'UNKNOWN':0})
        wanted,dtos=histories(g,pg,meta,dict(keys=keys,native=native,state=st))
        self.assertEqual(sum(len(x['coordinates']['sample_keys']) for x in dtos.values()),96)
        self.assertEqual(sum(len(x['task']['output_ids'])*2 for x in dtos.values()),10328)
        self.assertEqual(len({k for k,_ in wanted}),24)
        self.assertEqual(len({k for k,r in wanted if r=='RD_COHORT'}),13)
        self.assertTrue(all(len(dto['rows'])==19 for dto in dtos.values()))


if __name__=='__main__':
    unittest.main(verbosity=2)
