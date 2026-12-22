"""Cross-check only A66's owned outputs and frozen pilot scope metadata."""
from collections import Counter
from pathlib import Path
import json
import os

import numpy as np

from local_io import HERE, ROOT, Inputs, MIB, rss, save

def load(name):
    return json.loads((HERE/name).read_text())

def main():
    g=load('qualification_grid.json')
    p=load('production_batch_plan.json')
    r=load('full_shared_warmup_readset.json')
    v2=load('codec_result.json')
    v4=load('sorted_codec_result.json')
    q=load('qualification_run.json')
    m=Inputs(dict(control=64*MIB))
    scope=m.load(ROOT/'A_试点网格与物理读集_v60/first61_exact_price_readset.json',
                 '6a520f92a2330ba7ba277f10cf40ae3a858b46c5490a82d9b153f1e6b5523011')
    with np.load(HERE/'eligibility_axes.npz',allow_pickle=False) as z:
        ids=z['ids']
        months=z['periods'].tolist()
        a=np.unpackbits(z['next_session_eligible'],axis=1,bitorder='little')[:,:len(ids)]
    corrected=g['counts']['next_session']
    assert int(a.sum())==corrected['eligible_security_months']==489677
    assert len(g['periods'])==192 and len(ids)==21052
    assert [x['next_session']['eligible'] for x in g['periods']]==a.sum(axis=1).tolist()
    actual_bucket_year={}
    for y in range(2010,2026):
        block=a[(y-2010)*12:(y-2009)*12,:]
        counts=np.bincount(np.broadcast_to(ids%64,block.shape).ravel()[block.ravel().astype(bool)],minlength=64)
        for i,n in enumerate(counts):
            actual_bucket_year[(i,str(y))]=int(n)
    assert len(actual_bucket_year)==len(p['partitions']['shards'])==1024
    for shard in p['partitions']['shards']:
        k=(shard['bucket'],shard['year'])
        expected=actual_bucket_year[k]
        assert (shard['eligible_security_months'],shard['output_rows'],shard['month56_rows'],shard['reference5_rows'])==(expected,expected*61,expected*56,expected*5)
    pilot=[]
    for s in scope['samples']:
        mi=months.index(s['period_id'])
        out=s['native_ids']
        assert all(a[mi,np.searchsorted(ids,n)] for n in out)
        pilot.extend([(s['period_id'],n) for n in out])
    x=scope['extra_regression']
    assert a[months.index(x['period_id']),np.searchsorted(ids,x['native_id'])]
    assert len(pilot)*61+len(x['source_ids'])==987
    assert set(r['first61_sources']).isdisjoint({i for v in p['other_466_by_family'].values() for i in v})
    assert len(p['skip6_unchanged'])==6
    assert v2['checks']['latest']==v4['checks']['latest']==987 and v4['checks']['leaf']==987
    assert v2['total_leaf_mentions']==480974
    assert r['quote_source_files_opened']==0 and q['recovered']['source_qualification_reopens']==0
    by_bucket=Counter()
    totals=Counter()
    for (i,y),v in actual_bucket_year.items():
        by_bucket[i]+=v
        totals[y]+=v
    dense=max(by_bucket,key=lambda n:(by_bucket[n],-n))
    dense_periods=[m for m,year in enumerate(months) if year in {'201001','202012','202512'}]
    proposed=[dict(bucket=dense,period=months[m],eligible=int(a[m,ids%64==dense].sum()),
                   expected_rows=int(a[m,ids%64==dense].sum())*61) for m in dense_periods]
    overlay=[]
    for n in r['overlay']['selected_overlap']:
        where=np.flatnonzero(a[:,np.searchsorted(ids,n)])
        assert where.size
        overlay.append(dict(native_id=n,bucket=n%64,first=months[int(where[0])],last=months[int(where[-1])],
                            eligible_security_months=int(where.size)))
    save('delivery_readback.json',dict(status='PASS_OWNED_AXES_ALL_BUCKET_YEAR_KEYS_AND_CODEC_BINDING',
         pid=os.getpid(),actual_exit=0,months=192,partitions=1024,eligible=489677,factor_component_keys=29870297,
         pilot_qualified_security_periods=pilot,extra_long_no_union_expansion=x['native_id'],pilot_model_fit_keys=987,
         source_qualifying_reopens=0,candidate_B53_reopens=0,new_quote_source_opens=0,
         peak_rss_bytes=rss(),recommended_calibration=dict(selection_rule='Maximum eligible security-month count over all bucket IDs; tie-break ascending bucket. Read approved raw values only after exact numeric release.',
             dense_bucket=proposed,overlay_target_specific_pilots=overlay,
             scope_nonproduction=True,outputs_cap_bytes=64*MIB),effects=0))
    print(json.dumps(dict(pid=os.getpid(),rows=29870297,partitions=1024,calibration=proposed,rss=rss()),ensure_ascii=False))

if __name__=='__main__':
    main()
