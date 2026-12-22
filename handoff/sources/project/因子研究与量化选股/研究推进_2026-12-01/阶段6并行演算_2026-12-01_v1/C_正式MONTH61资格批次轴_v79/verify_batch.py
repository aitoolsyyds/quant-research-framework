"""Read the pinned A66 axis for one bucket/year, never an actual factor table."""
import argparse
import json
import os
from pathlib import Path
import resource
import sys
import time

from rebuild_axis import (A66,H,MONTHS,PINS,digest,parse_axis,rmeta,saved,wire)


def get_batch(bucket,year):
    a=json.loads(rmeta(A66/'delivery_manifest.json',PINS[A66][0]))
    source=next(x for x in a['files'] if x['relative_path']=='eligibility_axes.npz')
    _,axis=parse_axis(rmeta(A66/'eligibility_axes.npz',source))
    recipe=json.loads((H/'axis_recipe.json').read_bytes())
    compare=json.loads((H/'batch_summaries_1024.json').read_bytes())
    frozen=next(x for x in compare if x['bucket']==bucket and x['year']==str(year))
    selected={p:sorted(n for n in e if n%64==bucket)
        for p,e in zip(MONTHS,axis['eligible'],strict=True) if p[:4]==str(year)}
    selected_keys=[[p,n,s,'raw'] for p,ns in selected.items() for n in ns for s in recipe['source_ids']]
    assert len(selected)==12 and len(selected_keys)==frozen['output_rows']
    assert len(set(map(tuple,selected_keys)))==len(selected_keys)
    # Independent complete canonical JSON for just one bounded batch, not the full panel.
    serialized=wire(selected_keys)
    assert digest(serialized)==frozen['canonical_key_sha256']
    transition=dict(zip(MONTHS,axis['transition'],strict=True))
    sample={}
    for p,ns in selected.items():
        selected_ids=ns[:2]
        additional=next((n for n in ns if n in transition[p] and n not in selected_ids),None)
        if additional is not None:selected_ids.append(additional)
        sample[p]=dict(native_ids=selected_ids,extra_transition=additional,keys=len(selected_ids)*61)
    return dict(bucket=bucket,year=year,month_count=len(selected),keys=len(selected_keys),
        independent_key_sha256=digest(serialized),selected_all_eligible_by_month=selected,
        preoutcome_independent_sample=sample,sample_security_periods=sum(len(x['native_ids']) for x in sample.values()),
        sample_keys=sum(x['keys'] for x in sample.values()),axis=source)


if __name__=='__main__':
    start=time.monotonic()
    p=argparse.ArgumentParser()
    p.add_argument('--bucket',type=int,required=True,choices=range(64))
    p.add_argument('--year',type=int,required=True,choices=range(2010,2026))
    p.add_argument('--save',action='store_true')
    a=p.parse_args()
    r=get_batch(a.bucket,a.year)
    r.update(pid=os.getpid(),exit_code=0,seconds=time.monotonic()-start,
        rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        actual_source_payload_reads=0,actual_formula_calls=0)
    if a.save:saved(f'check_bucket_{a.bucket:02}_{a.year}.json',r)
    print(json.dumps({k:r[k] for k in ('bucket','year','keys','independent_key_sha256','sample_security_periods','sample_keys','pid','exit_code')}),flush=True)
