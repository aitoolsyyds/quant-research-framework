"""Independent prepared-raster and witness-domain readback, without financial rows."""
from collections import Counter,defaultdict
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path

import numpy as np

HERE=Path(__file__).resolve().parent
ROOT=HERE/'real_wave_input_v1'
P=('201002','201003')


def demand(x,why):
    if not x:
        raise ValueError(why)


def stamp(x):
    return datetime.fromisoformat(x)


def months(node,role):
    a=node.split(':')[1]
    n=int(a[:4])*12+int(a[4:])-1
    c=n-6
    lo=n-17 if role=='CARRIER' else c
    return [f'{x//12:04d}-{x%12+1:02d}' for x in (lo,c)]


def main():
    ready=json.loads((ROOT/'READY.json').read_bytes())
    demand(ready['months']==list(P) and len(ready['members'])==9,'EXACT_WAVE_READY')
    for name,pin in ready['members'].items():
        path=ROOT/name
        with path.open('rb') as f:
            digest=hashlib.file_digest(f,'sha256').hexdigest()
        demand(path.stat().st_size==pin['bytes'] and digest==pin['sha256'],'BUNDLE_MEMBER:'+name)
    node=json.loads((ROOT/'WAVE_NODES.json').read_bytes())['nodes']
    with np.load(ROOT/'WAVE_RASTER.npz',allow_pickle=False) as a:
        axis=[f'SHARADAR:{n}' for n in a['native'].tolist()]
        keys=a['keys'].tolist()
        states=a['state']
    demand(len(axis)==len(set(axis))==21052 and len(keys)==len(set(keys))==26
           and states.shape==(26,21052),'EXACT_UNION_AXES')
    pop={}
    for key,row in zip(keys,states,strict=True):
        census=Counter(('EXCLUDED','ELIGIBLE','UNKNOWN')[v] for v in row)
        demand(census==node[key]['census'],'ROLE_CENSUS:'+key)
        pop[key]={sid for sid,v in zip(axis,row,strict=True) if v==1}
    want=defaultdict(set)
    phases={}
    for p in P:
        d=json.loads((ROOT/f'{p}.dto.json').read_bytes())
        t=d['task']
        output=pop['DELAYED:'+p]
        demand(output==set(t['output_ids']) and len(d['references'])==18 and d['rows'][-1]=='DELAYED:'+p,
               'EXACT_OWN_REFERENCE_AND_DELAYED_OUTPUT')
        samples={tuple(x) for x in d['coordinates']['sample_keys']}
        demand(len(samples)==48 and all(x[0]==p and x[2] in output and x[3]==t['clock'] for x in samples),
               '48_SCOPE_BINDING')
        target=t['target_node']
        want[target,'CARRIER']|=pop[target]&output
        for e in t['ranks']:
            x,y=e['rank'],e['lag']
            demand(stamp(node[y]['node']['asof_at'])<stamp(node[x]['node']['asof_at']),'EARLY_RANK_LAG')
            want[x,'CARRIER']|=pop[x]
            want[y,'CARRIER']|=pop[x]
        for k in t['candidate_rd_cohorts']:
            want[k,'RD_COHORT']|=pop[k]
        phases[p]=dict(eligibles=len(output),keys=len(output)*2,sample=48)
    counts=Counter()
    with gzip.open(ROOT/'WAVE_WITNESSES.jsonl.gz','rb') as f:
        for line in f:
            r=json.loads(line)
            key=(r['node'],r['role'])
            peers=want[key]
            demand(r['native'] in peers,'DUPLICATE_OR_WRONG_WITNESS_NATIVE')
            peers.remove(r['native'])
            demand(r['months']==months(*key) and r['model_asof']==node[key[0]]['node']['asof_at']
                   and r['actual_publication'] is None,'EXACT_MODEL_WINDOW')
            if r['status']=='SNAPSHOT_NO_ARY_CANDIDATE_VISIBLE_IN_ROLE_WINDOW':
                demand(not r['visible_or_unresolved'],'ABSENCE_HAS_CANDIDATE')
            counts[r['status']]+=1
    demand(not any(want.values()) and sum(counts.values())==75759,'ALL_SCOPE_PEERS_OUTPUT')
    print(json.dumps(dict(status='PREPARED_SCOPE_READBACK_PASS',pid=os.getpid(),outcomes=counts,months=phases,
                          financial_or_original_source_reads=0),ensure_ascii=False))


if __name__=='__main__':
    main()
