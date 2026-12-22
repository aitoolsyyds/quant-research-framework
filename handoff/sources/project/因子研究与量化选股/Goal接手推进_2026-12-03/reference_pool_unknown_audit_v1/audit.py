from pathlib import Path
from collections import Counter,defaultdict
import json,hashlib,datetime
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent;QUAL=BASE/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 ready=json.loads((QUAL/'READY.json').read_text());axis=QUAL/'axis.npz';expected=ready['axis'];assert pin(axis)['sha256']==expected['sha256']
 with np.load(axis,allow_pickle=False) as a:native=a['native'].copy();master=a['master_line'].copy()
 assert len(native)==21052
 nodes={k:v for k,v in ready['nodes'].items() if k.startswith('DELAYED:')};assert len(nodes)==192
 grouped=defaultdict(list)
 for k,v in nodes.items():grouped[v['part']].append((k,v))
 totals=Counter();unique=defaultdict(set);examples=defaultdict(list);months=[];pins=[]
 for part,items in sorted(grouped.items()):
  cp=QUAL/part/'COMMIT.json';commit=json.loads(cp.read_text());ref=commit['raster'];rp=QUAL/part/'raster.npz';assert pin(rp)['sha256']==ref['sha256'];pins.extend([pin(cp),pin(rp)]);labels={v:k for k,v in commit['reason_codes'].items()}
  with np.load(rp,allow_pickle=False) as a:
   for k,v in items:
    i=v['index'];assert str(a['keys'][i])==k;state=a['state'][i];reason=a['reason'][i];mask=state==2;counts=Counter(labels[int(x)] for x in reason[mask]);assert int(mask.sum())==v['census']['UNKNOWN'];assert all(x.startswith('UNKNOWN_') for x in counts)
    totals.update(counts);months.append(dict(node=k,census=v['census'],unknown_reasons=dict(counts)))
    for ix in np.flatnonzero(mask):
     label=labels[int(reason[ix])];n=int(native[ix]);unique[label].add(n)
     if len(examples[label])<8 and all(e['native']!=n for e in examples[label]):examples[label].append(dict(node=k,native=n,master_line=int(master[ix]),life_line=int(a['life_line'][i,ix]),exchange_line=int(a['exchange_line'][i,ix]),sic_line=int(a['sic_line'][i,ix])))
 result=dict(status='ALL192_EXISTING_FULL21052_NAMESPACE_UNKNOWN_REASONS_AUDITED_WITHOUT_RECLASSIFICATION',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),months=192,native_axis=21052,unknown_security_months=sum(totals.values()),reason_security_months=dict(totals),distinct_native_by_reason={k:len(v) for k,v in unique.items()},examples=dict(examples),monthly=sorted(months,key=lambda x:x['node']),input_pins=pins,original_qualification_recomputed=False,qualification_changed=False,source_states_preserved=True,finite_factor_certification=False,efficacy_authorized=False,effects=False)
 (HERE/'UNKNOWN_AUDIT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k not in ['monthly','input_pins','examples']},ensure_ascii=False))
if __name__=='__main__':main()
