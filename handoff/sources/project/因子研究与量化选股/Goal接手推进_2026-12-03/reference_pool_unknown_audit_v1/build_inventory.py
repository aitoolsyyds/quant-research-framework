from pathlib import Path
from collections import defaultdict,Counter
import json,hashlib,csv
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent
QUAL=BASE/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
def main():
 audit=json.loads((HERE/'UNKNOWN_AUDIT.json').read_text());ready=json.loads((QUAL/'READY.json').read_text())
 for ref in audit['input_pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
 with np.load(QUAL/'axis.npz',allow_pickle=False) as a:native=a['native'].copy();master=a['master_line'].copy()
 grouped=defaultdict(list);entities={}
 for key,node in ready['nodes'].items():
  if key.startswith('DELAYED:'):grouped[node['part']].append((key,node))
 for part,nodes in grouped.items():
  folder=QUAL/part;commit=json.loads((folder/'COMMIT.json').read_text());labels={v:k for k,v in commit['reason_codes'].items()}
  with np.load(folder/'raster.npz',allow_pickle=False) as a:
   for key,node in nodes:
    i=node['index'];assert str(a['keys'][i])==key
    lanes={k:a[k][i] for k in ['state','reason','life_line','exchange_line','sic_line']}
    for ix in np.flatnonzero(lanes['state']==2):
     reason=labels[int(lanes['reason'][ix])];n=int(native[ix]);item=entities.setdefault((reason,n),dict(native=n,reason=reason,master_line=int(master[ix]),months=[],locator_examples=[]))
     item['months'].append(key.split(':')[1]);loc={k:int(lanes[k][ix]) for k in ['life_line','exchange_line','sic_line']}
     if loc not in item['locator_examples']:item['locator_examples'].append(loc)
 rows=sorted(entities.values(),key=lambda x:(-len(x['months']),x['reason'],x['native']))
 for row in rows:
  row['months'].sort();row.update(affected_months=len(row['months']),evidence_status='UNRESOLVED_NO_RECLASSIFICATION',classification=None,source_evidence=[])
 counts=Counter()
 for row in rows:counts[row['reason']]+=row['affected_months']
 assert dict(counts)==audit['reason_security_months'] and sum(counts.values())==68304
 payload=dict(status='EVIDENCE_WORKLIST_ONLY_NOT_QUALIFICATION_OVERLAY',entities=len(rows),unknown_security_months=68304,priority='descending affected months; reason/native tiebreak only',rows=rows,qualification_changed=False,efficacy_authorized=False,effects=False)
 (HERE/'EVIDENCE_WORKLIST.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in payload.items() if k!='rows'},ensure_ascii=False))
if __name__=='__main__':main()
