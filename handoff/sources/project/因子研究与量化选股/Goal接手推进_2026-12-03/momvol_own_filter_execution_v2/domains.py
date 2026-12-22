"""Explicit physical-bucket vs adopted94-native projection count domains."""
from pathlib import Path
import json,hashlib
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent

def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def need(x,m):
 if not x:raise ValueError(m)
def checked(r):need(pin(r['path'])==r,'DOMAIN_SOURCE_PIN_DRIFT');return Path(r['path'])
def contract(scope):
 import pyarrow.parquet as pq
 manifest=G/'other4_monthly_preparation_v1/EXISTING_PREFIX_INTEGRITY.json';whole=doc(manifest);entry,=[r for r in whole['records']if r['bucket']==0]
 readyref=scope['source_inputs']['monthly_input_ready'];ready=doc(checked(readyref));need(entry['monthly']==ready['prefix']==scope['source_inputs']['monthly_inputs']['prefix'],'EXACT_PHYSICAL_PREFIX_CONTRACT')
 with np.load(checked(scope['qualification']),allow_pickle=False)as q:
  native=q['native'];state=q['state'];need(len(set(int(n)for n in native))==len(native)and state.shape[1]==len(native),'EXACT_QUALIFICATION_AXIS')
  ids=sorted(int(n)for n,s in zip(native,(state==1).any(axis=0),strict=True)if s and int(n)%64==0)
 summaries={r['native']:r for r in ready['native_summary']};need(len(summaries)==len(ready['native_summary'])and set(summaries)==set(ids)=={int(n)for n in scope['targets']},'EXACT_PROJECTED_NATIVE_SCOPE')
 need(len(ids)==ready['selected_natives']==94,'EXACT94_PROJECTION_SCOPE')
 need(sum(summaries[n]['prefix_rows']for n in ids)==ready['prefix_rows']==11664,'DECLARED_PREFIX_PROJECTION_COUNT')
 need(sum(summaries[n]['extension_rows']for n in ids)==ready['extension_rows']==2730,'DECLARED_EXTENSION_PROJECTION_COUNT')
 pf=pq.ParquetFile(ready['prefix']['path']);ef=pq.ParquetFile(ready['monthly_extension']['path'])
 need(pf.metadata.num_rows==entry['rows']==27606 and pf.metadata.num_row_groups==entry['row_groups'],'COMPLETE_PHYSICAL_PREFIX_FOOTER_COUNT')
 need(ef.metadata.num_rows==ready['extension_rows']==2730,'COMPLETE_PHYSICAL_EXTENSION_FOOTER_COUNT')
 need(whole['history_cutoff']=='2020-12-31'if whole['history_cutoff'].endswith('-31')else whole['history_cutoff']=='2020-12','PREFIX_CUTOFF_CONTRACT')
 return dict(physical_prefix_rows=entry['rows'],physical_extension_rows=ef.metadata.num_rows,projected_prefix_rows=ready['prefix_rows'],projected_extension_rows=ready['extension_rows'],native_ids=ids,native_summary=summaries,prefix_manifest=pin(manifest),qualification=scope['qualification'],ready=readyref,source_rule='ANY_MONTH_STATE1_BUCKET0_COMPLETE_NATIVE_PREFIX;physical prefix not prefiltered',month_bounds=entry['month_bounds'])

def validate_projected_counts(kind,physical_count,counts,d):
 expected=d['physical_prefix_rows'if kind=='prefix'else'physical_extension_rows'];need(physical_count==expected,'COMPLETE_PHYSICAL_BUFFER_ROWS')
 field='prefix_rows'if kind=='prefix'else'extension_rows'
 need(sum(counts.values())==d['projected_prefix_rows'if kind=='prefix'else'projected_extension_rows'],'EXACT_PROJECTED_BUFFER_ROWS')
 need(all(counts.get(n,0)==d['native_summary'][n][field]for n in d['native_ids']),'EVERY_PROJECTED_NATIVE_COUNT')
