"""Exact dynamic physical/projection/namespace scope; no hardcoded bucket counts."""
from shared import *
import numpy as np

def contract(scope):
 import pyarrow.parquet as pq
 bucket=scope['bucket'];manifest=G/'other4_monthly_preparation_v1/EXISTING_PREFIX_INTEGRITY.json';whole=doc(manifest);entry,=[r for r in whole['records']if r['bucket']==bucket]
 ready=doc(checked(scope['source_inputs']['monthly_input_ready']));need(entry['monthly']==ready['prefix']==scope['source_inputs']['monthly_inputs']['prefix'],'EXACT_PHYSICAL_PREFIX_CONTRACT')
 with np.load(checked(scope['qualification']),allow_pickle=False)as q:ids=sorted(int(n)for n,s in zip(q['native'],(q['state']==1).any(axis=0),strict=True)if s and int(n)%64==bucket)
 summary={r['native']:r for r in ready['native_summary']};need(len(summary)==len(ready['native_summary'])==ready['selected_natives']and set(summary)==set(ids)=={int(n)for n in scope['targets']},'EXACT_NATIVE_UNION_SCOPE')
 need(sum(summary[n]['prefix_rows']for n in ids)==ready['prefix_rows']and sum(summary[n]['extension_rows']for n in ids)==ready['extension_rows'],'EXACT_DECLARED_PROJECTION_COUNTS')
 pf=pq.ParquetFile(ready['prefix']['path']);ef=pq.ParquetFile(ready['monthly_extension']['path']);need(pf.metadata.num_rows==entry['rows']and pf.metadata.num_row_groups==entry['row_groups'],'PHYSICAL_PREFIX_CONTRACT_FOOTER');need(ef.metadata.num_rows==ready['extension_rows'],'PHYSICAL_EXTENSION_FOOTER')
 if {641563,641950}&set(ids):need('endpoint_source_namespace_id'in ef.schema_arrow.names,'NS2_EXPLICIT_ENDPOINT_NAMESPACE_REQUIRED')
 return dict(bucket=bucket,physical_prefix_rows=entry['rows'],physical_extension_rows=ef.metadata.num_rows,projected_prefix_rows=ready['prefix_rows'],projected_extension_rows=ready['extension_rows'],native_ids=ids,native_summary=summary,prefix_manifest=pin(manifest),qualification=scope['qualification'],ready=scope['source_inputs']['monthly_input_ready'])

def validate(kind,physical,counts,d):
 need(physical==d['physical_prefix_rows'if kind=='prefix'else'physical_extension_rows'],'COMPLETE_PHYSICAL_ROWS');f='prefix_rows'if kind=='prefix'else'extension_rows'
 need(sum(counts.values())==d['projected_prefix_rows'if kind=='prefix'else'projected_extension_rows']and all(counts.get(n,0)==d['native_summary'][n][f]for n in d['native_ids']),'EXACT_PER_NATIVE_PROJECTION')

def upper_book():
 import csv,io
 book=doc(V/'UPPER_ORIGINS.json');index={int(r['permaticker']):r for r in csv.DictReader(io.StringIO(checked(book['source_index']).read_text()))};special={}
 for ref in book['overlay_index_refs']:
  ix=doc(checked(ref))
  for n in [641563,641950]:
   if str(n)in ix['observations']:
    windows=ix['observations'][str(n)]['windows'];special[n]=(min(r['day_start']for r in windows),ref,book['namespace2_common_class_role_contract'],book['namespace2_closed_common_catalog_evidence'])
 checked(book['special_merged_index']);checked(book['namespace2_common_class_role_contract']);checked(book['namespace2_closed_common_catalog_evidence'])
 need(set(special)=={641563,641950},'BOTH_NS2_ORIGIN_PROOFS')
 for n in [641563,641950]:need(index[n]['source_rows']=='0'and not index[n]['source_min_date'],'NS2_EMPTY_BASE_NOT_ZERO_UPPER')
 return book,index,special

def verify_origin(n,origin,index,special):
 row=index[n];base=row['source_min_date']or None;need(origin['native']==n and origin['base_source_rows']==int(row['source_rows']),'REAL_BASE_INDEX_BINDING')
 for r in origin['source_pins']:checked(r)
 if n in special:
  first,ref,role,closed=special[n];expect=min(x for x in [base,first]if x is not None);need(origin['namespaces']==[1,2]and all(x in origin['source_pins']for x in [ref,role,closed]),'NS2_SOURCE_UNION_BINDING')
 else:expect=base;need(origin['namespaces']==[1],'NS1_SOURCE_ROLE')
 need(origin['first_project_source_date']==expect,'INDEPENDENT_NAMESPACE_UNION_ORIGIN')
