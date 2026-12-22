"""Compare exactly the queried cloud prefix to accepted original normalized facts."""
from pathlib import Path
import json,hashlib,datetime
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;BASE=H.parent.parent
r=json.loads((H/'cloud_sample_result.json').read_text());receipt=json.loads(Path(r['receipt']).read_text());cloud=Path(receipt['project_root'])/receipt['files'][0]['relative']
source_receipt=next(f for f in json.loads(Path(r['source_B_receipt']).read_text())['files']if f['name'].endswith('.json'))
original_entry=json.loads(Path(source_receipt['path']).read_text())['members'][0];original=Path(original_entry['source_path']);before=original.stat()
assert(before.st_size,before.st_mtime_ns)==(original_entry['bytes'],original_entry['mtime_ns'])and original_entry['sha256']==r['verified_member_sha256']
columns=r['physical_read_scope']['columns']
a=next(pq.ParquetFile(original).iter_batches(columns=columns,row_groups=[0],batch_size=3,use_threads=False));b=next(pq.ParquetFile(cloud).iter_batches(columns=columns,row_groups=[0],batch_size=3,use_threads=False))
assert len(a)==len(b)==3 and a.equals(b,check_metadata=False)
checks=[]
for name in columns:
 i=a.schema.get_field_index(name);assert a.column(i).equals(b.column(i));checks.append({'field':name,'type':str(a.schema.field(i).type),'compared':3,'status':'PASS_EXACT_VALUES_AND_NULLS'})
assert(original.stat().st_size,original.stat().st_mtime_ns)==(before.st_size,before.st_mtime_ns)
report={'status':'PASS_CLOUD_PREFIX_EQUALS_ACCEPTED_NORMALIZED_ORIGINAL','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'accepted_original_path':str(original),'accepted_source_SHA_from_pinned_original_receipt':original_entry['sha256'],'original_stat_before_after_unchanged':True,'rows_each':3,'columns':len(columns),'cells_each':3*len(columns),'Decimal256_fields':19,'nonnull_Decimal_cells':sum(x['nonnull']for x in r['Decimal256_fields']),'checks':checks,'differences':0,'comparison':'Original frozen normalized metrics facts, not initial raw STRING source or a new cleaning oracle. Exact typed values/nulls compared; no float cast.','read_scope':'EachfileRG0firstbatch3/23columns; API returned rows measured, codecpage decoding notseparatelymeasured','original_raw_PARQUET_or_ZIP_reads':0,'full_D_dependency_restoration':False}
(H/'accepted_original_comparison.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print({k:report[k]for k in ['status','rows_each','columns','cells_each','Decimal256_fields','nonnull_Decimal_cells','differences']})
