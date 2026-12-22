"""One B-downloaded metrics package only; strict extraction then bounded Arrow."""
from pathlib import Path
from decimal import Decimal
import json,hashlib,subprocess,sys,importlib.util,datetime
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;BASE=H.parent.parent;A=BASE/'A_有效数据归档';D=BASE/'D_数据库恢复准备';B=BASE/'B_Drive上传与核验/cloud_bounded_restore_v2'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
verifier=A/'verifier/restore_transport_v2.py';vhash='8c138071fa46c2e43ec410a39e3ed72e6d8b43e815f52283aa455223e3919d2b';assert sha(verifier)==vhash
manifest=A/'transport_chunks_v1/transport_manifest.json';mhash='31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb';assert sha(manifest)==mhash
source_receipt=B/'download_receipt.json';source_bind=sha(source_receipt);download=json.loads(source_receipt.read_text());assert download['status']=='PASS_TWO_CLOUD_FULL_BYTE_SHA'
p=next(p for p in json.loads(manifest.read_text())['packages']if p['package_id']=='metrics__facts__001')
files={f['name']:f for f in download['files']}
for f in files.values():assert Path(f['path']).stat().st_size==f['bytes'] and sha(f['path'])==f['sha256']
archive=files['metrics__facts__001.tar'];rp=files['metrics__facts__001.json'];assert archive['sha256']==p['original_sha256']and archive['bytes']==p['original_bytes']and rp['sha256']==p['original_receipt_sha256']
root=H/'extracted_project';receipt=H/'verified_extraction.json'
if root.exists()or receipt.exists():raise FileExistsError('never overwrite cloud sample attempt')
argv=[sys.executable,'-B',str(verifier),'extract','--transport-manifest',str(manifest),'--transport-manifest-sha256',mhash,'--package-id',p['package_id'],'--original-receipt',rp['path'],'--original-receipt-sha256',rp['sha256'],'--objects-dir',str(B/'objects'),'--project-root',str(root),'--output-receipt',str(receipt),'--work-dir',str(H/'work')]
run=subprocess.run(argv,text=True,capture_output=True);(H/'execution.json').write_text(json.dumps({'argv':argv,'exit':run.returncode,'stdout':run.stdout,'stderr':run.stderr},ensure_ascii=False,indent=2)+'\n');assert run.returncode==0,run.stderr
r=json.loads(receipt.read_text());assert r['actual_cloud_origin_verified']is False and r['coverage']['status']=='PARTIAL_PACKAGE_SET'and len(r['files'])==1
member=r['files'][0];path=root/member['relative'];original=json.loads(Path(rp['path']).read_text())['members'][0];st=path.stat();assert sha(path)==member['sha256']==original['sha256']and(st.st_size,st.st_mtime_ns,st.st_nlink)==(original['bytes'],original['mtime_ns'],1)
# Actual Arrow read begins only after pinned archive/member verification.
import pyarrow as pa,pyarrow.parquet as pq
pf=pq.ParquetFile(path);schema=pf.schema_arrow;decimal_fields=[f.name for f in schema if pa.types.is_decimal256(f.type)];assert len(decimal_fields)==19
columns=[n for n in ['ticker','date','parquet_physical_ordinal','row_issue_mask']if n in schema.names]+decimal_fields
rb=next(pf.iter_batches(columns=columns,row_groups=[0],batch_size=3,use_threads=False));assert len(rb)==3
values=[]
for name in decimal_fields:
 arr=rb.column(rb.schema.get_field_index(name));data=arr.to_pylist();assert all(x is None or isinstance(x,Decimal)for x in data)
 assert pa.array(data,type=arr.type).equals(arr)
 values.append({'field':name,'Arrow_type':str(arr.type),'nonnull':len(data)-data.count(None),'exact_Decimal_roundtrip':True,'decimal_tuple_digest':hashlib.sha256(repr([None if x is None else x.as_tuple()for x in data]).encode()).hexdigest()})
# D interface accepts only the declared extracted subset, rejects full dependencies.
loader=importlib.util.spec_from_file_location('C_D_pinned_cloudsample',D/'restore.py');dm=importlib.util.module_from_spec(loader);loader.loader.exec_module(dm);assert sha(D/'restore.py')=='8642359dad21b25a82d0a8bb13992da778c6a824ce90148a5924f055949ed9dd'
required=[{'source':'DO_NOT_READ_ORIGINAL','relative':member['relative'],'bytes':member['bytes'],'mtime_ns':member['mtime_ns'],'sha256':member['sha256']}];subset=dm.verify_input_set(required,root,False,r)
full=dm.inventory(json.loads((A/'closure_manifest_v2.json').read_text()),json.loads((D/'dependency_manifest.json').read_text()))
try:dm.verify_input_set(full,root,False,r);raise AssertionError('partial wrongly admitted full input')
except RuntimeError as e:full_denial=str(e);assert'missing or size changed:'in full_denial
assert sha(verifier)==vhash and sha(source_receipt)==source_bind and sha(manifest)==mhash
report={'status':'PASS_SCOPED_REAL_CLOUD_METRICS_EXTRACTION_AND_DECIMAL256_QUERY','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'source_B_receipt':str(source_receipt),'source_B_receipt_sha256':source_bind,'Drive_file_ids':{k:v['file_id']for k,v in files.items()},'provenance':'B nativeDrive fullbyte download receipt + C independently hashed downloaded files and ran exact verifier; C did not itself call Drive. Verifier cloud-origin flag remainsFalse by design.','source_tar_bytes':archive['bytes'],'source_tar_sha256':archive['sha256'],'verified_member_bytes':member['bytes'],'verified_member_sha256':member['sha256'],'exact_nsmtime':member['mtime_ns'],'fresh_file_nlink':st.st_nlink,'receipt':str(receipt),'receipt_sha256':sha(receipt),'verifier_sha256':vhash,'transport_sha256':mhash,'Parquet_footer_rows':pf.metadata.num_rows,'physical_read_scope':{'row_groups':[0],'batch_rows':3,'columns':columns,'internal_codec_decode_row_count_measured':False,'returned_rows':len(rb)},'Decimal256_fields':values,'D_subset_gate':subset,'D_complete_inventory_count':len(full),'D_complete_inventory_refused':full_denial,'full_dependency_restore':False,'strict_PIT_or_factor_acceptance':False,'SQL_cast_to_DOUBLE':False,'factor_label_IC_effects':0,'source_raw_oldZIP_reads':0}
(H/'cloud_sample_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:report[k]for k in ['status','source_tar_bytes','verified_member_bytes','exact_nsmtime','fresh_file_nlink','Parquet_footer_rows','D_complete_inventory_count','full_dependency_restore']},ensure_ascii=False,indent=2))
