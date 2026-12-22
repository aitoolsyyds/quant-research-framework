"""Single-package real cloud restoration through exact approved verifier bytes."""
import sys,json,hashlib,subprocess
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
ARCHIVE=P.parents[1]
CONTROL=ARCHIVE/'B_Drive上传与核验/recovery_control_v1/restore_from_drive/tree/因子研究与量化选股/研究数据/研究清洗云端归档_2026-12-01_v1/A_有效数据归档'
CODE=CONTROL/'verifier/restore_transport_v2.py';MANIFEST=CONTROL/'transport_chunks_v1/transport_manifest.json'
CODE_SHA='8c138071fa46c2e43ec410a39e3ed72e6d8b43e815f52283aa455223e3919d2b';MANIFEST_SHA='31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb'
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  while b:=f.read(4*1024**2):h.update(b)
 return h.hexdigest()
def write(name,x):(P/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
assert sha(CODE)==CODE_SHA and sha(MANIFEST)==MANIFEST_SHA
m=json.loads(MANIFEST.read_text());spec=next(x for x in m['packages']if x['package_id']=='shared__contracts_runtime__001')
assert spec['original_sha256']=='c42c1171fd85c2ae6e59c10573c4496dc8665996243706cae48258cd5c732ae4' and spec['original_bytes']==86579200
provenance=json.loads((P/'download_provenance.json').read_text())
expected={x['name']:x for x in spec['chunks']};expected['shared__contracts_runtime__001.json']={'bytes':45872,'sha256':spec['original_receipt_sha256']}
for f in provenance['files']:
 assert f['metadata']['parent_ids']==['1CHxbXD3GWHrGb0NsH16Lb5EvqSRSpHWW']
 assert f['metadata']['title']==f['name'] and int(f['metadata']['size'])==f['bytes']
 assert f['bytes']==expected[f['name']]['bytes'] and f['sha256']==expected[f['name']]['sha256']
 assert Path(f['local_path']).stat().st_nlink==1
assert len(provenance['files'])==3
write('input_bindings.json',{'status':'CLOUD_OBJECT_HASHES_MATCH_ACCEPTED_CONTROL','code':{'path':str(CODE),'sha256':CODE_SHA},'transport_manifest':{'path':str(MANIFEST),'sha256':MANIFEST_SHA},'package_id':spec['package_id'],'original_bytes':spec['original_bytes'],'original_sha256':spec['original_sha256'],'original_receipt_sha256':spec['original_receipt_sha256'],'download_provenance_sha256':sha(P/'download_provenance.json')})
root=P/'restored_project';receipt=P/'verified_partial_extraction.json'
if root.exists()or receipt.exists():raise FileExistsError('never reuse restoration root or receipt')
cmd=[sys.executable,'-B',str(CODE),'extract','--transport-manifest',str(MANIFEST),'--transport-manifest-sha256',MANIFEST_SHA,'--package-id',spec['package_id'],'--original-receipt',str(P/'objects/shared__contracts_runtime__001.json'),'--original-receipt-sha256',spec['original_receipt_sha256'],'--objects-dir',str(P/'objects'),'--project-root',str(root),'--output-receipt',str(receipt),'--work-dir',str(P/'work')]
start=datetime.now(timezone.utc).isoformat()
with (P/'verifier_stdout.log').open('x')as log:
 process=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
 event={'status':'RUNNING','command':cmd,'pid':process.pid,'start_utc':start,'code_sha256':CODE_SHA,'transport_manifest_sha256':MANIFEST_SHA}
 write('command_execution.json',event);rc=process.wait();event.update(status='EXIT_0'if rc==0 else'FAILED_RETAINED',exit=rc,end_utc=datetime.now(timezone.utc).isoformat());write('command_execution.json',event)
if rc:raise SystemExit(rc)
r=json.loads(receipt.read_text());assert len(r['files'])==66 and r['coverage']['status']=='PARTIAL_PACKAGE_SET'
# Independent postcheck from extracted byte files, no local source reads/imports.
for f in r['files']:
 dest=root/f['relative'];st=dest.stat();assert st.st_nlink==1 and st.st_size==f['bytes']and st.st_mtime_ns==f['mtime_ns']and sha(dest)==f['sha256']
assert sha(Path(r['attempt'])/'reassembled.tar')==spec['original_sha256']
write('cloud_provenance.json',{'status':'PASS_SINGLE_PACKAGE_CLOUD_SPLIT_RESTORE','files':provenance['files'],'connector_account':provenance['account'],'connector_link_id':provenance['link_id'],'package_id':spec['package_id'],'source_policy':'ONLY_THREE_CLOUD_OBJECT_BYTES_AND_PREVIOUSLY_CLOUD_DOWNLOADED_ACCEPTED_CONTROL','original_tar_bytes':spec['original_bytes'],'original_tar_sha256':spec['original_sha256'],'original_receipt_sha256':spec['original_receipt_sha256'],'code_sha256':CODE_SHA,'transport_manifest_sha256':MANIFEST_SHA,'partial_receipt_path':str(receipt),'partial_receipt_sha256':sha(receipt),'actual_download_origin_established_by':'download_provenance.json plus exact IDs/account/metadata and streamed local SHA comparisons','verifier_actual_cloud_origin_verified_field':False,'verifier_field_explanation':'generic verifier itself makes no provider-origin assertion; separate real connector download evidence is bound here, frozen receipt not edited','extracted_members':66,'independent_postcheck_members':66,'mtime_ns_exact':True,'final_independent_file_nlink':1,'no_local_source_hardlinks_or_filling':True,'scope':'1/85 packages; not D full4569 dependencies; no DB/current14 restoration claim','factor_values_or_returns_computed':False,'URLs_saved':False,'uploads_or_acl_changes':False})
print(json.dumps({'status':'PASS_SINGLE_PACKAGE_CLOUD_SPLIT_RESTORE','members':66,'exit':rc,'tar_bytes':spec['original_bytes']}))
