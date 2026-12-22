"""C independent local archive extraction and D subset/full-denial check."""
from pathlib import Path
import hashlib,importlib.util,json,subprocess,sys,datetime
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
BASE=H.parent.parent
A=BASE/'A_有效数据归档';D=BASE/'D_数据库恢复准备'
V=A/'verifier/restore_transport_v2.py';M=A/'transport_chunks_v1/transport_manifest.json'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
expected_code='8c138071fa46c2e43ec410a39e3ed72e6d8b43e815f52283aa455223e3919d2b'
expected_manifest='31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb'
assert sha(V)==expected_code and sha(M)==expected_manifest
spec=next(p for p in json.loads(M.read_text())['packages']if p['package_id']=='descriptions__facts__001')
attempt=H/'actual_local_descriptions_v1'
if attempt.exists():raise FileExistsError('preserve prior attempt')
attempt.mkdir();root=attempt/'project';receipt=attempt/'verified_extraction.json'
command=[sys.executable,'-B',str(V),'extract','--transport-manifest',str(M),'--transport-manifest-sha256',expected_manifest,'--package-id',spec['package_id'],'--original-receipt',spec['original_receipt_path'],'--original-receipt-sha256',spec['original_receipt_sha256'],'--objects-dir',str(Path(spec['objects'][0]['path']).parent),'--project-root',str(root),'--output-receipt',str(receipt),'--work-dir',str(attempt/'work')]
run=subprocess.run(command,text=True,capture_output=True)
(attempt/'execution.json').write_text(json.dumps({'argv':command,'exit':run.returncode,'stdout':run.stdout,'stderr':run.stderr},ensure_ascii=False,indent=2)+'\n');assert run.returncode==0,run.stderr
r=json.loads(receipt.read_text());assert r['status']=='VERIFIED_EXTRACTION' and r['actual_cloud_origin_verified']is False and r['coverage']['status']=='PARTIAL_PACKAGE_SET' and r['coverage']['verified_package_count']==1
original=json.loads(Path(spec['original_receipt_path']).read_text());expected={e['restore_relative_path']:e for e in original['members']};checks=[]
for e in r['files']:
    p=root/e['relative'];ref=expected[e['relative']];st=p.stat();source=Path(ref['source_path']).stat()
    assert sha(p)==e['sha256']==ref['sha256'] and st.st_size==ref['bytes']
    assert st.st_mtime_ns==e['mtime_ns']==ref['mtime_ns'] and st.st_nlink==1
    assert (st.st_dev,st.st_ino)!=(source.st_dev,source.st_ino)
    checks.append({'relative':e['relative'],'bytes':st.st_size,'sha256':e['sha256'],'mtime_ns':st.st_mtime_ns,'new_inode_not_original':True,'nlink':st.st_nlink})
loader=importlib.util.spec_from_file_location('C_pinned_D_restore_verifier2',D/'restore.py');module=importlib.util.module_from_spec(loader);loader.loader.exec_module(module)
assert sha(D/'restore.py')=='8642359dad21b25a82d0a8bb13992da778c6a824ce90148a5924f055949ed9dd'
required=[{'source':'LOCAL_REFERENCE_NOT_READ_BY_D','relative':e['relative'],'bytes':e['bytes'],'mtime_ns':e['mtime_ns'],'sha256':e['sha256']}for e in r['files']]
subset=module.verify_input_set(required,root,False,r)
# Reuse D exact declared full input inventory. Partial receipt must not grant it.
full=module.inventory(json.loads((A/'closure_manifest_v2.json').read_text()),json.loads((D/'dependency_manifest.json').read_text()))
try:module.verify_input_set(full,root,False,r);raise AssertionError('partial archive falsely admitted full D inputs')
except RuntimeError as ex:full_denial=str(ex);assert 'missing or size changed:'in full_denial
assert sha(V)==expected_code and sha(M)==expected_manifest
report={'status':'PASS_REAL_LOCAL_MEMBER_EXTRACTION_EXACT_NS_AND_D_INTERFACE','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'script_sha256':expected_code,'transport_manifest_sha256':expected_manifest,'actual_command':command,'exit':run.returncode,'package_id':spec['package_id'],'source_tar_bytes':spec['original_bytes'],'source_tar_sha256':spec['original_sha256'],'receipt_path':str(receipt),'receipt_sha256':sha(receipt),'members':checks,'D_subset_accepted':subset,'D_full_inventory_count':len(full),'D_full_inventory_rejected':full_denial,'partial_not_whole_data_ready':True,'cloud_origin_verified':False,'source':'LOCAL_ALREADY_SIGNED_TAR_NOT_DRIVE_DOWNLOAD','factor_label_effects':0}
(H/'actual_local_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(report,ensure_ascii=False,indent=2))
