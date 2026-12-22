"""Artificial integrity boundary tests. No paid rows."""
import json,tempfile,hashlib,os
from pathlib import Path
import restore
P=Path(__file__).resolve().parent
results=[]
def fail(name,fn):
 try:fn()
 except (RuntimeError,ValueError)as e:results.append({'test':name,'status':'PASS_REJECTED','error':str(e)});return
 raise AssertionError('accepted '+name)
with tempfile.TemporaryDirectory(dir=P)as tmp:
 root=Path(tmp);src=root/'x.json';src.write_text('{"x":1}');good=restore.digest(src);st=src.stat();f={'source':str(src),'relative':'x.json','bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':good}
 restore.verify_input_set([f],None,True);results.append({'test':'valid_small_input','status':'PASS'})
 src.write_text('{"x":2}');os.utime(src,ns=(st.st_mtime_ns,st.st_mtime_ns));fail('same_size_wrong_hash_rejected_before_migration',lambda:restore.verify_input_set([f],None,True))
 fail('no_verified_extraction_receipt',lambda:restore.verify_input_set([],root,False))
 big=root/'payload.parquet';big.write_bytes(b'0'*(1024**2+1));g={'source':str(big),'relative':big.name,'bytes':big.stat().st_size,'sha256':restore.digest(big),'mtime_ns':big.stat().st_mtime_ns}
 receipt={'status':'VERIFIED_EXTRACTION','project_root':str(root),'files':[]}
 fail('large_member_missing_binding',lambda:restore.verify_input_set([g],root,False,receipt))
 receipt['files']=[{'relative':big.name,'bytes':g['bytes'],'sha256':g['sha256'],'member_verified':True,'package_sha256_verified':True,'package_sha256':'a'*64}]
 restore.verify_input_set([g],root,False,receipt);results.append({'test':'synthetic_explicit_verified_member_contract','status':'PASS_CONTRACT_ONLY_NOT_REAL_ARCHIVE'})
 receipt['files'][0]['sha256']='b'*64;fail('member_wrong_expected_hash',lambda:restore.verify_input_set([g],root,False,receipt))
 fail('archive_path_escape',lambda:restore.verify_input_set([dict(g,relative='../x')],root,True))
(P/'input_binding_fixture_results.json').write_text(json.dumps({'status':'PASS','checks':len(results),'results':results,'cloud_actual_proof':False},ensure_ascii=False,indent=2)+'\n');print('PASS',len(results))
