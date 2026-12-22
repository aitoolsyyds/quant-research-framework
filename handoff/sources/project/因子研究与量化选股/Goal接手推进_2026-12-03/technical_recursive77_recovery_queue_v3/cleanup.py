"""Only new exact canonical members after actual lossless cold0; failed originals retained."""
from pathlib import Path

def remove_new(scope,result,chain,A):
 scope=Path(scope).resolve();receipt=scope/'NEW_RAW_CLEANUP.json'
 if receipt.exists():
  previous=A.doc(receipt);assert previous['cold_native']==chain and previous['storage_result']==A.pin(scope/'STORAGE_RESULT.json')
  assert previous['cold_commits']==[g['commit']for g in result['groups']]
  for ref in previous['removed_new_raw']:assert not Path(ref['path']).exists(),'DELETED_NEW_RAW_REAPPEARED'
  for ref in previous['retained_original_failed_raw']:A.checked(ref)
  return A.pin(receipt)
 # Caller establishes exact argv/identity/native0/gone and all commit/table pins.
 assert set(chain)=={'compute','storage'}
 for kind in chain:
  l=A.doc(A.checked(chain[kind]['launch']));e=A.doc(A.checked(chain[kind]['exit']));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']
 sources=[g['canonical_source']for g in result['groups']];assert len({r['path']for r in sources})==len(sources)
 removed=[];retained=[];root=scope/'canonical'
 for ref in sources:
  path=A.checked(ref);assert path==Path(ref['path']).resolve()
  if path.is_relative_to(root):removed.append(ref)
  else:
   allowed={g['spool']['path']:g['spool']for g in A.inspection()['groups']};assert allowed.get(str(path))==ref,'ONLY_EXACT_OLD_FAILED_SOURCE_ALLOWED';retained.append(ref)
 # Metadata records canonical/raw-bit hashes, READY files, actual cold0 tables and receipts persist.
 # Verify every reference before the first unlink; no deletion of V1/V2 output.
 A.save(scope/'NEW_RAW_CLEANUP_INTENT.json',dict(status='LOSSLESS_COLD0_VERIFIED_BEFORE_NEW_RAW_UNLINK',removed_new_raw=removed,retained_original_failed_raw=retained,cold_native=chain,storage_result=A.pin(scope/'STORAGE_RESULT.json'),cold_commits=[g['commit']for g in result['groups']]))
 for ref in removed:Path(ref['path']).unlink()
 intent=A.doc(scope/'NEW_RAW_CLEANUP_INTENT.json');intent['status']='ONLY_NEW_CANONICAL_REMOVED_AFTER_NATIVE_LOSSLESS_COLD0';return A.save(receipt,intent)
