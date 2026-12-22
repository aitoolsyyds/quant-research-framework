from pathlib import Path
import tempfile,hashlib,json
import recovery
H=Path(__file__).resolve().parent;original_H=recovery.H;checks=[]
with tempfile.TemporaryDirectory(prefix='public_only_',dir=H)as tmp:
 root=Path(tmp);owned=root/'owned';owned.mkdir();recovery.H=owned;source=root/'artificial_source.json';raw=b'X'*589158;source.write_bytes(raw);ref=dict(path=str(source),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest());extra=dict(new_permission=dict(cumulative_source_plus_committed_buffer_read_cap=2097152))
 try:
  a,_,_,state=recovery.acquire(ref,extra);assert a==raw and state['verified_copy_committed']and (owned/'accepted_verified_buffer.bin').exists();checks.append('owned copy committed beforecallerparse')
  # DeliberatebadJSON proves committedcopy survivesparsefailure.
  try:json.loads(a)
  except ValueError:checks.append('parsefailurepreservesverifiedcopy')
  source.unlink();b,_,_,state=recovery.acquire(ref,extra,resume=True);assert b==raw and state['owned_copy_reads']==1 and state['cumulative_source_plus_copy_reads']==1767474;checks.append('recoverywithoutoriginalusesonlyownedcopy')
  try:recovery.acquire(ref,extra,resume=True)
  except ValueError as e:assert 'CAP'in str(e);checks.append('caprejectsbeforeadditionalcopyopen')
  else:raise AssertionError('capnotchecked')
  try:recovery.acquire(ref,extra,resume=False)
  except ValueError:checks.append('source_reopen_denied')
  else:raise AssertionError('source reopened')
 finally:recovery.H=original_H
(H/'recovery_tests.json').write_text(json.dumps(dict(status='PASS_PUBLIC_RECOVERY_FIXTURE',checks=checks,actual_old_source_reads=0,actual_paid_payload_reads=0),indent=2)+'\n');print('PASS5public recovery checks,0paidpayload')
