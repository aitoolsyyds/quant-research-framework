"""Actual path open instrumentation; REAL buffer read and metadata refusal tripwire."""
from pathlib import Path
from unittest.mock import patch
import builtins,io,json,math
import input_reader_buffer as reader
H=Path(__file__).resolve().parent;deps=reader.DEPENDENCIES;policy_binding=json.loads(Path(deps['real_input_policy_binding.json']['path']).read_text());policy=json.loads(Path(policy_binding['path']).read_text());mp=policy['input_manifest'];m=json.loads(Path(mp['path']).read_text());packet=Path(m['packet']['path']).resolve();matrix=Path(m['matrix_source']['path']).resolve();opens=[];original=io.open;original_builtins=builtins.open

def watched(fn):
 def op(file,*args,**kwargs):
  if isinstance(file,(str,bytes,Path)):
   p=Path(file).resolve()
   if p==matrix:raise RuntimeError('ORIGINAL_MATRIX_REOPEN_NOT_AUTHORIZED')
   if p==packet:opens.append(str(p))
  return fn(file,*args,**kwargs)
 return op
with patch.object(io,'open',watched(original)),patch.object(builtins,'open',watched(original_builtins)):
 table,receipt=reader.read_input(mp,policy_binding=policy_binding)
assert len(opens)==1 and table.num_rows==747 and table['close'].null_count==0
assert sum(math.isnan(x)for x in table['close'].to_pylist())==380
checks=[dict(test='actual_REAL_same_buffer_SHA_Arrow',status='PASS',observed_packet_opens=len(opens),receipt=receipt)]
opens.clear()
with patch.object(io,'open',watched(original)),patch.object(builtins,'open',watched(original_builtins)):
 for label,kw in [('wrong_purpose',dict(purpose='stage6_numeric_validation')),('unapproved_output_root',dict(output_root=reader.base.CTL/'unapproved_REAL_buffer_QA_v1'))]:
  try:reader.read_input(mp,policy_binding=policy_binding,**kw)
  except ValueError as e:checks.append(dict(test=label,status='PASS',error=str(e),packet_opens=len(opens)))
  else:raise AssertionError('UNEXPECTED_ACCEPT')
  assert not opens
(H/'test_result.json').write_text(json.dumps(dict(status='PASS_LOCAL_REAL_BUFFER_QA_PENDING_CONTROLLER',checks=checks,original_matrix_reads=0,new_factor_outputs=0,external_QA_root_invocation='controller receipt must additionally bind buffer_reader_code_sha256; not claimed by these local tests'),ensure_ascii=False,indent=2)+'\n');print('PASS_BUFFER_QA',len(checks))
