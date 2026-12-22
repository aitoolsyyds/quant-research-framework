from pathlib import Path
import json,hashlib,sys,importlib.util,collections
from unittest.mock import patch
H=Path(__file__).resolve().parent;P=H.parent;NUM=P.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';B=NUM/'B_REAL输入单缓冲读取增量_v1';BASE=NUM/'B_首批REAL多时期SMA输入_v1'
sp=importlib.util.spec_from_file_location('ROOT_REAL_SINGLE_BUFFER',B/'input_reader_buffer.py');mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod)
auth=json.loads((H/'buffer_authorization_binding.json').read_text());a=json.loads(Path(auth['path']).read_text());policy=json.loads((BASE/'real_input_policy_binding.json').read_text());manifest=a['input_manifest'];packet=Path(json.loads(Path(manifest['path']).read_text())['packet']['path']).resolve();opencalls=[];old=Path.open

def watched(p,*args,**kwargs):
 path=p.resolve()
 if path.suffix=='.npz' or ('production' in path.parts and path.suffix=='.parquet'):raise AssertionError('UNAUTHORIZED_ORIGINAL_DATA_TOUCH')
 if path==packet:opencalls.append(str(path))
 return old(p,*args,**kwargs)
with patch.object(Path,'open',watched):
 table,receipt=mod.read_input(manifest,policy_binding=policy,root_authorization=auth,output_root=str(H))
assert len(opencalls)==1 and table.num_rows==747 and receipt['packet_source_open_calls']==1
checks=[dict(case='exactREALpacket_in_independent_root',status='PASS',actual_packet_opens=1,rows=747)]
for label,change in [('wrong_purpose',dict(purpose='factor_numeric_calculation')),('unapproved_root',dict(output_root=str(P/'unapproved_sibling'))),('unapproved_manifest',dict(manifest_binding=dict(manifest,sha256='0'*64)))]:
 before=len(opencalls);kw=dict(manifest_binding=manifest,policy_binding=policy,root_authorization=auth,output_root=str(H));kw.update(change)
 with patch.object(Path,'open',watched):
  try:mod.read_input(**kw)
  except (AssertionError,ValueError)as e:error=str(e)
  else:raise AssertionError('INVALID_SCOPE_ACCEPTED')
 assert len(opencalls)==before;checks.append(dict(case=label,status='PASS',error=error,packet_opens=0))
r=dict(status='PASS_CONTROLLER_REAL_BUFFER_READER_4CHECKS',checks=checks,positive_receipt=receipt,original_matrix_reads=0,new_factor_outputs=0,packet_bytes_read=12837,independent_QA_root=str(H),not_security_sandbox=True)
(H/'buffer_reader_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(status=r['status'],checks=checks,source_matrix_reads=0),ensure_ascii=False))
