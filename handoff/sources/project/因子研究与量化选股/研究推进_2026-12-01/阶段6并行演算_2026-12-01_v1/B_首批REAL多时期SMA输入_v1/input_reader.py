"""REAL prepared-input QA reader only. No factor calculation capability.
Root QA roots are explicit pinned controller metadata, never executor-H-only.
"""
from pathlib import Path
import hashlib,json
import pyarrow.parquet as pq
import prepare_input as prep
H=Path(__file__).resolve().parent;CTL=prep.CTL
POLICY=H/'real_input_policy.json'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def checked(b,max_bytes=1048576):
 p=Path(b['path']).resolve()
 if p.stat().st_size>max_bytes:raise ValueError('INPUT_QA_FILE_BUDGET')
 raw=p.read_bytes()
 if len(raw)!=b['bytes']or hashlib.sha256(raw).hexdigest()!=b['sha256']:raise ValueError('INPUT_QA_PIN_DRIFT')
 return p

def authorize_paths(policy_binding,*,manifest_binding,root_authorization=None,packet_override=None,output_root=None,purpose='independent_input_QA'):
 if purpose!='independent_input_QA':raise ValueError('PREPARATION_RECEIPT_DOES_NOT_AUTHORIZE_FACTOR_OUTPUTS')
 if Path(policy_binding['path']).resolve()!=POLICY.resolve():raise ValueError('TRUSTED_REAL_QA_POLICY_REQUIRED')
 policy=json.loads(checked(policy_binding).read_text())
 if policy['version']!='REAL_SMA_INPUT_QA_POLICY_V1'or policy['origin']!='REAL'or policy['factor_output_permission']is not False or policy['read_authorization']!=prep.AUTH_PIN or policy['native_ids']!=prep.IDS or policy['signals']!=prep.SIGNALS:raise ValueError('REAL_INPUT_SCOPE_MISMATCH')
 if manifest_binding!=policy['input_manifest']:raise ValueError('EXACT_FROZEN_INPUT_MANIFEST_REQUIRED')
 manifest=json.loads(checked(manifest_binding).read_text())
 if manifest['origin']!='REAL'or manifest['schema']!='REAL_SUPPLIED_FINITE_INPUT_V1'or manifest['rows']!=747 or manifest['native_ids']!=prep.IDS or manifest['signals']!=prep.SIGNALS or manifest['read_authorization']!=prep.AUTH_PIN:raise ValueError('EXACT_REAL_MANIFEST_SCOPE')
 input_roots=[Path(policy['producer_input_root']).resolve()];output_roots=[Path(policy['producer_output_root']).resolve()]
 if root_authorization is not None:
  auth_path=Path(root_authorization['path']).resolve()
  if auth_path.parent!=CTL.resolve()or not auth_path.name.endswith('.json'):raise ValueError('PINNED_CONTROLLER_QA_ROOT_RECEIPT_REQUIRED')
  auth=json.loads(checked(root_authorization).read_text())
  if auth.get('status')!='CONTROLLER_AUTHORIZE_REAL_PREPARED_INPUT_QA_ROOTS'or auth.get('origin')!='REAL'or auth.get('purpose')!='independent_input_QA'or auth.get('prep_authorization')!=prep.AUTH_PIN or auth.get('input_manifest')!=manifest_binding or auth.get('reader_code_sha256')!=sha(__file__)or auth.get('policy_sha256')!=policy_binding['sha256']or auth.get('allow_factor_outputs')is not False:raise ValueError('ROOT_QA_RECEIPT_SCOPE_OR_CODE_MISMATCH')
  for kind in ['input','output']:
   roots=auth.get('approved_'+kind+'_roots')
   if not isinstance(roots,list)or not roots:raise ValueError('EXPLICIT_REAL_QA_ROOTS_REQUIRED')
   resolved=[]
   for value in roots:
    p=Path(value)
    if not p.is_absolute()or p.resolve()!=p or not(p==input_roots[0]or p.parent==CTL.resolve()):raise ValueError('ONLY_EXACT_PRODUCER_OR_CONTROLLER_QA_CHILD_ROOT')
    resolved.append(p)
   if kind=='input':input_roots=resolved
   else:output_roots=resolved
 packet=packet_override or manifest['packet'];p=Path(packet['path']).resolve()
 if packet['bytes']!=manifest['packet']['bytes']or packet['sha256']!=manifest['packet']['sha256']:raise ValueError('RELOCATION_MUST_PRESERVE_EXACT_REAL_PACKET_BYTES')
 if not any(p.is_relative_to(root)for root in input_roots):raise ValueError('REAL_INPUT_ROOT_NOT_APPROVED')
 if output_root is not None:
  out=Path(output_root).resolve()
  if not any(out.is_relative_to(root)for root in output_roots):raise ValueError('REAL_QA_OUTPUT_ROOT_NOT_APPROVED')
 return policy,manifest,packet

def read_input(manifest_binding,*,policy_binding,root_authorization=None,packet_override=None,output_root=None,purpose='independent_input_QA'):
 policy,manifest,packet=authorize_paths(policy_binding,manifest_binding=manifest_binding,root_authorization=root_authorization,packet_override=packet_override,output_root=output_root,purpose=purpose)
 # Full exact unchanged Stage5 source/role + original preparation-only authority before packet hash/decode.
 _,_,_,_,_,_,guard=prep.preflight()
 path=checked(packet);table=pq.read_table(path)
 if table.num_rows!=747 or table.schema.names!=prep.COLUMNS:raise ValueError('REAL_INPUT_PACKET_SHAPE')
 return table,dict(status='PASS_REAL_INPUT_QA_READ_NOT_FACTOR_OR_INPUT_SIGNOFF',origin='REAL',rows=747,guard=guard,packet=packet,policy_binding=policy_binding,root_authorization=root_authorization,packet_content_hash_and_decode_after_guards=True,original_matrix_or_source_reads=0,factor_outputs=0,writes=0)
