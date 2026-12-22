"""Addendum: one packet open -> same buffer SHA -> Arrow decode; no factor math."""
from pathlib import Path
import hashlib,importlib.util,json,sys
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent
DEPENDENCIES=json.loads((H/'dependencies.json').read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load_exact(name,binding):
 p=Path(binding['path']);assert p.stat().st_size==binding['bytes']and sha(p)==binding['sha256'],'BASE_CODE_BINDING_DRIFT'
 spec=importlib.util.spec_from_file_location(name,p);module=importlib.util.module_from_spec(spec);sys.modules[name]=module;spec.loader.exec_module(module);return module
prep=load_exact('_REAL747_exact_preparation',DEPENDENCIES['prepare_input.py'])
# The frozen base imports prepare_input by name. Bind its exact module during import,
# restore caller namespace afterwards; the base object retains the correct reference.
_prior=sys.modules.get('prepare_input');sys.modules['prepare_input']=prep
try:base=load_exact('_REAL747_exact_legacy_QA_gate',DEPENDENCIES['input_reader.py'])
finally:
 if _prior is None:sys.modules.pop('prepare_input',None)
 else:sys.modules['prepare_input']=_prior

def read_input(manifest_binding,*,policy_binding,root_authorization=None,packet_override=None,output_root=None,purpose='independent_input_QA'):
 # Existing root authorization continues to pin base reader. New active buffer code
 # has an additional explicit pin. Both are required for outside-producer QA roots.
 if root_authorization is not None:
  p=Path(root_authorization['path']).resolve()
  if p.parent!=base.CTL.resolve()or not p.name.endswith('.json'):raise ValueError('PINNED_CONTROLLER_QA_ROOT_RECEIPT_REQUIRED')
  obj=json.loads(base.checked(root_authorization).read_text())
  if obj.get('buffer_reader_code_sha256')!=sha(__file__):raise ValueError('BUFFER_READER_CODE_BINDING_REQUIRED')
 policy,manifest,packet=base.authorize_paths(policy_binding,manifest_binding=manifest_binding,root_authorization=root_authorization,packet_override=packet_override,output_root=output_root,purpose=purpose)
 _,_,_,_,_,_,guard=prep.preflight()
 table,buffer_io=decode_verified_packet(packet)
 return table,dict(status='PASS_ONE_BUFFER_REAL_INPUT_QA_READ_NOT_FACTOR_OR_ROOT_INPUT_SIGNOFF',origin='REAL',rows=747,guard=guard,packet=packet,policy_binding=policy_binding,root_authorization=root_authorization,base_gate=DEPENDENCIES['input_reader.py'],buffer_reader_code_sha256=sha(__file__),packet_source_open_calls=buffer_io['packet_source_open_calls'],packet_file_returned_bytes=buffer_io['packet_file_returned_bytes'],hash_input_is_same_buffer_as_Arrow=True,packet_hash_and_decode_after_all_guards=True,original_matrix_or_cache_reads=0,factor_outputs=0,writes=0)

def decode_verified_packet(packet):
 """Byte primitive only: caller must complete its actual purpose/scope/role guards.
 Reused by separately authorized REAL numeric entry; this function grants no use.
 """
 path=Path(packet['path']).resolve();size=path.stat().st_size
 if size>1048576 or size!=packet['bytes']:raise ValueError('REAL_PACKET_SIZE_BUDGET')
 with path.open('rb')as f:raw=f.read(size+1)
 if len(raw)!=size or hashlib.sha256(raw).hexdigest()!=packet['sha256']:raise ValueError('REAL_PACKET_PIN_DRIFT')
 table=pq.read_table(pa.BufferReader(raw))
 if table.num_rows!=747 or table.schema.names!=prep.COLUMNS:raise ValueError('REAL_INPUT_PACKET_SHAPE')
 return table,dict(packet_source_open_calls=1,packet_file_returned_bytes=len(raw),same_buffer_SHA_Arrow=True)
