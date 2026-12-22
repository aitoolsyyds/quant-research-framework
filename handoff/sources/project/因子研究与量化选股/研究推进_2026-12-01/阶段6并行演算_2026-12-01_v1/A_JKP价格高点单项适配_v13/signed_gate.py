"""Explicit controller-receipt hash binding; no cryptographic signature is claimed."""
from pathlib import Path
import hashlib,json,sys,importlib.util
from dataclasses import asdict
H=Path(__file__).resolve().parent
class GateError(ValueError):pass
class SignedGate:
 def __init__(self):
  self.contract=json.loads((H/'contract.json').read_text());self.receipt_pin=self.contract['receipt'];self.payload_reads=0;self.trace=[]
 def authorize(self,request,receipt_sha256):
  c=self.contract;p=Path(self.receipt_pin['path'])
  if receipt_sha256!=self.receipt_pin['sha256']:raise GateError('RECEIPT_PIN_REJECT')
  if p.stat().st_size!=self.receipt_pin['bytes']or hashlib.sha256(p.read_bytes()).hexdigest()!=receipt_sha256:raise GateError('RECEIPT_BYTES_REJECT')
  receipt=json.loads(p.read_text())
  if receipt['status']!='CONTROLLER_ADOPTED_SINGLE_PRCHIGH_SPLIT_CLOSE_ROLE_DELTA_FIXED_NUMERIC_ONLY':raise GateError('RECEIPT_NOT_ADOPTED')
  if set(request)!=set(c['request']):raise GateError('REQUEST_KEYS_REJECT')
  for k,v in c['request'].items():
   if json.dumps(request[k],sort_keys=True,allow_nan=False)!=json.dumps(v,sort_keys=True,allow_nan=False):raise GateError('REQUEST_'+k.upper()+'_REJECT')
  for b in c['input_pins']:
   q=Path(b['path'])
   if q.stat().st_size!=b['bytes']or hashlib.sha256(q.read_bytes()).hexdigest()!=b['sha256']:raise GateError('DEPENDENCY_PIN_REJECT')
  # Original qualification is queried honestly on its frozen field, then the per-ID delta.
  source=Path(c['stage5_reader']);sys.path.insert(0,str(source.parent));spec=importlib.util.spec_from_file_location('prchigh_original_stage5',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity()
  if identity!=request['registry_identity']:raise GateError('REGISTRY_IDENTITY_REJECT')
  original=reader.read_for_use(request['source_id'],request['role'],purpose=request['purpose'],**identity,binding={'fields':[c['original_registered_field']]},stage5_approval=c['stage5_approval'])
  if not original.allowed:raise GateError('ORIGINAL_ROLE_QUALIFICATION_REJECT:'+original.code)
  frozen_new_field=reader.check_use(request['source_id'],request['role'],purpose=request['purpose'],**identity,binding={'fields':[request['field']]},stage5_approval=c['stage5_approval'])
  if frozen_new_field.allowed:raise GateError('UNEXPECTED_ORIGINAL_REGISTRY_CHANGED')
  evidence={'original_role_qualification':asdict(original),'original_new_field_still_rejected':asdict(frozen_new_field),'controller_delta':self.receipt_pin,'request':request,'before_lineage_payload_read':True};self.trace.append(evidence);return evidence
 def read(self,request,receipt_sha256):
  evidence=self.authorize(request,receipt_sha256);b=request['input'];p=Path(b['path'])
  if p.stat().st_size!=b['bytes']:raise GateError('INPUT_SIZE_REJECT')
  self.payload_reads+=1;raw=p.read_bytes()
  if hashlib.sha256(raw).hexdigest()!=b['sha256']:raise GateError('INPUT_SHA_BEFORE_DECODE_REJECT')
  data=json.loads(raw)
  if data['packet']['sha256']!=request['packet_sha256']:raise GateError('PACKET_SNAPSHOT_REJECT')
  return data,evidence
