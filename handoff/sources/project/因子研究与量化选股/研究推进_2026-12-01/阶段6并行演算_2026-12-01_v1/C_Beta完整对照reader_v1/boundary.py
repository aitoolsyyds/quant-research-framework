"""Exact compare-only receipt plus read-only Stage5 lineage guard. No numeric inputs."""
from pathlib import Path
import importlib.util,json,hashlib,sys,os
from dataclasses import asdict
HERE=Path(__file__).resolve().parent

def load(pin,name):
 p=Path(pin['path']);raw=p.read_bytes()
 if len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']:raise ValueError('CODE_PIN_MISMATCH')
 spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;exec(compile(raw,str(p),'exec'),m.__dict__);return m

def authority_check(auth,config,ready,config_sha):
 if auth.get('status')!='CONTROLLER_AUTHORIZE_C_BETA_COMPARE_ONLY_V1':raise ValueError('PLAN_OR_OTHER_PHASE_NOT_COMPARISON_AUTHORITY')
 required=dict(code_manifest=ready['manifest'],config_sha256=config_sha,payload_whitelist=config['payload_whitelist'],scope=config['scope'],caps=config['caps'],independent_answer_manifest=config['independent_answer_manifest'],D28_handoff_manifest=config['D28_handoff_manifest'])
 for k,v in required.items():
  if auth.get(k)!=v:raise ValueError('EXACT_COMPARE_BINDING:'+k)
 if auth.get('new_formula_computation_allowed')is not False or auth.get('effectiveness_allowed')is not False:raise ValueError('COMPARE_ONLY_NO_EFFECTS_SCOPE')

def meter_class(runtime):
 class ComparisonMeter(runtime.Meter):
  def set_boundaries(self,forbidden_roots,control_paths):
   self.forbidden_roots=[Path(p).resolve()for p in forbidden_roots];self.allowed_control={str(Path(p).resolve())for p in control_paths}
  def audit(self,event,args):
   if self.active and event=='open'and isinstance(args[0],(str,bytes)):
    p=Path(os.fsdecode(args[0])).resolve();mode=args[1];flags=args[2]or 0;write=(isinstance(mode,str)and any(x in mode for x in 'wax+'))or bool(flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND))
    if not write and any(p.is_relative_to(q)for q in getattr(self,'forbidden_roots',[]))and str(p)not in self.payloads and str(p)not in self.allowed_control:raise runtime.StopQA('UNAPPROVED_RESULT_OR_OLD_SOURCE_PATH')
   return super().audit(event,args)
 return ComparisonMeter

def real_stage5_lineage_guard(control,runtime,source_id):
 for pin in control['support_pins']:runtime.read_pin(pin)
 c=json.loads(runtime.read_pin(control['source_contract']));old=json.loads(Path(c['v16_contract']).read_bytes());entry=Path(old['stage5_reader']);sys.path.insert(0,str(entry.parent));spec=importlib.util.spec_from_file_location('_compare_actual_stage5_lineage',entry);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity();decisions=[]
 for sid,role,fields in old['original_qualifications']:
  if sid!=source_id:continue
  d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=old['stage5_approval']);decisions.append(asdict(d))
  if not d.allowed:raise ValueError('STAGE5_ORIGINAL_LINEAGE_ROLE_DENIED')
 if len(decisions)!=1:raise ValueError('ONE_ORIGINAL_BETA_ROLE_REQUIRED')
 return dict(decisions=decisions,meaning='Originalinputlineageguard, not yettyped/detailsnumericcomparison',payload_hash_decode_before_guard=0)
