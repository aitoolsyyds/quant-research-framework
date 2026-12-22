"""Only control/bootstrap read probe: all641 real payload paths denied before guard."""
from pathlib import Path
import sys,json,importlib.util,os,resource,time
from dataclasses import asdict
import pyarrow
from qa_runtime import Meter,read_pin,put
P=Path(__file__).resolve().parent;V2=P.parent/'preparation_v2';root=P/'metadata_probe_attempt2';root.mkdir(exist_ok=False);start=time.monotonic();meta=V2/'input_whitelist_641.json';raw=meta.read_bytes();white=json.loads(raw);ctrlraw=(V2/'control_whitelist.json').read_bytes();ctrl=json.loads(ctrlraw)
m=Meter(dict(payload=0,control=536870912,checkpoint=1048576,combined=537919488),root,[q['path']for q in white['files']],ctrl['calendar']['path']);m.charge('control',len(raw)+len(ctrlraw),meta,'explicit_pre_audit_metadata')
loaded=set()
for mod in list(sys.modules.values()):
 f=getattr(mod,'__file__',None)
 if f:
  p=Path(f).resolve()
  if p.is_file():loaded.add(p)
for f in loaded:m.charge('control',f.stat().st_size,f,'conservative_preloaded_module_file_size')
sys.addaudithook(m.audit)
try:
 for q in ctrl['support_pins']:read_pin(q)
 c=json.loads(read_pin(ctrl['source_contract']));old=json.loads(Path(c['v16_contract']).read_bytes());p=Path(old['stage5_reader']);sys.path.insert(0,str(p.parent));spec=importlib.util.spec_from_file_location('_independent_actual_Stage5_probe',p);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);reader=module.Stage5Reader();identity=reader.guard_identity();dec=[]
 for sid,role,fields in old['original_qualifications']:
  if sid!=c['source_id']:continue
  d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=old['stage5_approval']);assert d.allowed;dec.append(asdict(d))
 assert len(dec)==1 and m.payloadopens=={} and m.used['payload']==0
 result=dict(status='PASS_METADATA_ONLY_REAL_STAGE5_ROLE_PROBE',PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,guards=dec,IO=m.report(),real_payload_hash_decode_opens=0,preloaded_module_policy='full file size conservative charge, not measured OS loader bytes',unmeasured='dependent dylib physical OS paging outside Python audit not claimed measured; count Python-visible logical file opens and conservatively preloaded modules')
 put(root/'result.json',result,m);print(json.dumps({k:v for k,v in result.items()if k!='IO'},ensure_ascii=False),flush=True);print('CONTROL_BYTES',m.used['control'],flush=True)
finally:m.active=False
