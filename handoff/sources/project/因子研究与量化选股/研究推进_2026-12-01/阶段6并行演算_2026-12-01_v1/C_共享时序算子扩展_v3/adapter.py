"""Bound close-only daily adapter. Source-native finite value != clean input readiness."""
from pathlib import Path
from dataclasses import dataclass
import json,importlib.util,sys,math,hashlib
from kernels import qlib_series,formulaic_series
H=Path(__file__).resolve().parent
_REAL_VERIFIED_CAPABILITY=object()
@dataclass(frozen=True)
class ClosePacket:
 origin:str
 security_id:str
 dates:tuple
 closes:tuple
 availability:tuple
 values:tuple
 source_present:tuple
 masks:tuple
 ordinals:tuple
 snapshot:str
 model_id:str
 price_unit:str

class Calculator:
 def __init__(self):
  self.contract=json.loads((H/'contract.json').read_text())
  for b in self.contract['dependencies'].values():
   p=Path(b['path']);assert p.stat().st_size==b['bytes']and hashlib.sha256(p.read_bytes()).hexdigest()==b['sha256'],'BOUND_DEPENDENCY_CHANGED'
  path=Path(self.contract['dependencies']['v2_dispatcher']['path']);s=importlib.util.spec_from_file_location('frozen_v2_reuse',path);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);self.v2=m.Calculator();self.hh=self.v2.helpers
  self.qlib={v['source_id']+'|'+v['variant_key']:v for v in self.contract['qlib_variants']};self.formulaic={x['source_id']:x for x in self.contract['formulaic_specs']};self.guard_decisions=[]
 def calculate(self,source_id,variant_key,source_version,packet,*,input_frequency='daily',score_frequency='daily',_real_capability=None):
  if input_frequency!='daily'or score_frequency!='daily':raise ValueError('DAILY_INPUT_AND_SCORE_ONLY')
  v=self.qlib.get(source_id+'|'+variant_key);f=self.formulaic.get(source_id)
  if v is None and(f is None or variant_key!='exact_AST'):raise ValueError('NOT_BOUND_EXACT_VARIANT')
  bound=v if v is not None else f
  if bound['source_version']!=source_version:raise ValueError('EXACT_SOURCE_VERSION_REQUIRED')
  role='close'if v is not None else'C';cfg=self.v2.policy['stage5']
  d=self.v2.reader.read_for_use(source_id,role,purpose='stage6_numeric_validation',registry_sha256=cfg['registry']['sha256'],registry_version=cfg['registry_version'],binding={'fields':['stocks.close']},stage5_approval={k:cfg['approval'][k]for k in ['path','sha256']});self.guard_decisions.append({'source_id':source_id,'role':role,'allowed':d.allowed,'code':d.code})
  if type(packet)is not ClosePacket or packet.origin not in ['ARTIFICIAL','REAL']:raise ValueError('EXPLICIT_PACKET_ORIGIN')
  n=len(packet.values);limit=220 if packet.origin=='ARTIFICIAL'else 756
  if not 0<n<=limit or any(len(getattr(packet,k))!=n for k in ['dates','closes','availability','source_present','masks','ordinals']):raise ValueError('BOUNDED_COMPLETE_GRID')
  import re
  if re.fullmatch('SHARADAR:[1-9][0-9]*',packet.security_id or '')is None:raise ValueError('ASCII_NATIVE_CLASS')
  if packet.price_unit!='USD/fixed-snapshot split-adjusted share'or not packet.snapshot or not packet.model_id:raise ValueError('UNIT_SNAPSHOT_MODEL')
  days=[self.hh.day(d)for d in packet.dates];cl=[self.hh.aware(t)for t in packet.closes];av=[self.hh.aware(t)for t in packet.availability]
  if days!=sorted(set(days))or any(t.date()!=d or a<=t for d,t,a in zip(days,cl,av))or any(av[i]!=cl[i+1]for i in range(n-1)):raise ValueError('DAILY_CALENDAR_CLOCK')
  values=[];quality=[];seen=set()
  for i,x in enumerate(packet.values):
   if type(packet.source_present[i])is not bool:raise ValueError('SOURCE_PRESENT_TYPE')
   if not packet.source_present[i]:
    if x is not None or packet.masks[i]is not None or packet.ordinals[i]is not None:raise ValueError('MISSING_SLOT_NOT_IMPUTED')
    values.append(None);quality.append('SOURCE_OBSERVATION_MISSING');continue
   if type(packet.masks[i])is not int or type(packet.ordinals[i])is not int or packet.ordinals[i]<0 or packet.ordinals[i]in seen:raise ValueError('LOCATOR_MASK_REQUIRED')
   seen.add(packet.ordinals[i]);valid=not(packet.masks[i]&776)and type(x)in(int,float)and math.isfinite(x)and x>0
   values.append(float(x)if valid else None);quality.append('VALID'if valid else'INVALID_PURPOSE_CLOSE')
  # Only root-bound real loader creates REAL input; direct fabricated REAL requests forbidden.
  if packet.origin=='REAL':
   if _real_capability is not _REAL_VERIFIED_CAPABILITY:raise ValueError('REAL_FILE_LOADER_REQUIRED_NO_CALLER_ASSERTED_REAL')
   ready=json.loads((H/'READY.json').read_text())
   for b in ready['core_files'].values():
    p=Path(b['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==b['sha256'],'READY_DRIFT'
   if packet.security_id not in ['SHARADAR:107345','SHARADAR:108317','SHARADAR:108939']or n!=756 or packet.dates[0]!='2018-01-02'or packet.dates[-1]!='2020-12-31':raise ValueError('FIXED_REAL_SCOPE')
  raw=qlib_series(v['source_variant'],values)if v is not None else formulaic_series(source_id,values)
  missing=sum(z!='VALID'for z in quality)
  return {'origin':packet.origin,'source_id':source_id,'source_version':source_version,'variant_key':variant_key,'project_version':'QLIB_native_close_v3'if v is not None else'PROJECT_FORMULAIC_complete_integer_windows_v3','security_id':packet.security_id,'period_id':packet.dates[-1],'signal_available_at':av[-1].isoformat(),'input_frequency':'daily','score_frequency':'daily','raw':raw[-1],'value_status':'SOURCE_FINITE'if raw[-1]is not None else'UNDEFINED_OR_MISSING_SOURCE_RESULT','input_quality':'PREFIX_HAS_MISSING_OR_INVALID'if missing else'ALL_DECLARED_PREFIX_VALID','prefix_missing_count':missing,'last_value_quality':quality[-1],'calendar_rows':n},raw,values
