"""Finite artificial RSI dispatcher. Existing Stage5 guard + unchanged old math.
No real-data route, new storage, label, score, weights or generic DAG.
"""
from dataclasses import dataclass,field
from datetime import date,datetime,timezone
from pathlib import Path
from decimal import Decimal
import hashlib,importlib.util,json,math,re,sys
import numpy as np
sys.dont_write_bytecode=True
D=Path(__file__).resolve().parent
class ContractError(ValueError):pass

def canonical(obj):return json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False)
def checked(ref):
 p=Path(ref['path']);data=p.read_bytes()
 if len(data)!=ref['bytes'] or hashlib.sha256(data).hexdigest()!=ref['sha256']:raise ContractError('BOUND_FILE_CHANGED:'+str(p))
 return p

def aware(value):
 try:d=datetime.fromisoformat(value.replace('Z','+00:00'))
 except (TypeError,ValueError,AttributeError) as exc:raise ContractError('INVALID_CLOCK') from exc
 if d.tzinfo is None or d.utcoffset() is None:raise ContractError('AWARE_CLOCK_REQUIRED')
 return d.astimezone(timezone.utc)
def day(value):
 if type(value)is not str or re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',value)is None:raise ContractError('CANONICAL_DAY_REQUIRED')
 try:return date.fromisoformat(value)
 except ValueError as exc:raise ContractError('INVALID_DAY') from exc

def period(value,freq):
 if freq=='daily':return day(value)
 if freq=='monthly':
  if type(value)is not str or re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',value)is None:raise ContractError('CANONICAL_MONTH_REQUIRED')
  try:date(int(value[:4]),int(value[-2:]),1)
  except ValueError as exc:raise ContractError('INVALID_MONTH') from exc
  return value
 if freq=='weekly':
  if type(value)is not str or re.fullmatch(r'[0-9]{4}-W[0-9]{2}',value)is None:raise ContractError('CANONICAL_ISOWEEK_REQUIRED')
  try:date.fromisocalendar(int(value[:4]),int(value[-2:]),1)
  except ValueError as exc:raise ContractError('INVALID_ISOWEEK') from exc
  return value
 raise ContractError('UNBOUND_SCORE_FREQUENCY')

@dataclass(frozen=True)
class Decision:
 period_id:str
 endpoint:str
 signal_available_at:str

@dataclass(frozen=True)
class Request:
 source_id:str
 source_version:str
 project_version:str
 parameters:dict
 role:str
 fields:tuple[str,...]
 security_id:str
 snapshot_id:str
 decisions:tuple[Decision,...]
 input_frequency:str='daily'
 score_frequency:str='daily'
 window_units:str='input_bars'
 components:tuple[str,...]=('rsi',)

@dataclass(frozen=True)
class ArtificialInput:
 """Explicit test backend only. A future real route requires separate authorization."""
 rows:tuple[dict,...]
 calendar:tuple[str,...]
 snapshot_id:str
 availability_model_id:str
 unit:str='USD/fixed-snapshot split-adjusted share'
 price_basis:str='fixed_snapshot_split_adjusted'
 origin:str='ARTIFICIAL'
 metadata:dict=field(default_factory=dict)
 calendar_closes:tuple[str,...]=()
 approved_availability:tuple[str,...]=()

def load_stage5_reader():
 c=json.loads((D/'binding_contract.json').read_text());path=checked(c['reader']);sys.path.insert(0,str(path.parent))
 spec=importlib.util.spec_from_file_location('C_thin_signed_stage5_reader',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
 return m.Stage5Reader()

class Calculator:
 def __init__(self,reader=None):
  self.contract=json.loads((D/'binding_contract.json').read_text());c=self.contract
  for key in ['approval','registry','reader','kernel']:checked(c[key])
  self.reader=load_stage5_reader() if reader is None else reader
  self.bindings={r['source_id']:r for r in json.loads((D/'bindings_533.json').read_text())}
  if len(self.bindings)!=533:raise ContractError('BINDING_TABLE_INCOMPLETE')
  # Exact original function import. Its module defines other APIs; none are called here.
  path=checked(c['kernel']);sys.path.insert(0,str(path.parent.parent));oldadapter=path.parent.parent/'adapter.py'
  if 'adapter' in sys.modules and Path(sys.modules['adapter'].__file__).resolve()!=oldadapter.resolve():raise ContractError('LEGACY_ADAPTER_MODULE_COLLISION')
  spec=importlib.util.spec_from_file_location('C_reused_RSI14_math',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);self.kernel=m.wilder_rsi
  self.metrics={}

 def calculate(self,request,*,artificial_input=None,chunk_rows=128):
  """Return one raw component row per requested decision; never raw-label joins.

  Whole declared seed prefix is replayed per decision, bounded by2048 rows/decisions.
  Chunking only partitions transport;it never resets a recurrence or drops a gap.
  """
  c=self.contract;r=request
  if type(chunk_rows)is not int or not 1<=chunk_rows<=2048:raise ContractError('CHUNK_RESOURCE_BOUND')
  # Always invoke actual existing guard, includingheld/unknown/unbound source requests.
  guard=self.reader.read_for_use(r.source_id,r.role,purpose='stage6_numeric_validation',registry_sha256=c['registry']['sha256'],registry_version=c['registry_version'],binding={'fields':list(r.fields)},stage5_approval={'path':c['approval']['path'],'sha256':c['approval']['sha256']})
  b=self.bindings.get(r.source_id)
  if b is None or b['state']!='BOUND_FINITE_ARTIFICIAL_ONLY':raise ContractError('NOT_BOUND')
  if r.source_id!=c['source_id'] or r.source_version!=c['source_version'] or r.project_version!=c['project_version']:raise ContractError('VERSION_NOT_BOUND')
  if canonical(r.parameters)!=canonical(c['parameters']):raise ContractError('PARAMETERS_NOT_BOUND')
  if r.role!=c['role'] or tuple(r.fields)!=(c['field'],):raise ContractError('ROLE_FIELD_NOT_BOUND')
  if r.input_frequency!='daily' or r.window_units!='input_bars' or tuple(r.components)!=('rsi',):raise ContractError('UNBOUND_FREQUENCY_WINDOW_OR_COMPONENTS')
  if artificial_input is None:raise ContractError('REAL_DATA_ROUTE_NOT_AUTHORIZED_IN_V1')
  src=artificial_input
  if not isinstance(src,ArtificialInput) or src.origin!='ARTIFICIAL':raise ContractError('ONLY_ARTIFICIAL_INPUT_SUPPORTED')
  if src.unit!=c['unit'] or src.price_basis!=c['price_basis']:raise ContractError('UNIT_BASIS_MISMATCH')
  if not src.snapshot_id or src.snapshot_id!=r.snapshot_id or not src.availability_model_id:raise ContractError('SNAPSHOT_MODEL_BINDING_REQUIRED')
  if re.fullmatch(r'SHARADAR:[1-9][0-9]*',r.security_id or '')is None or int(r.security_id.split(':')[1])>2**63-1:raise ContractError('INVALID_NATIVE_CLASS')
  if not 0<len(r.decisions)<=c['max_decisions'] or len(src.rows)>c['max_input_rows'] or len(src.calendar)>c['max_input_rows']:raise ContractError('FINITE_REPLAY_BUDGET')
  days=[day(v) for v in src.calendar]
  if not days or days!=sorted(set(days)):raise ContractError('EXPECTED_CALENDAR_INVALID')
  if len(src.calendar_closes)!=len(days) or len(src.approved_availability)!=len(days):raise ContractError('EXPLICIT_CALENDAR_CLOCKS_REQUIRED')
  closes={d:aware(t) for d,t in zip(days,src.calendar_closes)};expected_at={d:aware(t) for d,t in zip(days,src.approved_availability)}
  if any(closes[d].date()!=d or expected_at[d]<=closes[d] for d in days):raise ContractError('CALENDAR_OBSERVATION_MODEL_CLOCK_INVALID')
  if list(closes.values())!=sorted(set(closes.values())) or list(expected_at.values())!=sorted(set(expected_at.values())):raise ContractError('CALENDAR_CLOCK_ORDER')
  allowed={'period_id','security_id','permaticker','close','assumed_available_at','field_issue_mask','snapshot_id'}
  frame={};last=None
  # boundedchunks are collected only under the explicit2048row cap,not a dataset truncation.
  for start in range(0,len(src.rows),chunk_rows):
   for row in src.rows[start:start+chunk_rows]:
    if set(row)!=allowed:raise ContractError('INPUT_POSITIVE_WHITELIST')
    d=day(row['period_id'])
    if d not in days or (last is not None and d<=last):raise ContractError('INPUT_GRID_DUPLICATE_OR_ORDER')
    last=d
    if row['security_id']!=r.security_id or type(row['permaticker'])is not int or 'SHARADAR:'+str(row['permaticker'])!=r.security_id:raise ContractError('WRONG_NATIVE_CLASS')
    if row['snapshot_id']!=r.snapshot_id:raise ContractError('MIXED_SNAPSHOT')
    if type(row['field_issue_mask'])is not int or not 0<=row['field_issue_mask']<2**16:raise ContractError('FIELD_MASK_TYPE')
    # validate clock shape before usingit;missing timing is a rowstatus,not arbitraryUTC fill.
    if row['assumed_available_at']is not None:aware(row['assumed_available_at'])
    frame[d]=row
  requests=[];keys=set()
  for decision in r.decisions:
   period(decision.period_id,r.score_frequency);endpoint=day(decision.endpoint);signal=aware(decision.signal_available_at)
   if endpoint not in days:raise ContractError('ENDPOINT_NOT_IN_EXPECTED_CALENDAR')
   if r.score_frequency=='daily':matches=endpoint==day(decision.period_id)
   elif r.score_frequency=='monthly':matches=endpoint.strftime('%Y%m')==decision.period_id and endpoint==max(d for d in days if d.strftime('%Y%m')==decision.period_id)
   else:
    week=lambda d:f'{d.isocalendar().year:04d}-W{d.isocalendar().week:02d}'
    matches=week(endpoint)==decision.period_id and endpoint==max(d for d in days if week(d)==decision.period_id)
   if not matches:raise ContractError('SCORE_PERIOD_ENDPOINT_MISMATCH')
   key=(decision.period_id,signal.isoformat())
   if key in keys:raise ContractError('DUPLICATE_REQUEST_KEY')
   keys.add(key);requests.append((decision,endpoint,signal))
  manifest=hashlib.sha256(canonical({'request':{'source':r.source_id,'version':r.project_version,'params':r.parameters,'fields':r.fields,'input_frequency':r.input_frequency,'score_frequency':r.score_frequency},'origin':src.origin,'snapshot':src.snapshot_id,'unit':src.unit,'model':src.availability_model_id,'rows':src.rows,'calendar':src.calendar,'calendar_closes':src.calendar_closes,'approved_availability':src.approved_availability}).encode()).hexdigest()
  output=[];math_calls=0;replay_rows=0
  for decision,endpoint,signal in requests:
   prefix=[d for d in days if d<=endpoint];values=[];at=[];reason=None
   for d in prefix:
    row=frame.get(d)
    if row is None:reason=reason or 'MISSING_REQUIRED_BAR_NO_RESET';continue
    value=row['close']
    valid=type(value)in (int,float,Decimal) and math.isfinite(float(value)) and float(value)>0
    if not valid or row['field_issue_mask']&((1<<3)|(1<<8)|(1<<9)):reason=reason or 'INVALID_REQUIRED_BAR_NO_RESET'
    if row['assumed_available_at']is None:reason=reason or 'MISSING_AVAILABILITY';continue
    clock=aware(row['assumed_available_at']);at.append(clock)
    if clock>signal or closes[d]>signal or expected_at[d]>signal:reason=reason or 'INPUT_NOT_YET_AVAILABLE'
    if clock!=expected_at[d]:reason=reason or 'AVAILABILITY_CLOCK_MISMATCH'
    if valid:values.append(float(value))
   value=None
   if reason is None:
    results=self.kernel(values,period=14);math_calls+=1;replay_rows+=len(values)
    if len(values)<15:reason='WARMUP_INITIAL'
    elif not math.isfinite(float(results[-1])):reason='NONFINITE_OUTPUT'
    else:value=float(results[-1])
   output.append({'source_id':r.source_id,'source_version':r.source_version,'definition_version':r.project_version,'kernel_version':c['kernel_version'],'kernel_sha256':c['kernel']['sha256'],'parameter_hash':c['parameter_hash'],'component_id':'rsi','security_id':r.security_id,'period_id':decision.period_id,'input_endpoint':decision.endpoint,'period_convention':{'daily':'ISO_DAY','weekly':'ISO_WEEK','monthly':'YYYYMM'}[r.score_frequency],'signal_available_at':signal.isoformat(),'latest_input_available_at':max(at).isoformat() if at else None,'availability_basis':'artificial_declared_clock','availability_model_id':src.availability_model_id,'raw_value':value,'value_status':'VALID' if reason is None else reason,'input_frequency':'daily','score_frequency':r.score_frequency,'window_units':'input_bars','direction':None,'oriented_value':None,'score':None,'unit':'oscillator_0_100','input_unit':src.unit,'input_manifest_hash':manifest,'input_rows_required':len(prefix),'origin':'ARTIFICIAL','stage5_guard_code':guard.code,'equivalence_scope':'PINNED_FINITE_CONTIGUOUS_ONLY_NOT_NONFINITE_GAP_SOURCE_POLICY'})
  self.metrics={'input_rows':len(src.rows),'chunk_rows':chunk_rows,'decisions':len(output),'math_calls':math_calls,'prefix_rows_replayed':replay_rows,'strategy':'bounded complete declaredseedprefix replay perdecision;O(N*K),N,K<=2048;no persistentcarry','real_source_body_reads':0}
  return output

def calculate(request,*,reader=None,artificial_input=None,chunk_rows=128):
 return Calculator(reader).calculate(request,artificial_input=artificial_input,chunk_rows=chunk_rows)
