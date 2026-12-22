"""REAL selected-fact boundary; D31/D32 pure formulas reused, never ART constructors."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal
from datetime import date,datetime,timedelta
import ast,calendar,copy,hashlib,importlib.util,json,sys,bisect,re
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_REAL财报162共享输入_v45';V=A/'run_shared_v3'
D31=N/'D_财报155上下文缺失与合并修复_v31';D32=N/'D_有符号角色七项共享上下文_v32'
VERSION='B36_REAL_NATIVE_SELECTED_FISCAL162_FIXED202012_V4';PERIOD='202012';SIGNAL='2021-01-04T21:00:00+00:00';TARGETS=[107345,108317,108939,199059,165518]
META_CAP=32*1024**2;PUBLIC={};PUBLIC_READS=[]
ALLOW_PUBLIC={D31/'specs.json',D31/'input_manifest.json',D31/'fiscal_context.py',D32/'specs.json',D32/'input_manifest.json',V/'field_contracts.json',V/'delivery_manifest.json',V/'prepared_manifest.json',A/'requests162_targets5.json'}
CACHE_INDEX_PATH=H/'public_metadata_checkpoint/index.json'
CACHE_INDEX={x['original_path']:x for x in json.loads(CACHE_INDEX_PATH.read_text())}if CACHE_INDEX_PATH.exists()else{}
def pub(p,pin=None):
 p=Path(p)
 if p not in ALLOW_PUBLIC:raise ValueError('UNDECLARED_PUBLIC_INPUT_BEFORE_READ:'+str(p))
 if p not in PUBLIC:
  if p.suffix not in ['.json','.py']or p.name in ['dependency_windows.json','raw_results.json','artificial_results.json']:raise ValueError('PUBLIC_CODE_CONTRACT_ONLY')
  entry=CACHE_INDEX.get(str(p))
  if entry:
   if (p.stat().st_size,p.stat().st_mtime_ns)!=(entry['bytes'],entry['original_mtime_ns']):raise ValueError('PUBLIC_SOURCE_STAT_DRIFT')
   local=Path(entry['local_path'])
   if not local.is_relative_to(H/'public_metadata_checkpoint'):raise ValueError('PUBLIC_CHECKPOINT_ROOT')
   raw=local.read_bytes()
   if len(raw)!=entry['bytes']or hashlib.sha256(raw).hexdigest()!=entry['sha256']:raise ValueError('PUBLIC_CHECKPOINT_HASH_DRIFT')
  else:raw=p.read_bytes()
  PUBLIC[p]=raw;PUBLIC_READS.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),read_basis='OWN_PUBLIC_CHECKPOINT'if entry else'ORIGINAL_PUBLIC'))
  if sum(x['bytes']for x in PUBLIC_READS)>META_CAP:raise ValueError('PUBLIC_METADATA_CAP')
 raw=PUBLIC[p]
 if pin and(len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']):raise ValueError('PUBLIC_PIN_DRIFT:'+str(p))
 return raw
def pj(p):return json.loads(pub(p))
def module(name,p):
 pub(p);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;exec(compile(pub(p),str(p),'exec'),m.__dict__);return m
S31=pj(D31/'specs.json');S32=pj(D32/'specs.json');SPECS={**S31['records'],**S32['records']};assert len(SPECS)==162 and not(set(S31['records'])&set(S32['records']))

def public_preflight():
 for folder in[D31,D32]:
  for pin in pj(folder/'input_manifest.json')['files']:
   ALLOW_PUBLIC.add(Path(pin['path']));pub(pin['path'],pin)
 for k in['source_contract','adoption','base_entry']:
  ALLOW_PUBLIC.add(Path(S32[k]['path']));pub(S32[k]['path'],S32[k])
 contract=pj(S32['source_contract']['path']);adopted=pj(S32['adoption']['path'])
 assert adopted['status']=='CONTROLLER_AUTHORIZED_SEVEN_NATIVE_OPERATING_ROLE_CORRECTIONS_EXISTING_CACHE'
 for e in contract['sources']:
  s=SPECS[e['source_id']];delta=next(x for x in adopted['exact_deltas']if x['source_id']==e['source_id']);assert s['source_entry']==e and s['source_delta']==delta and s['role_bindings']==e['role_bindings'] and s['project_version']==delta['native_project_definition_version']
 base=module('_B36_D31_PURE',D31/'fiscal_context.py');base.SPEC=SPECS;base._B36_public_bytes=pub
 # Loader-only change: pinned public dependencies checked once above, not68x per component group.
 tree=ast.parse(pub(D31/'fiscal_context.py'));fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='components');fn.body=[n for n in fn.body if not(isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='pins'for t in n.targets))and not(isinstance(n,ast.For)and isinstance(n.target,ast.Name)and n.target.id=='p')];
 class LoaderBytes(ast.NodeTransformer):
  def visit_Expr(self,node):
   if isinstance(node.value,ast.Call)and isinstance(node.value.func,ast.Attribute)and node.value.func.attr=='exec_module':
    return ast.parse("exec(compile(_B36_public_bytes(p),str(p),'exec'),m.__dict__)").body[0]
   return self.generic_visit(node)
 fn=LoaderBytes().visit(fn)
 ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(D31/'fiscal_context.py')+':PUBLIC_CHECK_ONCE_LOADER', 'exec'),base.__dict__)
 return base
BASE=public_preflight()


def input_quality(a):
 if a is None:return 'CACHE_GAP'
 if not all(k in a for k in ['assumed_available_at','source_quality_state','value','status']):return 'HELD_UNKNOWN'
 if a['assumed_available_at']is None or BASE.aware(a['assumed_available_at'])>BASE.aware(SIGNAL):return 'HELD_UNKNOWN'
 if a['source_quality_state']=='SOURCE_NULL'and a['value']is None:return 'SOURCE_MISSING'
 if a['status']=='valid_native_fact'and a['source_quality_state']=='VALID'and a['value']is not None:return 'VALID'
 return 'REJECTED_NONRELIANCE'if 'nonreliance'in a['status']else'HELD_UNKNOWN'if 'UNCLOCKED'in a['status']or a['assumed_available_at']is None else'REJECTED_QUALITY'

def request(source_id,security_id,origin='REAL'):
 s=SPECS[source_id]
 return dict(source_id=source_id,source_version=s['source_version'],project_version=s['project_version'],security_id=security_id,period_id=PERIOD,signal_at=SIGNAL,purpose='stage6_real_numeric_validation'if origin=='REAL'else'stage6_artificial_boundary_only',origin=origin)

def effective_fields(spec):
 context=(spec.get('source_entry')or{}).get('numeric_fields',['assets'])
 role_fields={f.split('.',1)[1]for role in spec.get('role_bindings',[])for f in role.get('effective_fields',role.get('actual_fields',[]))if f.startswith('fundamentals.')and f.split('.',1)[1]in context}
 return sorted(role_fields)if role_fields else list(context)

def preflight(q,meta):
 sid=q['source_id'];s=SPECS.get(sid)
 if s is None:raise ValueError('UNKNOWN_SOURCE')
 if q!=request(sid,q['security_id'],q['origin']):raise ValueError('EXACT_VERSION_PERIOD_CLOCK_PURPOSE_REQUIRED')
 if q['origin']!=meta['origin']:raise ValueError('ORIGIN_MISMATCH')
 if q['origin']=='REAL'and q['security_id']not in['SHARADAR:'+str(i)for i in TARGETS]:raise ValueError('FIXED_TARGET_SCOPE')
 if q['origin']=='ARTIFICIAL'and not q['security_id'].startswith('ARTIFICIAL:'):raise ValueError('SYNTHETIC_ID_ONLY')
 if q['origin']not in['REAL','ARTIFICIAL']:raise ValueError('ORIGIN')
 ident=meta.get('identities',{}).get(q['security_id'])
 if not ident or not ident.get('currency') or ident.get('entity_scope')!='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE':raise ValueError('UNBOUND_NATIVE_CURRENCY_ENTITY_SCOPE')
 fields=effective_fields(s)
 for f in fields:
  c=meta['field_contracts'].get(f)
  if not c or c['normalized_unit']!='currency'or c['consumer_scale_power10']!=0 or c['currency_basis']!='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED':raise ValueError('UNBOUND_UNIT_OR_ROLE:'+f)
 if meta['accounting']!={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'}:raise ValueError('NO_ART_OR_YTD_SUBSTITUTION')
 return s

class SelectedFiscalContext(BASE.FiscalContext):
 """Typed REAL or explicitly separate synthetic selected contexts; no parent constructor.
 As-of field selection is already accepted A45. Latestbad/unknown remains tombstone.
 """
 def __init__(self,sid,raw_rows,selected,fields,sessions,origin):
  self.sid=sid;self.origin=origin;self.fields=tuple(fields);self.models={};self.selections={};self.identities={sid:dict(entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')}
  if origin=='REAL'and sid not in['SHARADAR:'+str(i)for i in TARGETS]:raise ValueError('REAL_NATIVE_SCOPE')
  if origin=='ARTIFICIAL'and not sid.startswith('ARTIFICIAL:'):raise ValueError('SYNTHETIC_SCOPE')
  self.catalog=[];seen=set();self.field_filing_conflicts=[];self.revision_metadata={r.get('parquet_physical_ordinal'): {k:r.get(k) for k in ['revision_state','history_use_restriction','lastupdated']}for r in raw_rows}
  for a in raw_rows:
   k=a['dimension'],str(a['reportperiod'])[:10]
   if k in seen:continue
   if k[0]not in['ARY','ARQ']:raise ValueError('ARY_ARQ_ONLY')
   seen.add(k);self.catalog.append(dict(dimension=k[0],reportperiod=k[1],fiscalperiod=a['fiscalperiod']))
  self.catalog.sort(key=lambda x:(x['dimension'],x['reportperiod']));self.catalog_keys={(x['dimension'],x['reportperiod']):x for x in self.catalog};self.selected={}
  per= {}
  for a in selected:
   k=a['dimension'],a['reportperiod'];f=a['field'];key=k+(f,)
   if key in per:raise ValueError('AMBIGUOUS_SELECTED_FIELD_NO_FALLBACK')
   if k not in self.catalog_keys:raise ValueError('OUTSIDE_PREPARED_REPORT_CATALOG')
   per[key]=a
  for dim,rp in self.catalog_keys:
   cells={f:per.get((dim,rp,f))for f in fields};available=[a for a in cells.values()if a is not None]
   if not available:self.selected[dim,rp]=None;continue
   days={a['filing_date']for a in available}
   if dim=='ARQ'and len(days)>1:self.field_filing_conflicts.append(dict(dimension=dim,reportperiod=rp,field_filing_days={f:a['filing_date']for f,a in cells.items()if a}))
   values={};quality={}
   for f,a in cells.items():
    quality[f]=input_quality(a);values[f]=a['value']if quality[f]=='VALID'else None
   self.selected[dim,rp]=dict(security_id=sid,dimension=dim,reportperiod=rp,fiscalperiod=self.catalog_keys[dim,rp]['fiscalperiod'],filing_day=max(days),values=values,quality=quality,field_cells=cells,locator='REAL_PREPARED_REPORT:'+sid+':'+dim+':'+rp,assumed_available_at=max((a['assumed_available_at']for a in available if a['assumed_available_at']),default=None))
  dates=[d for d,t in sessions];times=[t for d,t in sessions]
  if self.catalog:
   low=min(BASE.month(x['reportperiod'])for x in self.catalog)-36;high=max(BASE.month(x['reportperiod'])for x in self.catalog)+36
   for m in range(low,high+1):
    for policy,day in[('MONTH_START',1),('MONTH_END',calendar.monthrange(m//12,m%12+1)[1])]:
     anchor=date(m//12,m%12+1,day);i=bisect.bisect_right(dates,anchor)
     if i<len(times):self.models[policy,BASE.mlabel(m)]=times[i]
 def _osap_grids(self,spec,mod,selected,sid,t):
  fields=spec['source_entry']['numeric_fields'];grids={}
  for dim in spec['dimensions']:
   grid={}
   for x in sorted((x for x in self.catalog if x['dimension']==dim),key=lambda x:x['reportperiod']):
    rp=x['reportperiod'];month=BASE.month(rp);row=selected[dim,rp]
    for field in fields:
     a=row['field_cells'].get(field)if row else None
     if dim=='ARY':start=month+6;carry=12
     else:
      try:
       if a is None:raise ValueError('no field filing')
       date.fromisoformat(a['filing_date'])
      except (ValueError,TypeError,KeyError):
       for mm in range(month+3,min(month+9,t+1)):
        ref=dict(source_ref={'namespace':'REAL_PREPARED_REPORT_GAP','input_origin':self.origin,'locator':'UNKNOWN_ARQ_FIELD_CARRY:'+sid+':'+rp+':'+field},reportperiod=rp,dimension=dim,field=field,native_assumed_available_at=None,model_anchor_next_session_close=None,possible_carry_month_bounds=[BASE.mlabel(month+3),BASE.mlabel(month+8)],uncertainty='NO_ASOF_FIELD_OR_FILING_DAY')
        grid.setdefault(mm,{})[field]=mod.Cell(None,'HELD_UNKNOWN_ARQ_PROXY_CARRY',(ref,))
       continue
      start=mod.quarter_start(rp,a['filing_date']);carry=3
      if start is None:continue
     c=self.cells(row,dim,rp,[field],anchor=start)[field]
     for mm in range(start,min(start+carry,t+1)):grid.setdefault(mm,{})[field]=mod.Cell(c['value'],c['state'],c['refs'])
   # A sparse per-field carry is an explicit unknown cell, not physical absence orzero.
   for mm,record in grid.items():
    for field in fields:
     if field not in record:
      ref=dict(source_ref={'namespace':'REAL_PREPARED_FIELD_CARRY_GAP','input_origin':self.origin,'locator':'FIELD_CARRY_GAP:'+sid+':'+dim+':'+BASE.mlabel(mm)+':'+field},reportperiod=None,dimension=dim,field=field,native_assumed_available_at=None,model_anchor_next_session_close=None)
      record[field]=mod.Cell(None,'CACHE_GAP',(ref,))
   grids[dim]=grid
  return grids
 def _osap(self,spec,mod,op,entry,selected,sid,t):
  grids=self._osap_grids(spec,mod,selected,sid,t)
  name=entry['name'];style=spec['style']
  if style=='quarter8':ctx=mod.QuarterPanel(grids.get('ARQ',{}),grids.get('ARY',{}),t,name)
  elif style=='annual5':ctx=mod.Panel(grids.get('ARY',{}),t,name)
  else:ctx=mod.AnnualContext(grids.get('ARY',{}),t,ffill=name=='OperProfRDLagAT')
  try:value=op.calculate(name,ctx);state='FINITE'if value is not None else'SOURCE_NULL';reason='VALUE'if value is not None else'SOURCE_DEFINED_NULL'
  except Exception as exc:
   if not hasattr(exc,'code'):raise
   value=None;reason=exc.code;state=BASE.classify(reason)
  return value,state,reason,ctx.used,dict(operator_branches=ctx.branches,monthly_carry=spec['model'],filing_day_policy='PER_FIELD_SELECTED_FACT_SAME_FROZEN_QUARTER_START')
 def asof(self,sid,signal_at):
  if sid!=self.sid or BASE.aware(signal_at)!=BASE.aware(SIGNAL):raise ValueError('FIXED_SELECTED_CONTEXT_SIGNAL_ONLY')
  return self.selected
 def cells(self,row,dim,rp,fields,*,anchor=None,policy='MONTH_START'):
  out={}
  for f in fields:
   a=row['field_cells'].get(f)if row else None;q=input_quality(a);loc={'namespace':'REAL_A45_SELECTED_FACT'if self.origin=='REAL'else'ARTIFICIAL_B36_FIELD','input_origin':self.origin,'locator':'DECLARED_PREPARED_GAP:'+self.sid+':'+dim+':'+rp+':'+f}
   if a:
    loc.update(locator='A45_PHYSICAL:'+str(a['parquet_physical_ordinal'])+':'+f,parquet_physical_ordinal=a['parquet_physical_ordinal'],source_row_group=a['source_row_group'],source_row_offset=a['source_row_offset'],prepared_part_id=a['prepared_locator']['part_id'],filing_day=a['filing_date'],selected_fact_status=a['status'],source_quality_state=a.get('source_quality_state'),qualifiers=a.get('qualifiers',[]),snapshot_revision_metadata=self.revision_metadata.get(a['parquet_physical_ordinal'],{}))
   ref=dict(source_ref=loc,reportperiod=rp,dimension=dim,field=f,native_assumed_available_at=a['assumed_available_at']if a else None,model_anchor_next_session_close=self.model(anchor,policy)if anchor is not None else None)
   out[f]=dict(value=BASE.number(a['value'])if q=='VALID'else None,state=q,refs=(ref,))
  return out

def output(spec,sid,period,value,state,reason,used,details):
 # Static rational kind even forNULL; no float/None-dependent declaration.
 clocks=[BASE.aware(ref[k])for ref in used for k in['native_assumed_available_at','model_anchor_next_session_close']if ref.get(k)]
 raw=F(value)if value is not None else None
 return dict(source_id=spec['source_id'],source_version=spec['source_version'],project_version=spec['project_version'],security_id=sid,native_security_id=int(sid.split(':')[1])if sid.startswith('SHARADAR:')else None,period_id=period,raw_exact=str(raw)if raw is not None else None,raw_kind='rational_exact',raw_numerator=str(raw.numerator)if raw is not None else None,raw_denominator=str(raw.denominator)if raw is not None else None,state=state,reason=reason,latest_input_available_at=max(clocks).isoformat()if clocks else None,used=used,details=details,origin='REAL'if sid.startswith('SHARADAR:')else'ARTIFICIAL',actual_published_at=None,actual_available_at=None,signal_available_at=SIGNAL,score=None)
BASE.output=output

def calculate(q,ctx,meta):
 s=preflight(q,meta)
 if q['security_id']!=ctx.sid or q['origin']!=ctx.origin:raise ValueError('CONTEXT_ID_ORIGIN_MISMATCH')
 return ctx.calculate(q['source_id'],q['security_id'],q['period_id'],q['signal_at'])
