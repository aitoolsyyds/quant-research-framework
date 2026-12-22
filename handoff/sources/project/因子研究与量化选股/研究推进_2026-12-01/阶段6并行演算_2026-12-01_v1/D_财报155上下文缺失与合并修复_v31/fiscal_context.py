"""Artificial fiscal/asof bridge to pinned D components. No native reader/data I/O."""
import calendar,hashlib,importlib.util,json,re,sys
from datetime import date,datetime
from decimal import Decimal,InvalidOperation
from fractions import Fraction as F
from pathlib import Path
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;S=json.loads((R/'specs.json').read_text());SPEC=S['records']
VERSION='D31_ARTIFICIAL_FISCAL_ASOF_CONTEXT_MISSING_MERGE_FIX_v1'

def aware(s):
 d=datetime.fromisoformat(s.replace('Z','+00:00'))
 if d.tzinfo is None or d.utcoffset()is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d

def month(s):
 d=date.fromisoformat(s);return d.year*12+d.month-1

def target_month(s):
 if not isinstance(s,str)or not re.fullmatch(r'\d{4}(0[1-9]|1[0-2])',s):raise ValueError('STRICT_YYYYMM')
 return month(s[:4]+'-'+s[4:]+'-01')

def mlabel(n):return f'{n//12:04d}-{n%12+1:02d}'

def number(s):
 if type(s)is not str or len(s)>160:raise ValueError('EXACT_DECIMAL_STRING_REQUIRED')
 try:d=Decimal(s)
 except InvalidOperation as exc:raise ValueError('INVALID_DECIMAL_TOKEN')from exc
 if not d.is_finite()or len(d.as_tuple().digits)>76 or abs(d.as_tuple().exponent)>76:raise ValueError('DECIMAL256_DOMAIN')
 return F(d)

_COMPONENTS={}
def components(spec):
 """Only import public numerical modules, isolated from B APIs and old run scripts."""
 group=spec['group']
 if group in _COMPONENTS:return _COMPONENTS[group]
 pins=json.loads((R/'input_manifest.json').read_text())['files']
 for p in pins:
  # Public code/contract only. No input cache/results pins are included.
  b=Path(p['path']).read_bytes()
  if len(b)!=p['bytes']or hashlib.sha256(b).hexdigest()!=p['sha256']:raise ValueError('PUBLIC_DEPENDENCY_DRIFT')
 common=['operators_v5_1','context_v5_1','flow_context','calculator','context','source_panel','quarter_panel_v9_1']
 saved={n:sys.modules.pop(n)for n in common if n in sys.modules};path=list(sys.path)
 def load(name,p):
  sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
 try:
  sys.path[:0]=[spec['folder'],str(R.parent/'D_JKP共享余额算子_v5'),str(R.parent/'D_共享财报公式组_v2')]
  if spec['kind']=='finance':
   if spec['context_style']=='statistics':load('flow_context',Path(spec['folder'])/'flow_context.py')
   ctx=load('_d30ctx_'+group.replace('/','_'),spec['context']['path'])
   op=load('_d30op_'+group.replace('/','_'),spec['operator']['path'])
  elif spec['kind']=='osap_finance':
   ctx=load('_d30ctx_'+group,spec['context']['path']);op=load('_d30op_'+group,spec['operator']['path'])
  else:
   ctx=None;op=load('_d30_asset_oracle',S['asset_oracle']['path'])
  _COMPONENTS[group]=(ctx,op);return ctx,op
 finally:
  sys.path[:]=path
  for n in common:sys.modules.pop(n,None)
  sys.modules.update(saved)

class FiscalContext:
 """Typed artificial fact versions + complete expected report catalog + explicit clocks.
 report_catalog is supplied, not inferred from valid rows. No source filtering by results.
 """
 def __init__(self,facts,*,identities,report_catalog,field_units,model_clocks):
  self.identities=identities;self.catalog=report_catalog;self.fields=tuple(field_units);self.rows={};self.models=model_clocks;self.selections={}
  for sid,ident in identities.items():
   if not sid.startswith('ARTIFICIAL:')or not ident['issuer_id'].startswith('ARTIFICIAL:')or ident['currency']!='USD':raise ValueError('ARTIFICIAL_ID_USD_SCOPE')
  for f,u in field_units.items():
   if u!={'unit':'USD_NATIVE_ISSUER','scale_power10':0,'currency':'USD','entity_scope':'ISSUER'}:raise ValueError('FIELD_UNIT_SCALE_CURRENCY_ROLE')
  seen=set()
  for item in report_catalog:
   dim=item['dimension'];rp=item['reportperiod'];tag=item['fiscalperiod']
   if dim not in ('ARY','ARQ'):raise ValueError('ARY_ARQ_ONLY_NOT_ART_OR_MR')
   if not re.fullmatch(r'\d{4}-FY'if dim=='ARY'else r'\d{4}-Q[1-4]',tag):raise ValueError('FISCAL_LABEL_DIMENSION')
   date.fromisoformat(rp);key=(dim,rp)
   if key in seen:raise ValueError('DUPLICATE_REPORT_CATALOG')
   if any(x['dimension']==dim and month(x['reportperiod'])==month(rp)and x['reportperiod']!=rp for x in report_catalog):raise ValueError('AMBIGUOUS_REPORT_MONTH')
   seen.add(key)
  self.catalog_keys={(x['dimension'],x['reportperiod']):x for x in report_catalog}
  for (policy,anchor),at in model_clocks.items():
   if policy not in ('MONTH_START','MONTH_END'):raise ValueError('EXPLICIT_MODEL_POLICY')
   tm=target_month(anchor.replace('-',''));end=calendar.monthrange(tm//12,tm%12+1)[1]
   if aware(at).date()<date(tm//12,tm%12+1,1 if policy=='MONTH_START'else end):raise ValueError('MODEL_CLOCK_PRECEDES_SOURCE_ANCHOR')
  for row in facts:
   sid=row['security_id'];dim=row['dimension'];rp=row['reportperiod']
   if sid not in identities or row.get('origin')!='ARTIFICIAL':raise ValueError('ARTIFICIAL_FACT_SCOPE')
   if (dim,rp)not in self.catalog_keys or row['fiscalperiod']!=self.catalog_keys[dim,rp]['fiscalperiod']:raise ValueError('FACT_CATALOG_FISCAL_MISMATCH')
   if row['issuer_id']!=identities[sid]['issuer_id']or row['currency']!=identities[sid]['currency']:raise ValueError('CROSS_ENTITY_OR_CURRENCY')
   if row.get('actual_published_at')is not None or row.get('actual_available_at')is not None:raise ValueError('ARTIFICIAL_ASSUMED_NOT_ACTUAL')
   filing=date.fromisoformat(row['filing_day']);at=aware(row['assumed_available_at'])
   if not date.fromisoformat(rp)<=filing<at.date():raise ValueError('AR_FILING_DAY_NATIVE_CLOCK_ORDER')
   if set(row['values'])!=set(self.fields)or set(row['quality'])!=set(self.fields):raise ValueError('EXACT_FIELD_UNION')
   if not isinstance(row['locator'],str)or not row['locator']:raise ValueError('SOURCE_LOCATOR_REQUIRED')
   for f in self.fields:
    q=row['quality'][f];value=row['values'][f]
    if q not in ('VALID','SOURCE_MISSING','CACHE_GAP','REJECTED_QUALITY','REJECTED_NONRELIANCE','HELD_UNKNOWN'):raise ValueError('EXPLICIT_FIELD_QUALITY')
    if q=='VALID':number(value)
    elif value is not None:raise ValueError('INVALID_VALUE_MUST_BE_NULL')
   self.rows.setdefault((sid,dim,rp),[]).append(row)

 def asof(self,sid,signal_at):
  """Select latest published-assumed vintage before inspecting field quality.
  Same-clock conflicting revisions become a latest tombstone; no older-good fallback.
  Future conflict does not affect an earlier legal vintage.
  """
  signal=aware(signal_at);key=(sid,signal)
  if key in self.selections:return self.selections[key]
  if sid not in self.identities:raise ValueError('UNDECLARED_SECURITY')
  selected={}
  for dim,rp in self.catalog_keys:
   rows=[r for r in self.rows.get((sid,dim,rp),[])if aware(r['assumed_available_at'])<=signal]
   latest=max((aware(r['assumed_available_at'])for r in rows),default=None)
   current=[r for r in rows if aware(r['assumed_available_at'])==latest]
   if len(current)>1:
    # Duplicate source keys never normalized away by choosing an arbitrary row.
    row=dict(current[0],values={f:None for f in self.fields},quality={f:'HELD_UNKNOWN'for f in self.fields},locator='AMBIGUOUS:'+','.join(r['locator']for r in current),conflict='AMBIGUOUS_LATEST_VINTAGE')
   else:row=current[0]if current else None
   selected[dim,rp]=row
  self.selections[key]=selected;return selected

 def model(self,anchor,policy):
  key=(policy,mlabel(anchor))
  if key not in self.models:raise ValueError('REQUIRED_MODEL_CLOCK_MISSING:'+str(key))
  return self.models[key]

 def cells(self,row,dim,rp,fields,*,anchor=None,policy='MONTH_START'):
  refs={f:dict(source_ref={'namespace':'ARTIFICIAL_RECORD','locator':row['locator']if row else 'DECLARED_GAP:'+dim+rp},reportperiod=rp,dimension=dim,field=f,native_assumed_available_at=row['assumed_available_at']if row else None,model_anchor_next_session_close=self.model(anchor,policy)if anchor is not None else None)for f in fields}
  return {f:dict(value=number(row['values'][f])if row and row['quality'][f]=='VALID'else None,state=row['quality'][f]if row else'CACHE_GAP',refs=(refs[f],))for f in fields}

 def calculate(self,source_id,sid,period_id,signal_at):
  if source_id not in SPEC:raise ValueError('EXACT_S06_SOURCE_REQUIRED')
  spec=SPEC[source_id];t=target_month(period_id);signal=aware(signal_at)
  if signal.year*12+signal.month-1<t:raise ValueError('FUTURE_TARGET_PERIOD')
  selected=self.asof(sid,signal_at);ctxmod,op=components(spec);entry=spec['source_entry']or{};fields=entry.get('numeric_fields',['assets']);missing=set(fields)-set(self.fields)
  if missing:raise ValueError('UNBOUND_REQUESTED_FIELDS:'+','.join(sorted(missing)))
  if spec['kind']=='finance':out=self._jkp(spec,ctxmod,op,entry,selected,sid,t,signal)
  elif spec['kind']=='osap_finance':out=self._osap(spec,ctxmod,op,entry,selected,sid,t)
  else:return self._asset(spec,op,selected,sid,period_id,t,signal_at)
  value,state,reason,used,details=out
  clocks=[aware(ref[k])for ref in used for k in ('native_assumed_available_at','model_anchor_next_session_close')if ref.get(k)]
  if any(x>signal for x in clocks):value=None;state='HELD';reason='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
  return output(spec,sid,period_id,value,state,reason,used,details)

 def _jkp(self,spec,mod,op,entry,selected,sid,t,signal):
  fields=entry['numeric_fields'];branches={};proof={}
  for dim in ('ARY','ARQ'):
   catalog=sorted((x for x in self.catalog if x['dimension']==dim),key=lambda x:x['reportperiod'])
   records={month(x['reportperiod']):self.cells(selected[dim,x['reportperiod']],dim,x['reportperiod'],fields)for x in catalog}
   labels={month(x['reportperiod']):x['fiscalperiod']for x in catalog};raw=records
   if dim=='ARQ'and spec['strict_four_quarters']:records,audit=mod.strict_four_quarters(records,labels)
   active=[m for m in raw if m+4<=t<=m+18];value=None;state='SOURCE_NULL';reason='NO_ACTIVE_DECLARED_REPORT';rp=None;ctx=None;used=[]
   if active:
    m=max(active);rp=next(x['reportperiod']for x in catalog if month(x['reportperiod'])==m)
    # Membership/time evidence participates even when a count guard exits early.
    row=selected[dim,rp];used=list(next(iter(raw[m].values()))['refs']);used=[dict(x,model_anchor_next_session_close=self.model(m+4,'MONTH_END'),requested_field='ROW_MEMBERSHIP_ONLY')for x in used]
    ctx=mod.PurposeContext(records,m)if spec['context_style']=='balance'else mod.PurposeContext(raw if entry.get('single_quarter')else records,m,dim)
    try:value=op.calculate(entry['name'],ctx,m-min(raw)+1);state='FINITE';reason='VALUE'
    except Exception as exc:
     if not hasattr(exc,'code'):raise
     reason=exc.code;state=classify(reason)
    used+=ctx.used
   branches[dim]=qualify_branch(dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason),used,signal)
   proof[dim]=dict(branches[dim],used=used,operator_branches=ctx.branches if ctx else [])
  chosen,why,required=resolve_merge(branches,mod.merge)
  necessary_used=[ref for dim in required for ref in proof[dim]['used']]
  return chosen['value'],chosen['state'],chosen['reason'],necessary_used,dict(branches=proof,merge_reason=why,required_branches=required)

 def _osap(self,spec,mod,op,entry,selected,sid,t):
  fields=entry['numeric_fields'];grids={}
  # Same shared selected vintages, source-specific monthly carry intervals.
  for dim in spec['dimensions']:
   grid={}
   for x in sorted((x for x in self.catalog if x['dimension']==dim),key=lambda x:x['reportperiod']):
    rp=x['reportperiod'];m=month(rp);row=selected[dim,rp]
    if dim=='ARY':start=m+6;carry=12
    else:
     if row is None:
      # filing delay<=6 -> possible start m+3..m+6; carry3 -> union m+3..m+8.
      # It may also be ineligible (delay>6). Keep uncertainty only in that union.
      # Later report rows overwrite older candidates exactly as the original grid.
      for mm in range(m+3,min(m+9,t+1)):
       refs={f:dict(source_ref={'namespace':'ARTIFICIAL_DECLARED_UNRESOLVED_REPORT','locator':'UNKNOWN_ARQ_CARRY:'+rp},reportperiod=rp,dimension=dim,field=f,native_assumed_available_at=None,model_anchor_next_session_close=None,possible_carry_month_bounds=[mlabel(m+3),mlabel(m+8)],uncertainty='NO_ASOF_FACT_OR_FILING_DAY')for f in fields}
       grid[mm]={f:mod.Cell(None,'HELD_UNKNOWN_ARQ_PROXY_CARRY',(refs[f],))for f in fields}
      continue
     start=mod.quarter_start(rp,row['filing_day']);carry=3
     if start is None:continue
    cells=self.cells(row,dim,rp,fields,anchor=start)
    for mm in range(start,min(start+carry,t+1)):grid[mm]={f:mod.Cell(c['value'],c['state'],c['refs'])for f,c in cells.items()}
   grids[dim]=grid
  name=entry['name'];style=spec['style']
  if style=='quarter8':ctx=mod.QuarterPanel(grids.get('ARQ',{}),grids.get('ARY',{}),t,name)
  elif style=='annual5':ctx=mod.Panel(grids.get('ARY',{}),t,name)
  else:ctx=mod.AnnualContext(grids.get('ARY',{}),t,ffill=name=='OperProfRDLagAT')
  try:value=op.calculate(name,ctx);state='FINITE'if value is not None else'SOURCE_NULL';reason='VALUE'if value is not None else'SOURCE_DEFINED_NULL'
  except Exception as exc:
   if not hasattr(exc,'code'):raise
   value=None;reason=exc.code;state=classify(reason)
  return value,state,reason,ctx.used,dict(operator_branches=ctx.branches,monthly_carry=spec['model'])

 def _asset(self,spec,op,selected,sid,period,t,signal_at):
  annual_only=spec['source_id']=='OSAP:2026.10:AssetGrowth';horizon=36 if spec['style']=='growth36'else 12
  signal=aware(signal_at);branches={};used=[]
  def pick(dim,tm,osap=False):
   items=[x for x in self.catalog if x['dimension']==dim and month(x['reportperiod'])+(6 if osap else 4)<=tm<=month(x['reportperiod'])+(17 if osap else 18)]
   if not items:return None,None,'SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT'
   x=max(items,key=lambda x:x['reportperiod']);rp=x['reportperiod'];anchor=month(rp)+(6 if osap else 4)
   cells=self.cells(selected[dim,rp],dim,rp,['assets'],anchor=anchor,policy='MONTH_START'if osap else'MONTH_END')
   cell=cells['assets'];used.extend(cell['refs'])
   if cell['state']!='VALID':return None,rp,cell['state']
   if not osap and cell['value']<0:return None,rp,'HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK'
   return selected[dim,rp]['values']['assets'],rp,'VALID'
  if annual_only:
   cur,rp,cs=pick('ARY',t,True);lag,lrp,ls=pick('ARY',t-12,True)
   if cs==ls=='VALID':value,reason=op.osap_growth(cur,lag);state='FINITE'if value is not None else'SOURCE_NULL'
   else:value=None;reason=cs+'|'+ls;state='HELD'if any(x not in('VALID','SOURCE_MISSING')and not x.startswith('SOURCE_')for x in (cs,ls))else'SOURCE_NULL'
   details=dict(current_report=rp,lag_report=lrp,calendar_lag=12)
  else:
   branch_used={}
   for dim in ('ARY','ARQ'):
    used_start=len(used)
    cur,rp,cs=pick(dim,t);value=None;reason=cs;state=classify(cs)if cs!='VALID'else'SOURCE_NULL';count=None
    if rp:
     rm=month(rp);past=[month(x['reportperiod'])for x in self.catalog if x['dimension']==dim];count=rm-min(past)+1
     x=next((x for x in self.catalog if x['dimension']==dim and month(x['reportperiod'])==rm-horizon),None)
     row=selected[dim,x['reportperiod']]if x else None
     lag=None;ls='CACHE_EXACT_FISCAL_MONTH_LAG_ABSENT'
     if x:
      cell=self.cells(row,dim,x['reportperiod'],['assets'])['assets'];used.extend(cell['refs']);ls=cell['state']
      if ls=='VALID':
       lag=row['values']['assets']
       if number(lag)<0:ls='HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK'
     if cs==ls=='VALID':
      if horizon==12:value,reason=op.jkp_growth(cur,lag,count)
      else:
       # Reuse accepted horizon-parametric pure growth; no import of fixed runner.
       balance=components(SPEC['JKP153:cash_at'])[1]
       try:value=balance.growth(number(cur),number(lag),36,count);reason='VALUE'
       except balance.InputIssue as exc:value=None;reason=exc.code
      state='FINITE'if value is not None else'SOURCE_NULL'
     else:reason=cs+'|'+ls;state='HELD'if any(x not in('VALID','SOURCE_MISSING')and not x.startswith('SOURCE_')for x in (cs,ls))else'SOURCE_NULL'
    branch_used[dim]=used[used_start:]
    branches[dim]=qualify_branch(dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason,count=count),branch_used[dim],signal)
   mod=components(SPEC['JKP153:cash_at'])[0];chosen,why,required=resolve_merge(branches,mod.merge);value=chosen['value'];state=chosen['state'];reason=chosen['reason']
   details=dict(branches={dim:dict(b,used=branch_used[dim])for dim,b in branches.items()},merge_reason=why,required_branches=required,calendar_lag=horizon)
   used=[ref for dim in required for ref in branch_used[dim]]
  clocks=[aware(ref[k])for ref in used for k in ('native_assumed_available_at','model_anchor_next_session_close')if ref.get(k)]
  if any(c>signal for c in clocks):value=None;state='HELD';reason='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
  return output(spec,sid,period,value,state,reason,used,details)

def qualify_branch(branch,used,signal):
 clocks=[aware(ref[k])for ref in used for k in ('native_assumed_available_at','model_anchor_next_session_close')if ref.get(k)]
 if any(at>signal for at in clocks):
  return dict(branch,value=None,state='HELD',reason='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',unqualified_exact=str(branch['value'])if branch['value']is not None else None)
 return branch

def resolve_merge(branches,source_merge):
 """Frozen annual/quarter priority over resolved branches, with unknown dominance.
 A finite annual wins ties; any known newer finite Q wins even against unknown A.
 A SOURCE_NULL still needs proof if its newer/equal report could otherwise win.
 Catalog report dates are metadata, not a dependency on unused numeric/clock facts.
 """
 a,q=branches['ARY'],branches['ARQ'];ad,qd=a['reportperiod'],q['reportperiod']
 if a['state']=='FINITE'and ((qd is not None and ad is not None and qd<=ad)or(qd is None and q['state']=='SOURCE_NULL')):
  return a,'ANNUAL_FINITE_NOT_OLDER_THAN_QUARTER',['ARY']
 if q['state']=='FINITE'and ((ad is not None and qd is not None and qd>ad)or a['state']=='SOURCE_NULL'):
  needed=['ARQ']if ad is None or(qd is not None and qd>ad)else['ARY','ARQ']
  return q,'FRESHER_QUARTER_OR_PROVED_ANNUAL_NULL',needed
 if a['state']=='FINITE':
  if q['state']=='SOURCE_NULL':return a,'ANNUAL_FINITE_NEWER_QUARTER_PROVED_NULL',['ARY','ARQ']
  return q,'UNRESOLVED_POTENTIALLY_PREFERRED_QUARTER',['ARQ']
 if a['state']=='SOURCE_NULL':
  chosen,why=source_merge(a,q)
  needed=['ARQ']if ad is None else['ARY','ARQ']
  return chosen,why,needed
 # Unknown annual cannot be coalesced away if it can still beat the Q value.
 needed=['ARY','ARQ']if qd is not None and(ad is None or qd>ad)else['ARY']
 return a,'UNRESOLVED_POTENTIALLY_PREFERRED_ANNUAL',needed

def classify(reason):
 if reason.startswith(('SOURCE_','MISSING_CURRENT_','ABSENT_CALENDAR_')):return 'SOURCE_NULL'
 return 'HELD' # CACHE/UNBOUND/quality/nonreliance never become true source NULL.

def output(spec,sid,period,value,state,reason,used,details):
 clocks=[aware(ref[k])for ref in used for k in ('native_assumed_available_at','model_anchor_next_session_close')if ref.get(k)]
 return dict(source_id=spec['source_id'],source_version=spec['source_version'],project_version=spec['project_version'],context_version=VERSION,security_id=sid,period_id=period,raw_exact=str(value)if value is not None else None,state=state,reason=reason,latest_input_available_at=max(clocks).isoformat()if clocks else None,clock_basis='MAX_ARTIFICIAL_NATIVE_ASSUMED_AND_EXPLICIT_MODEL_CLOCK',used=used,details=details,origin='ARTIFICIAL',author_dataset_equivalence=False)
