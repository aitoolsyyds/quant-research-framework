"""Actual V4 public calculate/preflight/context chain, public component loader isolated.
New synthetic fields only. Source loader imports and REAL results are never invoked.
"""
from pathlib import Path
from types import ModuleType,SimpleNamespace
from dataclasses import dataclass
from datetime import datetime,date,timedelta
from decimal import Decimal,InvalidOperation
from fractions import Fraction as F
import ast,calendar,bisect,copy,json,sys,os,hashlib,re,resource
H=Path(__file__).resolve().parent;OLD=H.parent/'C_B36财报162独立QA准备_v49';C=OLD/'owned_public'
def definitions(path,names,ns):
 nodes=[n for n in ast.parse(path.read_text()).body if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in names];exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path)+':OWNED_PUBLIC_DEFINITIONS','exec'),ns)
class Issue(Exception):
 def __init__(self,code):self.code=code;super().__init__(code)
mod=ModuleType('_C49_1_quarter');sys.modules[mod.__name__]=mod;mod.__dict__.update(dataclass=dataclass,Fraction=F,F=F,date=date,Issue=Issue);definitions(C/'D_SHARED_context.py',['Cell','causal_fill'],mod.__dict__);definitions(C/'quarter_panel_v9_1.py',['month','quarter_start','QuarterPanel'],mod.__dict__)
op=ModuleType('_C49_1_op');sys.modules[op.__name__]=op;op.__dict__.update(Issue=Issue,F=F);definitions(C/'operators_v9_2.py',['ratio','calculate'],op.__dict__)
SPECS={}
for n in ['D_财报155上下文缺失与合并修复_v31__specs.json','D_有符号角色七项共享上下文_v32__specs.json']:SPECS.update(json.loads((C/n).read_text())['records'])
BASE=ModuleType('_C49_1_fiscal');sys.modules[BASE.__name__]=BASE;BASE.__dict__.update(date=date,datetime=datetime,Decimal=Decimal,InvalidOperation=InvalidOperation,F=F,re=re,calendar=calendar,SPEC=SPECS);definitions(C/'D_财报155上下文缺失与合并修复_v31__fiscal_context.py',['aware','month','target_month','mlabel','number','classify','FiscalContext'],BASE.__dict__);BASE.components=lambda spec:(mod,op)
ns=dict(BASE=BASE,SPECS=SPECS,date=date,calendar=calendar,bisect=bisect,F=F,PERIOD='202012',SIGNAL='2021-01-04T21:00:00+00:00',TARGETS=[107345,108317,108939,199059,165518]);definitions(H/'owned_public/bridge.py',['input_quality','request','effective_fields','preflight','SelectedFiscalContext','output','calculate'],ns);BASE.output=ns['output']
sid='ARTIFICIAL:C49_V4';spec=SPECS['OSAP:2026.10:GPlag_q'];fields=spec['source_entry']['numeric_fields'];checks=[];results=[]
def ck(n,b):assert b,n;checks.append(n)
sessions=[];d=date(2017,1,1)
while d<=date(2024,12,31):
 if d.weekday()<5:sessions.append((d,d.isoformat()+'T21:00:00+00:00'))
 d+=timedelta(days=1)
fixture=json.loads((OLD/'partial_month_fixture.json').read_text());raw=fixture['raw_catalog'];cells=fixture['selected_cells']
def make(raw,cells):return ns['SelectedFiscalContext'](sid,raw,cells,fields,sessions,'ARTIFICIAL')
ctx=make(raw,cells);sep=BASE.target_month('202009');dec=BASE.target_month('202012')
for target,label in [(sep,'originalSeptember'),(dec,'originalDecember')]:
 v,state,reason,used,details=ctx._osap(spec,mod,op,spec['source_entry'],ctx.selected,sid,target);clocks=[BASE.aware(r[k])for r in used for k in ['native_assumed_available_at','model_anchor_next_session_close']if r.get(k)];clock=max(clocks).isoformat()if clocks else None;results.append(dict(case=label,value=str(v)if v is not None else None,state=state,reason=reason,maxclock=clock,used=used))
 if target==sep:ck('original2of5_value',v==F(2,5) and state=='FINITE');ck('original2of5_maxclock','2020-09-02T21:00:00+00:00'==clock);ck('irrelevant_late_assets_not_in_requiredrefs',not any(r['field']=='assets' and r['reportperiod']=='2020-06-30'for r in used))
 else:ck('modelgap_conservative_HELD_not_providerNULL',v is None and state=='HELD' and reason=='CACHE_GAP:ARQ:assets');ck('gap_namespace_not_providerNULL',any(r['source_ref']['namespace']=='REAL_PREPARED_FIELD_CARRY_GAP'for r in used))
# Shift fixture forward3months to execute the fixed202012 publiccalculate entry with literal2/5.
shift_raw=[dict(dimension='ARQ',reportperiod='2020-06-30',fiscalperiod='2020-Q2'),dict(dimension='ARQ',reportperiod='2020-09-30',fiscalperiod='2020-Q3')];shift_cells=[]
for a in cells:
 b=copy.deepcopy(a);old=a['reportperiod'];b['reportperiod']='2020-06-30'if old=='2020-03-31'else'2020-09-30';first=old=='2020-03-31';b['filing_date']='2020-08-01'if first else'2021-01-03'if a['field']=='assets'else'2020-11-01';b['assumed_available_at']='2020-08-03T21:00:00+00:00'if first else'2021-01-04T21:00:00+00:00'if a['field']=='assets'else'2020-11-02T21:00:00+00:00';shift_cells.append(b)
meta=dict(origin='ARTIFICIAL',identities={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')},field_contracts={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED')for f in fields},accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'})
shift=make(shift_raw,shift_cells);q=ns['request']('OSAP:2026.10:GPlag_q',sid,'ARTIFICIAL');r=ns['calculate'](q,shift,meta);ck('fixed202012_public_entry2of5',r['raw_exact']=='2/5' and r['state']=='FINITE'and r['origin']=='ARTIFICIAL');ck('fixed202012_clock_literal',r['latest_input_available_at']=='2020-12-02T21:00:00+00:00');ck('fixed202012_no_Jan4_asset_clock',not any(ref['field']=='assets'and ref['reportperiod']=='2020-09-30'for ref in r['used']));results.append(dict(case='full_B36_V4_public_calculate_fixed202012',row=r))
# Required unknown field/missingfiling: genuine uncertainty remains HELD, no oldgood fallback.
missing=[a for a in cells if not(a['field']=='assets'and a['reportperiod']=='2020-06-30')];mctx=make(raw,missing);v,state,reason,used,_=mctx._osap(spec,mod,op,spec['source_entry'],mctx.selected,sid,dec);ck('missingfiling_staysHELD',v is None and state=='HELD'and'HELD_UNKNOWN_ARQ_PROXY_CARRY'in reason);results.append(dict(case='unknownfiling',state=state,reason=reason))
bad=copy.deepcopy(cells)
for a in bad:
 if a['reportperiod']=='2020-03-31':a['filing_date']='2020-09-01';a['assumed_available_at']='2020-09-02T21:00:00+00:00'
 if a['field']=='assets'and a['reportperiod']=='2020-06-30':a.update(filing_date='2020-08-01',assumed_available_at='2020-08-03T21:00:00+00:00',value=None,status='HELD_DOMAIN_QUALITY',source_quality_state='HELD')
bctx=make(raw,bad);bg=bctx._osap_grids(spec,mod,bctx.selected,sid,dec);p=mod.QuarterPanel(bg['ARQ'],bg['ARY'],dec,'GPlag_q')
try:p.read('assets',3)
except Issue as e:ck('newbad_not_filled_oldgood','REJECTED_QUALITY'in e.code);results.append(dict(case='newbad_no_oldgood',issue=e.code))
else:raise AssertionError('unexpectedoldgood')
# Original sourceNULL ffill branch remains distinct from modelgap inserted CACHE_GAP.
ck('CACHE_GAP_barrier_not_SOURCE_MISSING',ctx._osap_grids(spec,mod,ctx.selected,sid,sep)['ARQ'][sep]['assets'].status=='CACHE_GAP')
result=dict(status='PASS_V4_PUBLIC_REPAIR_WITH_CONSERVATIVE_MODELGAP_HELD_LIMIT',PID=os.getpid(),actualexit=0,checks=checks,results=results,producer_bridge_sha256=hashlib.sha256((H/'owned_public/bridge.py').read_bytes()).hexdigest(),REAL_body_reads=0,entry_chain='V4 request/preflight/calculate -> unmodifiedD31FiscalContext.calculate -> V4_osap_grids/_osap -> originalQuarterPanel/operator; publicloader isolated with alreadycached definitions',not_validated='Full native reader/810REAL; publicpreflight complete loader not invoked',semantic_limit='V4 densifies knowncarry gaps as CACHE_GAP/HELD, conservative and not providerSOURCE_NULL. Root may separately choose typed known-modelgapNULL; no silent relabel or oldgood fill.',RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
(H/'probe_v4_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('V4_PUBLIC_PASS',len(checks),os.getpid())
