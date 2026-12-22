"""Observed public bridge path vs literal per-field carry answer. No real inputs."""
from pathlib import Path
from types import ModuleType,SimpleNamespace
from dataclasses import dataclass
from datetime import datetime,date,timedelta,timezone
from fractions import Fraction as F
import ast,calendar,bisect,copy,json,sys,os,hashlib,traceback
H=Path(__file__).resolve().parent;C=H/'owned_public';observed=[]
def definitions(path,names,ns):
 tree=ast.parse(path.read_text());nodes=[x for x in tree.body if isinstance(x,(ast.FunctionDef,ast.ClassDef)) and x.name in names];exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path)+':PUBLIC_AST_ONLY','exec'),ns);return ns
class Issue(Exception):
 def __init__(self,code):self.code=code;super().__init__(code)
mod=ModuleType('_C49_public_qpanel');sys.modules[mod.__name__]=mod;ns=mod.__dict__;ns.update(dataclass=dataclass,Fraction=F,F=F,date=date,Issue=Issue)
definitions(C/'D_SHARED_context.py',['Cell','causal_fill'],ns);definitions(C/'quarter_panel_v9_1.py',['month','quarter_start','QuarterPanel'],ns);op={};op['Issue']=Issue;op['F']=F;definitions(C/'operators_v9_2.py',['ratio','calculate'],op)
base=SimpleNamespace(FiscalContext=type('PublicBaseModelOnly',(),{'model':lambda self,anchor,policy:self.models[policy,f'{anchor//12:04}-{anchor%12+1:02}']}),aware=lambda x:datetime.fromisoformat(x),number=F,month=ns['month'],mlabel=lambda n:f'{n//12:04}-{n%12+1:02}',classify=lambda code:'SOURCE_NULL' if code.startswith('SOURCE_') else 'HELD')
bn=dict(BASE=base,SIGNAL='2021-01-04T21:00:00+00:00',TARGETS=[107345,108317,108939,199059,165518],date=date,calendar=calendar,bisect=bisect)
definitions(C/'B36_bridge_partial_v3_snapshot.py',['input_quality','SelectedFiscalContext'],bn)
spec=json.loads((C/'D_财报155上下文缺失与合并修复_v31__specs.json').read_text())['records']['OSAP:2026.10:GPlag_q'];fields=spec['source_entry']['numeric_fields'];sid='ARTIFICIAL:C49_PARTIAL';raw=[dict(dimension='ARQ',reportperiod='2020-03-31',fiscalperiod='2020-Q1'),dict(dimension='ARQ',reportperiod='2020-06-30',fiscalperiod='2020-Q2')];cells=[]
for j,r in enumerate(raw):
 for f in fields:
  filed='2020-05-01' if j==0 else '2020-10-15' if f=='assets' else '2020-08-01';at='2020-05-04T21:00:00+00:00' if j==0 else '2020-10-16T21:00:00+00:00' if f=='assets' else '2020-08-03T21:00:00+00:00';v=100 if f=='assets' and j==0 else 160 if f=='assets' else (70 if j==0 else 100) if f=='revenue' else (30 if j==0 else 60) if f=='cor' else 1
  cells.append(dict(dimension='ARQ',reportperiod=r['reportperiod'],field=f,filing_date=filed,assumed_available_at=at,value=str(v),status='valid_native_fact',source_quality_state='VALID',parquet_physical_ordinal=j+100,source_row_group=0,source_row_offset=j,prepared_locator={'part_id':'SYNTHETIC_NOT_PAID'}))
sessions=[];d=date(2017,1,1)
while d<=date(2024,12,31):
 if d.weekday()<5:sessions.append((d,d.isoformat()+'T21:00:00+00:00'))
 d+=timedelta(days=1)
ctx=bn['SelectedFiscalContext'](sid,raw,cells,fields,sessions,'ARTIFICIAL');target=ns['month']('2020-09-30');grids=ctx._osap_grids(spec,mod,ctx.selected,sid,target);q=grids['ARQ'];sep=q[target];jun=q[target-3]
assert 'assets' not in sep and sep['revenue'].value==100 and sep['cor'].value==60 and jun['assets'].value==100
literal=(F(100)-F(60))/F(100);assert literal==F(2,5)
required=[sep['revenue'],sep['cor'],jun['assets']];refs=[r for c in required for r in c.refs];maxclock=max(base.aware(r[k]) for r in refs for k in ['native_assumed_available_at','model_anchor_next_session_close'] if r.get(k));assert maxclock.isoformat()=='2020-09-02T21:00:00+00:00'
try:ctx._osap(spec,mod,SimpleNamespace(calculate=op['calculate']),spec['source_entry'],ctx.selected,sid,target)
except KeyError as e:assert e.args==('assets',);observed.append(dict(case='GPlag_q_partial_month_current_assets_not_required',actual='KeyError: assets',expected_raw='2/5',expected_required_clock=maxclock.isoformat(),expected_fields=['revenue@202009','cor@202009','assets@202006'],excludes='assets@202009 nonexistent; assets@202010 not yet carried in September, irrelevant dependency',traceback=traceback.format_exc()))
else:raise AssertionError('Expected publicly reproduced KeyError')
# Same fixture at the actual 202012 score: lag3 assetsSeptember is a known modelgap, not old100.
dec=ns['month']('2020-12-31')
try:ctx._osap(spec,mod,SimpleNamespace(calculate=op['calculate']),spec['source_entry'],ctx.selected,sid,dec)
except KeyError as e:
 assert e.args==('revenue',);observed.append(dict(case='GPlag_q_202012_lag3_asset_outside_known_carry',actual='KeyError: revenue',expected_state='SOURCE_NULL',expected_source_issue='SOURCE_EXPLICIT_L3_ASSETS_NULL_OR_ZERO',why='Septemberassets has not begun Octobercarry; Marchassets carry endedAugust. Do not inventproviderSOURCE_NULL or ffill old100 intoSeptember.'))
else:raise AssertionError('December expected KeyError')
# Independently inspect grids under genuine latest-bad overlap; do not change producer math.
bad=copy.deepcopy(cells)
for a in bad:
 if a['reportperiod']=='2020-03-31':a['filing_date']='2020-09-01';a['assumed_available_at']='2020-09-02T21:00:00+00:00'
 if a['field']=='assets':
  if a['reportperiod']=='2020-03-31':a['filing_date']='2020-09-01';a['assumed_available_at']='2020-09-02T21:00:00+00:00'
  else:a.update(filing_date='2020-08-01',assumed_available_at='2020-08-03T21:00:00+00:00',value=None,status='HELD_DOMAIN_QUALITY',source_quality_state='HELD')
bctx=bn['SelectedFiscalContext'](sid,raw,bad,fields,sessions,'ARTIFICIAL');g=bctx._osap_grids(spec,mod,bctx.selected,sid,target);assert g['ARQ'][target]['assets'].status=='REJECTED_QUALITY';assert g['ARQ'][target]['assets'].value is None
panel=ns['QuarterPanel'](g['ARQ'],g['ARY'],target,'GPlag_q')
try:panel.read('assets')
except Issue as e:assert 'REJECTED_QUALITY' in e.code;observed.append(dict(case='overlap_newbad_assets_not_oldgood',status='PASS_NO_FALLBACK',actual_issue=e.code,expected='HELD, no old100 fallback'))
else:raise AssertionError('badlatest fallback')
# Unknown per-field filing receives explicit uncertainty cells, never evidence of providerSOURCE_NULL.
missing=[a for a in cells if not(a['field']=='assets' and a['reportperiod']=='2020-06-30')];mctx=bn['SelectedFiscalContext'](sid,raw,missing,fields,sessions,'ARTIFICIAL');mg=mctx._osap_grids(spec,mod,mctx.selected,sid,target);unknown=mg['ARQ'][target]['assets'];assert unknown.status=='HELD_UNKNOWN_ARQ_PROXY_CARRY' and unknown.value is None;observed.append(dict(case='unknown_field_filing',status='PASS_UNCERTAINTY_NOT_SOURCE_NULL',actual=unknown.status))
result=dict(status='ISSUES_REPRODUCED_PARTIAL_FIELD_GRID_COMPATIBILITY',PID=os.getpid(),actualexit=0,producer_code_sha256=hashlib.sha256((C/'B36_bridge_partial_v3_snapshot.py').read_bytes()).hexdigest(),quarterpanel_sha256=hashlib.sha256((C/'quarter_panel_v9_1.py').read_bytes()).hexdigest(),findings=observed,root_cause='Sparse per-field carry grid is valid output of B36; frozenQuarterPanel constructor assumes every row has all3 GPlag_q fields and indexes r[f] even if currentassets not consumed.',recommendation='Keep per-field starts. Adapt only panel missing-field access: distinguish known out-of-carry field modelgap from unknown filing uncertainty; no synthetic SOURCE_MISSING insertion that would enable ffill expired oldvalue. Initialize fill only for explicit field cells; read absent field as known modelgapNone with bound clock evidence; unknown/bad explicit cells remain held barriers. Check AnnualContext/Panel analogous same full-row assumptions before rerun.',real_payload_reads=0,source_author_equivalence_claim=False,scope='Public synthetic September branch, not fixedDecember REAL regression. No new producer code patched.')
(H/'partial_month_probe_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(H/'partial_month_fixture.json').write_text(json.dumps(dict(origin='NEW_SYNTHETIC',raw_catalog=raw,selected_cells=cells,target_month='202009',expected_raw='2/5',expected_maxclock=maxclock.isoformat()),ensure_ascii=False,indent=2)+'\n');print('PARTIAL_FIELD_PUBLIC_REPRODUCED',os.getpid(),len(observed))
