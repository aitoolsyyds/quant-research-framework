from pathlib import Path
from types import ModuleType,SimpleNamespace
from dataclasses import dataclass
from datetime import datetime,date,timedelta
from fractions import Fraction as F
import ast,calendar,bisect,copy,json,sys,os,hashlib
from modelgap_adapter import context_class,VERSION
H=Path(__file__).resolve().parent;B=H.parent;N=B.parent;C=N/'C_B36财报162独立QA准备_v49';O=C/'owned_public';pins=[]
def read(p):
 b=Path(p).read_bytes();pins.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return b
assert hashlib.sha256(read(C/'delivery_manifest.json')).hexdigest()=='ed25a28e912eb16e53a34e1b2c88b16d8761cc3ab5d91bcafe74218a3ac22cb4'
def definitions(p,names,ns):
 tree=ast.parse(read(p));exec(compile(ast.Module(body=[x for x in tree.body if isinstance(x,(ast.FunctionDef,ast.ClassDef))and x.name in names],type_ignores=[]),str(p)+':PUBLIC_ONLY', 'exec'),ns)
class Issue(Exception):
 def __init__(self,c):self.code=c;super().__init__(c)
mod=ModuleType('B36_delta_qpanel');sys.modules[mod.__name__]=mod;ns=mod.__dict__;ns.update(dataclass=dataclass,Fraction=F,F=F,date=date,Issue=Issue)
definitions(O/'D_SHARED_context.py',['Cell','causal_fill'],ns);definitions(O/'quarter_panel_v9_1.py',['month','quarter_start','QuarterPanel'],ns);op={'Issue':Issue,'F':F};definitions(O/'operators_v9_2.py',['ratio','calculate'],op)
base=SimpleNamespace(FiscalContext=type('BaseOnly',(),{'model':lambda self,a,p:self.models[p,f'{a//12:04}-{a%12+1:02}']}),aware=lambda x:datetime.fromisoformat(x),number=F,month=ns['month'],mlabel=lambda n:f'{n//12:04}-{n%12+1:02}',classify=lambda c:'SOURCE_NULL'if c.startswith('SOURCE_')else'HELD')
env=dict(BASE=base,SIGNAL='2021-01-04T21:00:00+00:00',TARGETS=[107345,108317,108939,199059,165518],date=date,calendar=calendar,bisect=bisect)
definitions(B/'bridge.py',['input_quality','SelectedFiscalContext'],env);v4=SimpleNamespace(SelectedFiscalContext=env['SelectedFiscalContext']);v5=context_class(v4)
fixture=json.loads(read(C/'partial_month_fixture.json'));spec=json.loads(read(O/'D_财报155上下文缺失与合并修复_v31__specs.json'))['records']['OSAP:2026.10:GPlag_q'];fields=spec['source_entry']['numeric_fields'];sid='ARTIFICIAL:B36_C49';sessions=[];d=date(2017,1,1)
while d<=date(2024,12,31):
 if d.weekday()<5:sessions.append((d,d.isoformat()+'T21:00:00+00:00'))
 d+=timedelta(days=1)
rows=fixture['raw_catalog'];facts=fixture['selected_cells'];sept=ns['month']('2020-09-30');dec=ns['month']('2020-12-31');tests=[]
def run(cls,t,cells=facts):
 c=cls(sid,rows,cells,fields,sessions,'ARTIFICIAL');v,state,why,used,details=c._osap(spec,mod,SimpleNamespace(calculate=op['calculate']),spec['source_entry'],c.selected,sid,t);clocks=[base.aware(r[k])for r in used for k in['native_assumed_available_at','model_anchor_next_session_close']if r.get(k)];return dict(raw=str(v)if v is not None else None,state=state,reason=why,maxclock=max(clocks).isoformat()if clocks else None,used=used)
for cls,label in[(v4.SelectedFiscalContext,'V4'),(v5,'V5')]:
 a=run(cls,sept);assert a['raw']=='2/5'and a['maxclock']=='2020-09-02T21:00:00+00:00';tests.append(dict(case=label+'_September_required_only',pass_=True,result=a))
a=run(v4.SelectedFiscalContext,dec);assert a['state']=='HELD';tests.append(dict(case='V4_December_modelgap_overheld',pass_=True,result=a))
a=run(v5,dec);assert a['state']=='SOURCE_NULL'and a['reason']=='SOURCE_EXPLICIT_L3_ASSETS_NULL_OR_ZERO';assert all(not('provider_SOURCE_NULL'in str(r))for r in a['used']);tests.append(dict(case='V5_December_known_modelgap',pass_=True,result=a,provider_NULL_claim=False))
# Unknown filing remains unknown, not modelNULL; actual badlatest remains held.
missing=[x for x in facts if not(x['field']=='assets'and x['reportperiod']=='2020-06-30')];a=run(v5,dec,missing);assert a['state']=='HELD';tests.append(dict(case='missing_filing_still_HELD',pass_=True,result=a))
bad=copy.deepcopy(facts)
for x in bad:
 if x['field']=='assets'and x['reportperiod']=='2020-03-31':x.update(filing_date='2020-09-01',assumed_available_at='2020-09-02T21:00:00+00:00')
 if x['field']=='assets'and x['reportperiod']=='2020-06-30':x.update(filing_date='2020-08-01',assumed_available_at='2020-08-03T21:00:00+00:00',value=None,status='HELD_DOMAIN_QUALITY',source_quality_state='HELD')
a=run(v5,dec,bad);assert a['state']=='HELD';tests.append(dict(case='latest_bad_no_old_good',pass_=True,result=a))
# Impact checks read own V4 results only; no A45/real input checkpoint or private source opened.
deps=json.loads(read(B/'actual_run_v4/dependencies.json'));gap_ids={rid for rid,ref in deps.items()if ref.get('source_ref',{}).get('namespace')=='REAL_PREPARED_FIELD_CARRY_GAP'};linked=[];direct=[];count=0
for p in sorted((B/'actual_run_v4').glob('source_*.json')):
 for r in json.loads(read(p)):
  count+=1;hit=set(r['dependency_ids'])&gap_ids
  if hit:
   row=dict(source_id=r['source_id'],security_id=r['security_id'],state=r['state'],reason=r['reason'],gap_dependency_ids=sorted(hit));linked.append(row)
   if r['reason'].startswith('CACHE_GAP:'):direct.append(row)
assert count==810
out=dict(status='PUBLIC_DELTA_CHECK_COMPLETE_WAIT_CONTROLLER',PID=os.getpid(),actual_exit=0,boundary_version=VERSION,tests=tests,V4_real_rows_checked=810,referenced_modelgap_refs=len(gap_ids),real_linked_rows=linked,real_direct_read_potentially_changed_rows=direct,real_affected_key_count=len(direct),real_input_reads=0,real_math_recalculations=0,read_pins=pins,interpretation='V4September literal correct; V4December counterexample overHELD vs known carrygap NULL. V5 subclass changes only known modelcarry gap access, preserving unknown/bad barriers. Other old files unchanged.')
(H/'public_delta_and_real_impact.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,default=str));print(json.dumps({k:out[k]for k in['status','PID','actual_exit','V4_real_rows_checked','referenced_modelgap_refs','real_affected_key_count']},ensure_ascii=False));print('tests',len(tests))
