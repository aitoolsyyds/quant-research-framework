from pathlib import Path
from types import ModuleType
from dataclasses import dataclass
from fractions import Fraction as F
from datetime import date
import sys,ast,json,os
H=Path(__file__).resolve().parent;C=H.parent/'C_B36财报162独立QA准备_v49/owned_public'
class Issue(Exception):
 def __init__(self,code):self.code=code;super().__init__(code)
def defs(p,names,ns):exec(compile(ast.Module(body=[n for n in ast.parse(p.read_text()).body if isinstance(n,(ast.ClassDef,ast.FunctionDef))and n.name in names],type_ignores=[]),str(p),'exec'),ns)
m=ModuleType('_C49_2_nullzero');sys.modules[m.__name__]=m;m.__dict__.update(dataclass=dataclass,Fraction=F,F=F,date=date,Issue=Issue);defs(C/'D_SHARED_context.py',['Cell','causal_fill'],m.__dict__);defs(C/'quarter_panel_v9_1.py',['QuarterPanel'],m.__dict__);op=dict(F=F,Issue=Issue);defs(C/'operators_v9_2.py',['ratio','calculate'],op);Cell=m.Cell;checks=[];target=2020*12+11
ref=lambda f:({'source_ref':{'namespace':'NEW_SYNTHETIC_ONLY','locator':f},'reportperiod':'2020-09-30','native_assumed_available_at':'2020-11-02T21:00:00+00:00','model_anchor_next_session_close':'2020-12-02T21:00:00+00:00'},)
def grid(state):return {target:{'sgna':Cell(None,state,ref('sgna')),'cor':Cell(F(50),'VALID',ref('cor')),'assets':Cell(F(100),'VALID',ref('assets'))}}
p=m.QuarterPanel(grid('SOURCE_MISSING'),{},target,'OPLeverage_q');v=op['calculate']('OPLeverage_q',p);assert v==F(1,2);checks.append(dict(case='explicit_PROVIDER_SOURCE_NULL_sgna_sourcebranch_zero',raw='1/2',used=p.used,branches=p.branches))
for state in ['CACHE_GAP','HELD_UNKNOWN_ARQ_PROXY_CARRY','REJECTED_QUALITY']:
 p=m.QuarterPanel(grid(state),{},target,'OPLeverage_q')
 try:op['calculate']('OPLeverage_q',p)
 except Issue as e:assert e.code.startswith(state);checks.append(dict(case=state,expected='HELD_no_fill0',actual_issue=e.code))
 else:raise AssertionError('unknownzero')
# Irrelevant missing field does not poison an otherwise complete formula.
g=grid('SOURCE_MISSING');g[target]['unused']=Cell(None,'CACHE_GAP',ref('unused'));p=m.QuarterPanel(g,{},target,'OPLeverage_q');assert op['calculate']('OPLeverage_q',p)==F(1,2) and not any(r['requested_field']=='unused' for r in p.used);checks.append(dict(case='unrelated_gap_not_globalAND',raw='1/2'))
(H/'nullzero_result.json').write_text(json.dumps(dict(status='PASS_FIXED_FORMULA_NULL_ZERO_DOMAIN',PID=os.getpid(),actualexit=0,checks=checks,paid_reads=0),indent=2)+'\n');print('NULLZERO_PASS',len(checks),os.getpid())
