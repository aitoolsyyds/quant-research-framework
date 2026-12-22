import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,math
from decimal import Decimal
from native import C,call
from oracle import series
from stable_project import call_project
from test_math import equal
H=Path(__file__).resolve().parent;checks=[]
# Explicit exacttie andonebinary64step eachside;ratchetlowerstays101.
for label,last,trend in [('equal',101.,1),('below',math.nextafter(101.,0),-1),('above',math.nextafter(101.,200),1)]:
 cols={'high':[108.]*40,'low':[106.]*39+[last],'close':[107.]*39+[last]};sid='TALIB::SUPERTREND';d=C[sid];b,native=call(sid,cols);bp,project=call_project(sid,cols);bb,q=series(d['name'],cols,d['parameters'],d['lookback'],d['kind']);assert b==bp==bb and q[-1][1]==trend and project[-1][1]==trend and all(equal(v,r,t)for v,r,t in zip(project[-1],q[-1],d['output_types']));checks.append({'source_id':sid,'fixture':label+'_ratchet_lower101','project_last':project[-1],'reference80_last':list(map(str,q[-1])),'expected_exact_trend':trend,'native_last':native[-1]})
# Degenerate BB/KCstrictcomparisons haveequalboundaries,code0,not3.
for value in [.1,7.,1e15]:
 sid='TALIB::SQZMOM';d=C[sid];cols={f:[value]*80 for f in d['fields']};b,native=call(sid,cols);bp,project=call_project(sid,cols);bb,q=series(d['name'],cols,d['parameters'],d['lookback'],d['kind']);assert all(r==[Decimal(0),Decimal(0)]for r in q)and all(v==[0.,0]for v in project);checks.append({'source_id':sid,'fixture':'exactconstant_'+str(value),'all_expected':[0,0],'project_vectors':len(project),'native_last':native[-1]})
# Highoffset HLCsum canlosetinypositive increment afterdowntrend; exacttrendmustreverse.
base=1e15;sid='TALIB::KVO';d=C[sid];h=[base+3,base+2]+[base+2.125]*78;l=[base+1,base]+[base]*78;c=[base+2,base+1]+[base+1]*78;cols={'high':h,'low':l,'close':c,'volume':[1000.]*80};b,native=call(sid,cols);bp,project=call_project(sid,cols);bb,q=series(d['name'],cols,d['parameters'],d['lookback'],d['kind']);assert all(equal(v,r,t)for vv,rr in zip(project,q)for v,r,t in zip(vv,rr,d['output_types']));checks.append({'source_id':sid,'fixture':'down_thenexactsum_up_one_eighth_but_floatHLCtie','project_vectors':len(project),'project_all_math_pass':True,'native_last':native[-1],'project_last':project[-1],'reference80_last':list(map(str,q[-1]))})
(H/'project_boundary_tests.json').write_text(json.dumps({'checks':checks,'native_profile_differences_retained':True,'tolerance_unchanged':True,'public_artificial_inputs_only':True,'source_body_reads':0},indent=2)+'\n');print('projectboundary',len(checks),'allpass')
