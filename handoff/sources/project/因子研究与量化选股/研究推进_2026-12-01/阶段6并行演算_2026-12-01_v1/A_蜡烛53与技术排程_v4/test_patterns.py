from pathlib import Path
import json,math,copy
from native import C,call
from predicate_oracle import answer,Oracle
H=Path(__file__).resolve().parent;fixtures=json.loads((H/'discovered_fixtures.json').read_text());checks=[];issues=[];frozen={}
def examine(sid,cols,kind,expected=None,strict=True):
 b,ys=call(sid,cols);assert b==C[sid]['lookback']and len(ys)==len(cols['open'])-b;native=ys[-1];mode='source_window'if len(cols['open'])==C[sid]['container_bars']else'batch_from_lookback';q,trace=answer(sid,cols,True,True,mode=mode);floating=answer(sid,cols,False,mode=mode);r={'source_id':sid,'case':kind,'native':native,'fresh_rational':q,'fresh_binary64':floating,'rational_match':native==q,'fresh_float_match':native==floating,'expected_manual':expected,'manual_match':expected is None or native==expected}
 if expected is not None:assert native==expected and q==expected,(sid,kind,native,q,expected)
 if strict:assert native==q,(sid,kind,native,q)
 if native!=q or native!=floating:issues.append(r|{'disposition':'LOCAL_FLOAT_THRESHOLD_BRANCH_LIMIT_NO_TOLERANCE_WIDENING','trace':trace})
 checks.append(r);return r
for sid,c in C.items():
 assert fixtures[sid],sid;n=c['container_bars'];flat={f:[10.]*n for f in ['open','high','low','close']};examine(sid,flat,'manual_allflat_negative',0)
 frozen[sid]=[]
 for idx,w in enumerate(fixtures[sid]):
  r=examine(sid,w['columns'],'nonzero_witness_'+str(idx),w['expected_exact_rational']);assert r['native']!=0;frozen[sid].append(w|{'exact_trace':answer(sid,w['columns'],True,True)[1]})
 cols=copy.deepcopy(fixtures[sid][0]['columns'])
 for direction in [0.,math.inf,-math.inf]:
  d=copy.deepcopy(cols);op=d['open'][-1];close=op if direction==0 else math.nextafter(op,direction);d['close'][-1]=close;d['high'][-1]=max(d['high'][-1],op,close);d['low'][-1]=min(d['low'][-1],op,close);examine(sid,d,'current_body_color_equality_'+str(direction),strict=False)
 # Exact/touching body gap as an independently specified geometry boundary.
 previous_max=max(cols['open'][-2],cols['close'][-2]);current_min=min(cols['open'][-1],cols['close'][-1])
 for direction in [0.,math.inf,-math.inf]:
  target=previous_max if direction==0 else math.nextafter(previous_max,direction);delta=target-current_min;d=copy.deepcopy(cols)
  for f in d:d[f][-1]+=delta
  assert d['low'][-1]<=min(d['open'][-1],d['close'][-1])and d['high'][-1]>=max(d['open'][-1],d['close'][-1]);examine(sid,d,'body_gap_touch_ulp_'+str(direction),strict=False)
# Manual state fixtures, independent construction, not discovered native flags.
for name in ['cdlhikkake','cdlhikkakemod']:
 sid='TALIB::'+name.upper();n=C[sid]['container_bars'];d={f:[10.]*n for f in ['open','high','low','close']}
 # A broad range prehistory prevents accidental nested patterns and supplies Near average.
 d['high']=[15.]*n;d['low']=[5.]*n
 if name=='cdlhikkake':tail=[(10.,14.,6.,10.),(10.,13.,7.,10.),(9.,12.,6.,9.)]
 else:tail=[(10.,15.,5.,10.),(7.,14.,6.,6.5),(9.,13.,7.,9.),(8.,12.,6.,8.)]
 for j,row in enumerate(tail,n-len(tail)):
  for f,x in zip(['open','high','low','close'],row):d[f][j]=x
 examine(sid,d,'manual_new_pattern_detect',100)
 # Append nonpattern bar closes strictly above saved previous high13 ->200.
 confirmed={f:v+[14. if f=='close'else 16. if f=='high'else 8. if f=='low'else 14.]for f,v in d.items()};examine(sid,confirmed,'manual_nextbar_confirmation',200)
 # At exactly saved high the strict close crossing is not confirmation.
 touched={f:v+[13. if f=='close'else 16. if f=='high'else 8. if f=='low'else 13.]for f,v in d.items()};examine(sid,touched,'manual_confirmation_touch_is_not_cross',0)
 # Three neutral bars expire the 3-session window, the fourth crossing is too late.
 expired=copy.deepcopy(d)
 for k in range(3):
  for f,x in zip(['open','high','low','close'],[10.,14.,5.,10.]):expired[f].append(x)
 for f,x in zip(['open','high','low','close'],[14.,16.,5.,14.]):expired[f].append(x)
 examine(sid,expired,'manual_day4_confirmation_expired',0)
# Harami and HaramiCross exact border80 / strict containment100 independently specified.
for name in ['cdlharami','cdlharamicross']:
 sid='TALIB::'+name.upper();n=C[sid]['container_bars'];d={'open':[10.]*n,'close':[11.]*n,'high':[14.]*n,'low':[6.]*n}
 for f,x in zip(['open','high','low','close'],[10.,15.,9.,14.]):d[f][-2]=x
 for f,x in zip(['open','high','low','close'],[12.,12.,12.,12.]):d[f][-1]=x
 examine(sid,d,'manual_strict_containment100',-100)
 for f,x in zip(['open','high','low','close'],[14.,14.,14.,14.]):d[f][-1]=x
 examine(sid,d,'manual_equal_border80',-80)
# Preserve candidate discovery and threshold disagreements explicitly.
report={'status':'ARTIFICIAL53_NONZERO_NEGATIVE_BOUNDARY_COMPLETE_WITH_LOCAL_LIMITS','checks':checks,'count':len(checks),'53_nonzero_covered':len(frozen),'boundary_issue_count':len(issues),'source_data_reads':0,'expected_provenance':'manual state/harami answers plus native-guided artificial witnesses evaluated by independently fresh rational threshold/source-derived predicates; NOT independent original-paper semantic proof'};(H/'test_results.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');(H/'boundary_limits.json').write_text(json.dumps(issues,ensure_ascii=False,indent=2)+'\n');(H/'frozen_fixtures.json').write_text(json.dumps(frozen,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'checks':len(checks),'nonzero53':len(frozen),'boundary_limits':len(issues)}))
