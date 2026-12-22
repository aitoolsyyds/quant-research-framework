from pathlib import Path
import copy,json
from native import C,call
from predicate_oracle import answer
H=Path(__file__).resolve().parent;checks=[]
for name in ['cdlhikkake','cdlhikkakemod']:
 sid='TALIB::'+name.upper();n=C[sid]['container_bars'];d={'open':[10.]*n,'high':[15.]*n,'low':[5.]*n,'close':[10.]*n}
 tail=[(10.,14.,6.,10.),(10.,13.,7.,10.),(9.,12.,6.,9.)]if name=='cdlhikkake'else[(10.,15.,5.,10.),(7.,14.,6.,6.5),(9.,13.,7.,9.),(8.,12.,6.,8.)]
 for i,row in enumerate(tail,n-len(tail)):
  for f,x in zip(['open','high','low','close'],row):d[f][i]=x
 addition=[(9.,11.,7.,9.),(10.,14.,8.,13.5)]if name=='cdlhikkake'else[(9.,11.,7.,10.8),(9.,10.,8.,9.),(10.,14.,9.,13.5)]
 for row in addition:
  for f,x in zip(['open','high','low','close'],row):d[f].append(x)
 _,ys=call(sid,d);q,trace=answer(sid,d,trace=True,mode='batch_from_lookback');assert ys[-1]==q==-100;assert ys[-1]!=200;checks.append({'source_id':sid,'case':'new_bear_pattern_preempts_prior_bull_confirmation','columns':d,'expected_manual':-100,'native':ys[-1],'exact_bounded_state':q,'trace':trace,'pass':True})
(H/'state_priority_tests.json').write_text(json.dumps({'status':'PASS_MANUAL_NEW_PATTERN_PRIORITY','checks':checks,'source_body_reads':0},ensure_ascii=False,indent=2)+'\n');print('2 state priority manualfixtures passed')
