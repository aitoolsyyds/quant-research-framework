from pathlib import Path
from copy import deepcopy
import sys,json
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'fam_calendar_lag_gate_v1'))
# Import fixture builders only: run() is not called, so frozen directory is not written.
import test_lag_gate as fixture
import lag_gate
import oracle
cases=[]
for j in range(1,6):
 for variant in ['normal','absent','lowprice','lateprice','unknownprice','returnnull','pastineligible','leftcensor']:
  b=dict(own=fixture.current(),prefix=fixture.prefix(),rows=[[fixture.row(k)]for k in range(1,6)])
  r=b['rows'][j-1][0]
  if variant=='absent':b['rows'][j-1]=[]
  elif variant=='lowprice':r['last_observed_closeunadj']=4.0
  elif variant=='lateprice':r['assumed_available_at']=fixture.FUTURE
  elif variant=='unknownprice':r['nominal_price_quality_ready']=False
  elif variant=='returnnull':r['monthly_price_index_return_last_observed']=None
  elif variant=='pastineligible':r['past_output_eligible']=False
  elif variant=='leftcensor':r['vendor_left_censored']=True;r['FirmAge_value']=None
  w=oracle.expected(b)
  ev=[lag_gate.classify_lag(b['own']['native'],b['own']['month'],k,b['own']['signal_available_at'],b['prefix'],rows)for k,rows in enumerate(b['rows'],1)]
  got=lag_gate.aggregate(b['own'],ev)
  assert w['lag_statuses']==[e['status']for e in ev]and w['state_candidate']==got['state_candidate'],(j,variant,w,got)
  cases.append(dict(lag=j,variant=variant,status=got['state_candidate']))
assert oracle.lagmonth('2010-01',5)=='2009-08'
result=dict(status='ARTIFICIAL_ADAPTER_ORACLE_AGREES_WITH_FROZEN_GATE',cases=len(cases),real_market_payload_opens=0,final_factor_certified=False,formal_credit=0)
with (HERE/'TEST_RESULT.json').open('x')as f:json.dump(result,f,indent=2)
print(json.dumps(result))
