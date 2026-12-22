from pathlib import Path
from datetime import datetime,timezone,timedelta
import sys,json
import pandas as pd
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'fam_calendar_lag_gate_v1'))
import test_lag_gate as fixtures
import oracle
checks=[]
for label,v in [('UTCdatetime',datetime(2010,1,4,21,tzinfo=timezone.utc)),('Timestamp',pd.Timestamp('2010-01-04T21:00:00Z')),('offsetTimestamp',pd.Timestamp('2010-01-05T08:00:00+11:00')),('offsetdatetime',datetime(2010,1,5,8,tzinfo=timezone(timedelta(hours=11))))]:
 assert oracle.at(v)==oracle.at(v.isoformat())==datetime(2010,1,4,21,tzinfo=timezone.utc)
 checks.append(label)
for v in [None,pd.NaT,datetime(2010,1,4,21),pd.Timestamp('2010-01-04T21:00:00'),'2010-01-04T21:00:00','NaT','bad',1,True]:
 assert oracle.at(v)is None,(repr(v),oracle.at(v))
 checks.append('reject:'+repr(v))
for clock in [pd.Timestamp(fixtures.LAG_KNOWN),datetime.fromisoformat(fixtures.LAG_KNOWN),pd.Timestamp('2010-01-05T08:00:00+11:00')]:
 for variant in ['PASS','LOWPRICE','LATE','UNKNOWN']:
  b=dict(own=fixtures.current(),prefix=fixtures.prefix(),rows=[[fixtures.row(j)]for j in range(1,6)])
  for r in b['rows']:r[0]['assumed_available_at']=clock
  b['prefix']['count_chain_known_at']=pd.Timestamp(fixtures.KNOWN)
  if variant=='LOWPRICE':b['rows'][0][0]['last_observed_closeunadj']=4.0
  if variant=='LATE':b['rows'][0][0]['assumed_available_at']=pd.Timestamp(fixtures.FUTURE)
  if variant=='UNKNOWN':b['rows'][0][0]['assumed_available_at']=pd.NaT
  before=oracle.expected(b)
  wire=json.loads(json.dumps(b,default=str));after=oracle.expected(wire)
  assert before==after,(variant,before,after)
  expectedstate={'PASS':'PENDING_REFERENCE_AND_RETURN_POLICY','LOWPRICE':'SOURCE_NULL','LATE':'HELD_LAG_EVIDENCE','UNKNOWN':'HELD_LAG_EVIDENCE'}[variant]
  assert before['state_candidate']==expectedstate
  checks.append('whole_bundle_wire_equivalence:'+variant)
result=dict(status='TYPED_TIMESTAMP_AND_ISO_EXPECTATION_EQUIVALENCE_PASSED',checks=len(checks),source_scalar_type='aware datetime and pandas.Timestamp; ISO wire; naive/NaT rejected',market_payload_opens=0,gate_outputs_opened=0,formal_credit=0)
with (HERE/'TEST_RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(result))
