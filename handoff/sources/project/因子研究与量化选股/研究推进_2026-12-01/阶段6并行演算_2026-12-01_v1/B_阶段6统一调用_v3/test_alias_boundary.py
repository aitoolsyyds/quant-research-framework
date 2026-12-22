"""ARTIFICIAL aggregate/repair-valid candles, isolate shared alias N1 gate."""
from pathlib import Path
import json,hashlib
from datetime import date,datetime,timezone,timedelta
import worker
H=Path(__file__).resolve().parent;r=json.loads((H/'registry.json').read_text());g=r['groups']['Volume_HL'];results=[]
original_module=worker.module
for valid_count in [11,12]:
 rows=[dict(native_security_id=1,session_date=date(2020,12,1)+timedelta(days=i),source_observation_present=True,high=110.,low=90.,close=100.,volume=1.,assumed_available_at=datetime(2021,1,4,21,tzinfo=timezone.utc))for i in range(valid_count+1)]
 worker.price_inputs=lambda c:rows
 worker.checked_price=lambda *a:'VALID'  # Field quality not tested by this aggregate boundary fixture.
 count=[]
 def module(name,p):
  op=original_module(name,p);actual=op.cs_hl
  def cs(*args):count.append(1);return actual(*args)
  op.cs_hl=cs;return op
 worker.module=module
 worker.row=lambda rt,c,sec,v,status,*args,**kwargs:dict(source=rt['_sid'],raw=v,status=status)
 routes=[dict(_sid=s)for s in ['JKP153:bidaskhl_21d','JKP153:rvolhl_21d','OSAP:2026.10:BidAskSpread']]
 actual=worker.market(g,dict(IDs=[1],endpoint='2020-12-31',field_masks={}),routes)
 assert len(count)==1
 assert actual[0]['status']=='VALID'
 assert(actual[2]['raw']is None)==(valid_count<12)
 assert actual[2]['status']==('INSUFFICIENT_SOURCE_N1'if valid_count<12 else'VALID')
 if valid_count==12:assert actual[0]['raw']==actual[2]['raw']
 results.append(dict(N1=valid_count,actual=actual,CS_calls=len(count)))
(H/'alias_boundary_result.json').write_text(json.dumps(dict(status='PASS',origin='ARTIFICIAL',cases=results,scope='actual worker.market, real parent pure kernel, synthetic already-quality-valid inputs; no guard/time/real-data claims'),indent=2)+'\n');print('PASS 2')
