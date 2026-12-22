"""Artificial values/public calendar only. Never opens A real price packet."""
from pathlib import Path
from datetime import date,datetime,timezone
import copy,csv,hashlib,json
import pandas as pd
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import real_entry as e
from input_adapter import adapt_row,GRID_FIELDS
from numeric_reference import PinnedRSIOracle
H=Path(__file__).resolve().parent;p=json.loads((H/'policy.json').read_text());checks=[];data_attempts=[]
def forbidden(*a,**k):data_attempts.append(str(a[:1]));raise AssertionError('ARTIFICIAL_TASK_REAL_DATA_ACCESS')
pq.ParquetFile=forbidden;pq.read_table=forbidden;ds.dataset=forbidden
def reject(name,fn):
 try:fn()
 except (ValueError,AssertionError):checks.append({'name':name,'status':'REJECTED'});return
 raise AssertionError(name+' accepted')
v1=e._v1(p)
with Path(p['calendar_reference']['path']).open(newline='')as f:cal=list(csv.DictReader(f))
m={'expected_sessions_per_security':756};dates,closes,avail,signal=e._validate_calendar(cal,p,m,v1);checks.append({'name':'public756_calendar_bound','status':'PASS'})
bad=copy.deepcopy(cal);bad.pop(7);bad[6]['assumed_available_at']=bad[7]['close_at'];reject('concealed_missing_session',lambda:e._validate_calendar(bad,p,{'expected_sessions_per_security':755},v1))
bad=copy.deepcopy(cal);bad[7]['close_at']='2018-01-11T21:00:01Z';bad[6]['assumed_available_at']=bad[7]['close_at'];reject('concealed_midcalendar_clock',lambda:e._validate_calendar(bad,p,m,v1))
row={k:None for k in GRID_FIELDS};row.update(native_security_id=107345,security_id='SHARADAR:107345',session_date=pd.Timestamp('2018-01-02'),origin='REAL',source_observation_present=False)
mapped=adapt_row(row,p,e.fail);assert mapped['close']is None and mapped['source_row_id']is None and mapped['source_present']is False;assert e._validate_row(mapped,p,{'snapshot_id':p['snapshot_id']},closes)[0]=='SHARADAR:107345';checks.append({'name':'artificial_absent_slot_no_zero_or_locator','status':'PASS'})
reject('future_extra_column',lambda:adapt_row(dict(row,forward_return=0),p,e.fail))
reject('unknown_real_publication_filled',lambda:adapt_row(dict(row,published_at=datetime(2018,1,2,tzinfo=timezone.utc)),p,e.fail))
reject('absent_slot_fake_locator',lambda:adapt_row(dict(row,parquet_physical_ordinal=0),p,e.fail))
reject('nonmidnight_date',lambda:adapt_row(dict(row,session_date=pd.Timestamp('2018-01-02T00:00:00.000000001')),p,e.fail))
reject('wrong_native',lambda:e._validate_row(dict(mapped,permaticker=108317),p,{'snapshot_id':p['snapshot_id']},closes))
reject('non_REAL_row',lambda:adapt_row(dict(row,origin='ARTIFICIAL'),p,e.fail))
# Pure accepted numeric kernel, not the REAL entry and not ArtificialInput conversion.
class MetadataReader:
 def read_for_use(self,*a,**k):raise AssertionError('purekerneltestdoesnotinvokeformalguard')
calc=v1.Calculator(reader=MetadataReader());oracle=PinnedRSIOracle(p);numeric=[]
for label,values in [('up',[100+i for i in range(60)]),('down',[160-i for i in range(60)]),('flat',[100.0]*60),('ties',[100,100,102,101,101,103]*10)]:
 result=calc.kernel(values,period=14);numeric.append(oracle.compare('ARTIFICIAL::'+label,values,result));checks.append({'name':'numeric_'+label,'status':'PASS'})
x=[100+(i%9)for i in range(60)];a=calc.kernel(x);b=calc.kernel(x+[101,104,99]);assert all((pd.isna(q)and pd.isna(w))or q==w for q,w in zip(a,b));checks.append({'name':'future_append_prefix_invariance','status':'PASS'})
reject('public_real_missing_authorization',lambda:e.calculate_real())
assert not data_attempts
report={'status':'PASS_V3_ARTIFICIAL_AND_PUBLIC_CALENDAR_ONLY','checks':checks,'count':len(checks),'numeric_C_comparisons':numeric,'real_price_packet_reads':0,'real_security_values':0,'data_attempts':data_attempts,'frozen_components':{n:hashlib.sha256((H/n).read_bytes()).hexdigest()for n in ['real_entry.py','input_adapter.py','policy.json','numeric_reference.py','runner.py']}}
(H/'artificial_v3_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':report['status'],'checks':len(checks),'artificial_C_values_compared':sum(x['values_compared']for x in numeric),'real_price_packet_reads':0}))
