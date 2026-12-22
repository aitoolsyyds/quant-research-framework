"""Literal synthetic inputs only. Not exchange calendars or real security samples."""
from datetime import datetime,timedelta,timezone
from copy import deepcopy
from context import UNITS

def iso(d):return d.isoformat().replace('+00:00','Z')
def cell(field,value,at,p,t):return {'value':float(value)if value is not None else None,'state':'VALID'if value is not None else'SOURCE_NULL','unit':UNITS[field],'currency_basis':'USD_FIXED_SNAPSHOT','available_at':at,'locator':f'ARTIFICIAL:{p}:{t}:{field}'}
def fixture(freq='daily',nids=12,nperiods=260):
 ids=[f'ARTIFICIAL:S{i:02d}'for i in range(nids)];cal=[];pools=[];rows=[]
 start=datetime(2000,1,3,21,tzinfo=timezone.utc);day=start
 for t in range(nperiods):
  if freq=='daily':
   while day.weekday()>4:day+=timedelta(days=1)
   close=day;day+=timedelta(days=1);period=close.date().isoformat();ready=close+timedelta(days=3 if close.weekday()==4 else 1)
  else:
   y=2000+t//12;m=t%12+1;close=datetime(y,m,1,21,tzinfo=timezone.utc);period=f'{y:04d}{m:02d}';ready=close+timedelta(seconds=1)
  cal.append({'period_id':period,'close_at':iso(close),'input_ready_at':iso(ready)})
  members=ids[:-1]if t%7==0 else ids[:]
  pools.append({'expected_members':members[:],'members':members[:],'unknown_candidates':[],'known_at':iso(close),'qualification_version':'ARTIFICIAL_DYNAMIC_MEMBERSHIP_1'})
  for i,p in enumerate(ids):
   if freq=='daily':
    base=100+5*i+t/4+((t*(i+2))%17)/16
    o=base+((i+t)%5-2)/8;c=base+((3*i+2*t)%7-3)/8
    fields={'open':o,'close':c,'high':max(o,c)+1+(i%3)/8,'low':min(o,c)-1,'volume':1000+30*i+((t*(i+3))%53)*8+t%11}
   else:
    # Older long momentum decreases with i; recent five-month momentum increases.
    idx=1000+(nids-i)*t if t<=nperiods-9 else 1000+(nids-i)*(nperiods-9)+(i+1)*(t-(nperiods-9))*30
    fields={'price_index':idx,'monthly_volume':1000+100*i+(t%3)*10}
   r={'security_id':p,'index':t,'fields':{f:cell(f,v,cal[-1]['input_ready_at'],p,t)for f,v in fields.items()}}
   if freq=='monthly':r['observation_count']={'lower':40+t,'upper':40+t,'available_at':cal[-1]['input_ready_at'],'locator':f'ARTIFICIAL:COUNT:{p}:{t}'}
   rows.append(r)
 endpoints=[nperiods-2,nperiods-1]
 return {'origin':'ARTIFICIAL','frequency':freq,'calendar_id':'ARTIFICIAL_LOGICAL_COMPLETE_1','snapshot_id':'ARTIFICIAL_FIXED_1','ids':ids,'calendar':cal,'pools':pools,'rows':rows,'schedules':[{'period_id':cal[t]['period_id'],'asof_index':t,'signal_available_at':iso(datetime.fromisoformat(cal[t]['input_ready_at'].replace('Z','+00:00'))+timedelta(seconds=1)),'output_ids':ids[:],'eligibility_known_at':cal[t]['close_at']}for t in endpoints]}
def row(dto,p,t):return next(r for r in dto['rows']if r['security_id']==p and r['index']==t)
