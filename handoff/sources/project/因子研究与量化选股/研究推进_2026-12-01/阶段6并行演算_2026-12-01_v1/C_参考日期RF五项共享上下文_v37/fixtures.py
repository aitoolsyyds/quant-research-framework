"""Two synthetic classes, two completed months; no exchange/vendor claims."""
from datetime import datetime,date,timedelta,timezone
import calendar
from component import UNITS,MASK_ROUTE,RF_ROUTE

def iso(x):return x.isoformat().replace('+00:00','Z')
def monthid(d):return f'{d.year:04d}{d.month:02d}'
def fixture():
 start=date(2018,12,31);end=date(2021,1,4);dates=[];d=start
 while d<=end:
  if d.weekday()<5:dates.append(d)
  d+=timedelta(days=1)
 sessions=[]
 for i,d in enumerate(dates):
  nxt=dates[i+1]if i+1<len(dates)else dates[i]+timedelta(days=1)
  sessions.append({'date':d.isoformat(),'close_at':iso(datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)),'input_ready_at':iso(datetime.combine(nxt,datetime.min.time(),timezone.utc)+timedelta(hours=21))})
 ids=['ARTIFICIAL:A','ARTIFICIAL:B'];rows=[];snap='ARTIFICIAL_SAME_SNAPSHOT_1'
 for j,p in enumerate(ids):
  price=100.
  for i,s in enumerate(sessions):
   if i:price*=1+((i%9)-4)*(j+1)/1024
   vals={'price_index':price,'price_split':100+(i%31)*(j+1)+j*10,'volume':1000+((i*7)%37)*20+j*100}
   fields={f:{'value':float(v),'state':'VALID','source_field':UNITS[f][0],'unit':UNITS[f][1],'snapshot_id':snap,'assumed_available_at':s['input_ready_at'],'locator':f'ARTIFICIAL:{p}:{s["date"]}:{f}'}for f,v in vals.items()}
   rows.append({'security_id':p,'date':s['date'],'fields':fields})
 def next_month_ready(y,m):
  last=date(y,m,calendar.monthrange(y,m)[1]);return next(s['close_at']for s in sessions if date.fromisoformat(s['date'])>last)
 months=sorted({(d.year,d.month)for d in dates if d<=date(2020,12,31)})
 rf=[{'month':f'{y:04d}{m:02d}','state':'VALID','value':float((m%4)+1)/16,'assumed_available_at':next_month_ready(y,m),'locator':f'ARTIFICIAL:MONTHLY_RF:{y}{m:02d}'}for y,m in months]
 ff=[]
 for s in sessions:
  d=date.fromisoformat(s['date'])
  if d>date(2020,12,31):continue
  ff.append({'date':s['date'],'state':'KNOWN','market_nonmissing':True,'assumed_available_at':next_month_ready(d.year,d.month),'locator':'ARTIFICIAL:FF3_MASK:'+s['date']})
 schedules=[{'period_id':f'{y}12','score_at':next_month_ready(y,12),'output_ids':ids[:]}for y in[2019,2020]]
 return {'origin':'ARTIFICIAL','calendar_id':'ARTIFICIAL_WEEKDAY_LOGICAL_NOT_NYSE','snapshot_id':snap,'ids':ids,'sessions':sessions,'rows':rows,'ff3':{'family':'FF3','route_id':MASK_ROUTE,'value_kind':'BOOL_DATE_VALIDITY_ONLY','rows':ff},'rf':{'route_id':RF_ROUTE,'frequency':'monthly','unit':'PERCENT_PER_MONTH','rows':rf},'schedules':schedules}

def cell(dto,p,d,f):return next(r for r in dto['rows']if r['security_id']==p and r['date']==d)['fields'][f]
