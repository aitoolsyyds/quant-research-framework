"""Independent C42 synthetic generator; no market observations or old outputs."""
from datetime import date,datetime,timedelta,timezone
import calendar

def fixture():
 ids=['ARTIFICIAL:C42_A','ARTIFICIAL:C42_B']; cal=[]; rows=[]
 for m in range(40):
  y=2010+m//12; mo=m%12+1
  ds=[date(y,mo,d) for d in range(1,calendar.monthrange(y,mo)[1]+1) if date(y,mo,d).weekday()<5][:18]
  cal += [dict(date=d.isoformat(),close_at=d.isoformat()+'T21:00:00Z') for d in ds]
 for t,c in enumerate(cal):c['ready_at']=cal[t+1]['close_at'] if t+1<len(cal) else (datetime.fromisoformat(c['close_at'].replace('Z','+00:00'))+timedelta(days=1)).isoformat().replace('+00:00','Z')
 units={f:'USD_PER_SNAPSHOT_SPLIT_SHARE' for f in ['open','high','low','close']}
 units.update(volume='SNAPSHOT_SPLIT_SHARES',closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',closeunadj='USD_PER_EVENT_DATE_SHARE')
 for j,s in enumerate(ids):
  for t,c in enumerate(cal):
   b=50+j*17+t/4+((t*(j+5))%23)/16
   o=b+((t+j)%5-2)/8; cl=b+((t*7+j)%11-5)/8
   vals=dict(open=o,close=cl,high=max(o,cl)+1.5,low=min(o,cl)-1.5,volume=1000+17*t+120*(t%11)**2+300*j,closeadj=cl*(1+(j+1)/16),closeunadj=cl*(2+j/8))
   rows.append(dict(security_id=s,index=t,observed=True,fields={f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit=units[f],available_at=c['ready_at'],locator=f'ARTIFICIAL:C42_GENERATOR:{s}:{t}:{f}') for f,v in vals.items()}))
 return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_C42_NEW_1',calendar_id='ARTIFICIAL_18_LOGICAL_WEEKDAYS_PER_MONTH_NOT_NYSE',ids=ids,calendar=cal,rows=rows,schedules=[dict(period_id=cal[t]['date'][:7].replace('-',''),index=t,signal_at=cal[t]['ready_at'],output_ids=ids[:]) for t in [701,719]])

def cell(dto,s,t,f):return dto['rows'][dto['ids'].index(s)*len(dto['calendar'])+t]['fields'][f]
