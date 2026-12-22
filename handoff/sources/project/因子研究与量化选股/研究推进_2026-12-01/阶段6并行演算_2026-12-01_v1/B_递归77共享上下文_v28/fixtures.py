"""New nonconstant artificial OHLCV, explicit synthetic seed/calendar; no REAL inputs."""
from datetime import date,datetime,timedelta,timezone
import calendar

def fixture(months=12):
 ids=['ARTIFICIAL:REC_NEW_A','ARTIFICIAL:REC_NEW_B'];cal=[];rows=[]
 for m in range(months):
  y,mo=divmod(2012*12+m,12);mo+=1;days=[d for d in range(1,calendar.monthrange(y,mo)[1]+1)if date(y,mo,d).weekday()<5][:16]
  for day in days:cal.append(dict(date=f'{y:04d}-{mo:02d}-{day:02d}',close_at=f'{y:04d}-{mo:02d}-{day:02d}T20:00:00Z'))
 for i,c in enumerate(cal):c['ready_at']=cal[i+1]['close_at']if i+1<len(cal)else(datetime.fromisoformat(c['close_at'].replace('Z','+00:00'))+timedelta(days=1)).isoformat()
 for j,p in enumerate(ids):
  for i,c in enumerate(cal):
   b=70+j*21+i*.125+((i*(j+5))%23)*.0625;o=b+((i+j)%7-3)*.125;cl=b+((3*i+j)%9-4)*.125;v=dict(open=o,close=cl,high=max(o,cl)+1.5+(i%5)*.125,low=min(o,cl)-1.25,volume=1000+i*7+j*117+(i%11)*93)
   units={f:'USD_PER_SNAPSHOT_SPLIT_SHARE'for f in ['open','high','low','close']};units['volume']='SNAPSHOT_SPLIT_SHARES'
   rows.append(dict(security_id=p,index=i,observed=True,fields={f:dict(value=float(x),state='VALID',source_field='stocks.'+f,unit=units[f],available_at=c['ready_at'],locator=f'ARTIFICIAL:B28:{p}:{i}:{f}')for f,x in v.items()}))
 ends=[len(cal)-17,len(cal)-1];ctx=dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_B28_FIXED_UNITS',calendar_id='ARTIFICIAL_B28_16SESSION_LOGICAL_NOT_NYSE',ids=ids,calendar=cal,rows=rows,schedules=[dict(period_id=cal[t]['date'][:7].replace('-',''),index=t,signal_at=(datetime.fromisoformat(cal[t]['ready_at'].replace('Z','+00:00'))+timedelta(seconds=9)).isoformat(),output_ids=ids[:])for t in ends]);return dict(origin='ARTIFICIAL',context=ctx,seed=dict(policy='DECLARED_CONTEXT_SEED_NO_RESET',indices={p:0 for p in ids}))
def cell(x,p,i,f):return next(r for r in x['context']['rows']if r['security_id']==p and r['index']==i)['fields'][f]
