from datetime import datetime,date,timedelta,timezone
import calendar

def iso(x):return x.isoformat().replace('+00:00','Z')
def fixture(nmonths=60):
 ids=['ARTIFICIAL:A','ARTIFICIAL:B'];cal=[];rows=[]
 for m in range(nmonths):
  yy=2015+m//12;mm=m%12+1;ds=[date(yy,mm,d)for d in range(1,calendar.monthrange(yy,mm)[1]+1)if date(yy,mm,d).weekday()<5][:16]
  for d in ds:cal.append({'date':d.isoformat(),'close_at':iso(datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc))})
 for i,c in enumerate(cal):c['ready_at']=cal[i+1]['close_at']if i+1<len(cal)else iso(datetime.fromisoformat(c['close_at'].replace('Z','+00:00'))+timedelta(days=1))
 units={f:'USD_PER_SNAPSHOT_SPLIT_SHARE'for f in['open','high','low','close']};units.update(volume='SNAPSHOT_SPLIT_SHARES',closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',closeunadj='USD_PER_EVENT_DATE_SHARE')
 for j,p in enumerate(ids):
  for t,c in enumerate(cal):
   base=100+j*13+t/8+((t*(j+3))%19)/16;o=base+((t+j)%7-3)/8;cl=base+((t*3+j)%9-4)/8
   vals={'open':o,'close':cl,'high':max(o,cl)+1.5,'low':min(o,cl)-1.5,'volume':1000+t*3+j*111+(t%13)*700,'closeadj':cl*(1+j/16),'closeunadj':cl*(1+j/8)}
   rows.append({'security_id':p,'index':t,'observed':True,'fields':{f:{'value':float(v),'state':'VALID','source_field':'stocks.'+f,'unit':units[f],'available_at':c['ready_at'],'locator':f'ARTIFICIAL:{p}:{t}:{f}'}for f,v in vals.items()}})
 ends=[len(cal)-17,len(cal)-1]
 return {'origin':'ARTIFICIAL','snapshot':'ARTIFICIAL_FIXED_1','calendar_id':'ARTIFICIAL_16_LOGICAL_SESSIONS_PER_MONTH_NOT_NYSE','ids':ids,'calendar':cal,'rows':rows,'schedules':[{'period_id':cal[t]['date'][:7].replace('-',''),'index':t,'signal_at':cal[t]['ready_at'],'output_ids':ids[:]}for t in ends]}
def cell(x,p,t,f):return next(r for r in x['rows']if r['security_id']==p and r['index']==t)['fields'][f]
