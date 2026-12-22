"""Independent public/artificial S09 QA; source formulas expected by literal Fraction."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction as F
from decimal import Decimal,localcontext
from copy import deepcopy
import json,sys,os,calendar,resource,time,importlib.machinery
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;C=R.parent/'C_参考日期RF五项共享上下文_v37';PROJECT=R.parents[3]
B=json.loads((C/'dependency_bindings.json').read_text());allowed={Path(v['path']).resolve()for v in B.values()};runtime=R.parent.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime';reads=set();writes=set()
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve();write=bool(args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
 if not p.is_relative_to(PROJECT)or p.is_relative_to(PROJECT/'.venv-qlib'):return
 if write:
  if not p.is_relative_to(R):raise RuntimeError('WRITE_OUTSIDE_D35:'+str(p))
  writes.add(str(p));return
 if not(p.is_relative_to(R)or p.is_relative_to(C)or p in allowed or(p.is_relative_to(runtime)and p.suffix in ('.py','.pyc','.so','.json','.txt'))):raise RuntimeError('UNAUTHORIZED_PROJECT_READ:'+str(p))
 reads.add(str(p))
original=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,name):
 p=Path(loader.path).resolve()
 if p.is_relative_to(C)or p.is_relative_to(R)or p in allowed:return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return original(loader,name)
importlib.machinery.SourceFileLoader.get_code=source_only;sys.addaudithook(audit);sys.path.insert(0,str(C))
import component as target

def fixture():
 days=[];d=date(2015,12,31)
 while d<=date(2018,1,5):
  if d.weekday()<5:days.append(d)
  d+=timedelta(days=1)
 stamp=lambda d:datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc).isoformat();sessions=[dict(date=str(d),close_at=stamp(d),input_ready_at=stamp(days[i+1]if i+1<len(days)else d+timedelta(days=1)))for i,d in enumerate(days)]
 names=['ARTIFICIAL:D35A','ARTIFICIAL:D35B'];rows=[];snapshot='ARTIFICIAL_D35_SYNTHETIC'
 units={'price_index':('stocks.closeadj','VENDOR_SPLIT_DISTRIBUTION_ADJUSTED_USD_INDEX'),'price_split':('stocks.close','USD_PER_SNAPSHOT_SPLIT_SHARE'),'volume':('stocks.volume','SNAPSHOT_SPLIT_SHARES')}
 for j,p in enumerate(names):
  price=256.
  for i,s in enumerate(sessions):
   if i:price*=1+((7*i+j)%11-5)*(j+1)/1024
   vals=dict(price_index=price,price_split=(2000+11*j+2*(i%37))/16,volume=512+64*j+((i*5)%23)*16)
   rows.append(dict(security_id=p,date=s['date'],fields={f:dict(value=float(v),state='VALID',source_field=units[f][0],unit=units[f][1],snapshot_id=snapshot,assumed_available_at=s['input_ready_at'],locator=f'ARTIFICIAL:D35:{p}:{s["date"]}:{f}')for f,v in vals.items()}))
 def ready(y,m):return next(s['close_at']for s in sessions if s['date']>str(date(y,m,calendar.monthrange(y,m)[1])))
 ff=[dict(date=str(d),state='KNOWN',market_nonmissing=True,assumed_available_at=ready(d.year,d.month),locator='ARTIFICIAL:FF3:'+str(d))for d in days if d<=date(2017,12,31)]
 months=sorted({(d.year,d.month)for d in days if d<=date(2017,12,31)});rf=[dict(month=f'{y}{m:02d}',state='VALID',value=float(F(m%6+1,8)),assumed_available_at=ready(y,m),locator=f'ARTIFICIAL:RF:{y}{m}')for y,m in months]
 return dict(origin='ARTIFICIAL',calendar_id='ARTIFICIAL_D35_WEEKDAYS_NOT_EXCHANGE',snapshot_id=snapshot,ids=names,sessions=sessions,rows=rows,ff3=dict(family='FF3',route_id=target.MASK_ROUTE,value_kind='BOOL_DATE_VALIDITY_ONLY',rows=ff),rf=dict(route_id=target.RF_ROUTE,frequency='monthly',unit='PERCENT_PER_MONTH',rows=rf),schedules=[dict(period_id=f'{y}12',score_at=ready(y,12),output_ids=names[:])for y in [2016,2017]])

def literal(dto,sid,p,period):
 fields={r['date']:r['fields']for r in dto['rows']if r['security_id']==p};dates=[s['date']for s in dto['sessions']];masks={r['date']:r['market_nonmissing']for r in dto['ff3']['rows']};rates={r['month']:F.from_float(r['value'])/2100 for r in dto['rf']['rows']};end=int(period[:4])*12+int(period[4:])-1;width=1 if sid in ['rmax1_21d','rmax5_21d']else 6 if sid=='ami_126d'else 12;a=[]
 for prev,d in zip(dates,dates[1:]):
  m=date.fromisoformat(d).year*12+date.fromisoformat(d).month-1
  if not end-width+1<=m<=end or not masks[d]:continue
  price=lambda dt,f:F.from_float(fields[dt][f]['value']);ret=price(d,'price_index')/price(prev,'price_index')-1;a.append(dict(date=d,ret=ret,exc=ret-rates[d[:7].replace('-','')],P=price(d,'price_split'),V=price(d,'volume')))
 current=[x for x in a if x['date'][:7]==period[:4]+'-'+period[4:]]
 if sid=='prc_highprc_252d':return a[-1]['P']/max(x['P']for x in a)
 if sid=='rmax1_21d':return max(x['ret']for x in current)
 top=sum(sorted((x['ret']for x in current),reverse=True)[:5],F(0))/5
 if sid=='rmax5_21d':return top
 if sid=='ami_126d':return sum((abs(x['ret'])/x['P']/x['V']*1000000 for x in a),F(0))/len(a)
 xs=[x['exc']for x in a];n=len(xs);var=(sum(x*x for x in xs)-sum(xs,F(0))**2/n)/(n-1)
 with localcontext()as c:
  c.prec=100;dec=lambda v:Decimal(v.numerator)/Decimal(v.denominator);return dec(top)/dec(var).sqrt()

def run():
 started=time.monotonic();d=fixture();checks=[];answers=[];evidence={}
 def check(n,ok):assert ok,n;checks.append(n)
 def calc(short,dto):return target.calculate(target.request('JKP153:'+short),dto)
 def pick(z,p='ARTIFICIAL:D35A',period='201712'):return next(r for r in z['rows']if r['security_id']==p and r['period_id']==period)
 def cell(dto,p,day,f):return next(r for r in dto['rows']if r['security_id']==p and r['date']==day)['fields'][f]
 def rejected(n,fn):
  try:fn()
  except (ValueError,KeyError):check(n,True);return
  raise AssertionError('accepted '+n)
 outputs={}
 for sid in target.SPECS:
  z=target.calculate(target.request(sid),d);outputs[sid]=z;check('4 request keys '+sid,len(z['rows'])==4)
  for r in z['rows']:
   ans=literal(d,sid.split(':')[-1],r['security_id'],r['period_id'])
   with localcontext()as c:
    c.prec=100;v=Decimal(ans.numerator)/Decimal(ans.denominator)if isinstance(ans,F)else ans;got=Decimal.from_float(r['raw'])if r['raw']is not None else None;ok=got is not None and abs(got-v)<=Decimal('1e-12')+Decimal('1e-10')*abs(v)
   check('independent FractionDecimal '+sid+r['security_id']+r['period_id'],ok);answers.append(dict(source_id=sid,security_id=r['security_id'],period=r['period_id'],expected=str(v),actual=r['raw'],status=r['status']))
 # Monthly percent proxy exact role, not a fallback to monthly/daily decimal.
 for route in ['FRENCH_MONTHLY_RF','FRENCH_DAILY_VINTAGE_202609']:
  req=target.request('JKP153:rmax1_21d');req['RF_route']=route;rejected('reject alternate RF route '+route,lambda:target.calculate(req,d))
 for freq,unit in [('monthly','DECIMAL_PER_MONTH'),('daily','DECIMAL_PER_DAY')]:
  bad=deepcopy(d);bad['rf'].update(frequency=freq,unit=unit);rejected('reject alternate RF unit '+unit,lambda:calc('rmax1_21d',bad))
 bad=deepcopy(d);bad['ff3']['rows'][-1]['market_nonmissing']=0.5;rejected('FF3 numeric return forbidden',lambda:calc('rmax1_21d',bad))
 bad=deepcopy(d);bad['ff3']['family']='FF5';rejected('no FF family fallback',lambda:calc('rmax1_21d',bad))
 # Current false date excludes exactly one return, previous False is not an added filter.
 bad=deepcopy(d);masked='2017-12-15';next(r for r in bad['ff3']['rows']if r['date']==masked)['market_nonmissing']=False;got=pick(calc('rmax1_21d',bad));baseline=pick(outputs['JKP153:rmax1_21d']);check('bool false excludes one not zero or extra prev filter',got['selected_rows']==baseline['selected_rows']-1);ans=literal(bad,'rmax1_21d','ARTIFICIAL:D35A','201712');check('bool false independent raw maximum',abs(got['raw']-float(ans))<1e-12)
 # Missing reference is unresolved, not knownFalse; missing RF is not0.
 bad=deepcopy(d);bad['ff3']['rows']=[r for r in bad['ff3']['rows']if r['date']!=masked];z=calc('rmax1_21d',bad);check('missing reference scoped period held',pick(z)['status']=='HELD'and pick(z,period='201612')['status']=='VALID')
 bad=deepcopy(d);bad['rf']['rows']=[r for r in bad['rf']['rows']if r['month']!='201712'];check('missing RF nozero fallback',pick(calc('rmax1_21d',bad))['status']=='HELD')
 bad=deepcopy(d);next(r for r in bad['rf']['rows']if r['month']=='201712').update(state='SOURCE_NULL',value=None);check('known RF NULL is NULL not held or fill',pick(calc('rmax1_21d',bad))['status']=='NULL')
 bad=deepcopy(d)
 for r in bad['rf']['rows']:r['value']=0.
 check('explicit RF zero permitted',pick(calc('rmax5_rvol_21d',bad))['status']=='VALID')
 # Fields and single-source price delta remain bounded.
 bad=deepcopy(d);cell(bad,'ARTIFICIAL:D35A',masked,'volume')['unit']='USD';check('volume units AMI local only',pick(calc('ami_126d',bad))['status']=='HELD'and pick(calc('rmax1_21d',bad))['status']=='VALID'and pick(calc('ami_126d',bad),p='ARTIFICIAL:D35B')['status']=='VALID')
 bad=deepcopy(d);cell(bad,'ARTIFICIAL:D35A',masked,'price_split')['source_field']='stocks.closeadj';check('split price delta not index substitution',pick(calc('prc_highprc_252d',bad))['status']=='HELD'and pick(calc('rmax5_21d',bad))['status']=='VALID')
 req=target.request('JKP153:prc_highprc_252d');req['apply_adjfct']=True;rejected('no second adjustment',lambda:target.calculate(req,d))
 req=target.request('JKP153:rmax1_21d');req['source_id']='JKP153:cop_at';rejected('no new source enabled',lambda:target.calculate(req,d))
 bad=deepcopy(d);bad['origin']='REAL';rejected('no real delta extension',lambda:calc('prc_highprc_252d',bad))
 # Different dates: score completed month, not fixed21-row truncation.
 check('month lengths not literal21',pick(outputs['JKP153:rmax1_21d'],period='201612')['selected_rows']==22 and baseline['selected_rows']==21)
 for n in [14,15]:
  bad=deepcopy(d);ds=sorted(r['date']for r in bad['ff3']['rows']if r['date'].startswith('2017-12'))
  for r in bad['ff3']['rows']:
   if r['date']in ds[n:]:r['market_nonmissing']=False
  z=pick(calc('rmax1_21d',bad));check('month min15 '+str(n),z['selected_rows']==n and z['status']==('NULL'if n==14 else'VALID'))
 for n in [119,120]:
  bad=deepcopy(d);ds=sorted(r['date']for r in bad['ff3']['rows']if r['date'].startswith('2017'))
  for r in bad['ff3']['rows']:
   if r['date']in ds[n:]:r['market_nonmissing']=False
  z=pick(calc('prc_highprc_252d',bad));check('year ret_exc minimum120 '+str(n),z['counts']['ret_exc']==n and z['status']==('NULL'if n==119 else'VALID'))
  bad=deepcopy(d)
  for day in ds[n:]:cell(bad,'ARTIFICIAL:D35A',day,'price_split').update(value=None,state='SOURCE_NULL')
  z=pick(calc('prc_highprc_252d',bad));check('independent validprice minimum120 '+str(n),z['counts']['valid_price']==n and z['status']==('NULL'if n==119 else'VALID'))
 for n in [59,60]:
  bad=deepcopy(d);ds=sorted(r['date']for r in bad['ff3']['rows']if '2017-07'<=r['date'][:7]<='2017-12')
  for r in bad['ff3']['rows']:
   if r['date']in ds[n:]:r['market_nonmissing']=False
  z=pick(calc('ami_126d',bad));check('sixmonth ret_exc min60 '+str(n),z['counts']['ami_ret_exc']==n and z['status']==('NULL'if n==59 else'VALID'))
  bad=deepcopy(d)
  for day in ds[n:]:cell(bad,'ARTIFICIAL:D35A',day,'volume').update(value=None,state='SOURCE_NULL')
  z=pick(calc('ami_126d',bad));check('dolvol nonnull min60 '+str(n),z['counts']['ami_dolvol_nonnull']==n and z['status']==('NULL'if n==59 else'VALID'))
 # Ratio needs BOTH current-month15 and annual120; retain the current month while testing annual count.
 for n in [119,120]:
  bad=deepcopy(d);year=sorted(r['date']for r in bad['ff3']['rows']if r['date'].startswith('2017'));current=[day for day in year if day.startswith('2017-12')];keep=set(current+year[:n-len(current)])
  for r in bad['ff3']['rows']:
   if r['date'].startswith('2017')and r['date']not in keep:r['market_nonmissing']=False
  z=pick(calc('rmax5_rvol_21d',bad));check('rvol annual120 with full current month '+str(n),z['counts']['rvol_ret_exc']==n and z['counts']['rmax_ret_exc']==21 and z['status']==('NULL'if n==119 else'VALID'))
 for n in [14,15]:
  bad=deepcopy(d);ds=sorted(r['date']for r in bad['ff3']['rows']if r['date'].startswith('2017-12'))
  for r in bad['ff3']['rows']:
   if r['date']in ds[n:]:r['market_nonmissing']=False
  z=pick(calc('rmax5_21d',bad));check('rmax5 shares min15 '+str(n),z['counts']['rmax_ret_exc']==n and z['status']==('NULL'if n==14 else'VALID'))
 # Zero USD turnover remains a known nonnull observation but contributes no denominator ratio.
 bad=deepcopy(d);cell(bad,'ARTIFICIAL:D35A',masked,'volume')['value']=0.;z=pick(calc('ami_126d',bad));base=pick(outputs['JKP153:ami_126d']);check('AMI zero dollar volume counted nonnull but excluded ratio',z['status']=='VALID'and z['counts']['ami_dolvol_nonnull']==base['counts']['ami_dolvol_nonnull']and z['counts']['ami_positive_dolvol']==base['counts']['ami_positive_dolvol']-1)
 # Required modeled clocks; early month score never accepted merely because price exists.
 for name in ['ff3','rf']:
  bad=deepcopy(d);rr=next(r for r in bad[name]['rows']if r.get('date')==masked or r.get('month')=='201712');rr['assumed_available_at']='2099-01-01T00:00:00Z';check('future '+name+' held',pick(calc('rmax1_21d',bad))['status']=='HELD')
 bad=deepcopy(d);cell(bad,'ARTIFICIAL:D35A',masked,'price_index')['assumed_available_at']='2099-01-01T00:00:00Z';z=calc('rmax1_21d',bad);check('future field local security',pick(z)['status']=='HELD'and pick(z,p='ARTIFICIAL:D35B')['status']=='VALID')
 bad=deepcopy(d);bad['schedules'][-1]['score_at']='2017-12-31T21:00:00Z';check('uncompleted RF period held',pick(calc('rmax1_21d',bad))['status']=='HELD')
 evidence['main_windows']=[dict(source=sid,security=r['security_id'],period=r['period_id'],selected_rows=r['selected_rows'],counts=r['counts'],width=r['statistic_window_calendar_months'])for sid,z in outputs.items()for r in z['rows']]
 result=dict(status='PASS_BOUNDED_PUBLIC_ARTIFICIAL_PENDING_CONTROLLER',checks=len(checks),check_names=checks,source_count=5,main_answers=20,seconds=time.monotonic()-started,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_Beta_reads=0)
 for name,obj in [('result.json',result),('literal_answers.json',answers),('evidence.json',evidence),('own_outputs.json',outputs),('runtime_audit.json',dict(project_reads=sorted(reads),writes=sorted(writes),not_OS_sandbox=True))]:(R/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items()if k!='check_names'}))
if __name__=='__main__':run()
