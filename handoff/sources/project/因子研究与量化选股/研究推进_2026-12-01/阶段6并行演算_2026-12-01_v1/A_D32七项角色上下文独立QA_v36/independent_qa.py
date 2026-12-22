from pathlib import Path
from fractions import Fraction as F
from datetime import date,timedelta
import copy,json,hashlib,importlib.util,sys,calendar,os,time,resource,traceback
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_有符号角色七项共享上下文_v32';O=A/'own_artificial';O.mkdir(exist_ok=True)
def save(n,x):(O/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
sp=importlib.util.spec_from_file_location('A36_D32_public',D/'operating_context.py');m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m)
checks=[];receipts=[];probe_rows=[]
def check(n,v):
 if not v:raise AssertionError(n)
 checks.append(n)
def fixture():
 fields=['assets','ebitda','rnd','cor','opex','intexp'];ids={s:dict(issuer_id=s+':ISSUER',currency='USD',entity_scope='ISSUER')for s in ['ARTIFICIAL:AUDIT_A','ARTIFICIAL:AUDIT_B']};cat=[]
 for y in range(2008,2021):
  cat.append(dict(dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY'))
  for q,mo,day in [(1,3,31),(2,6,30),(3,9,30),(4,12,31)]:cat.append(dict(dimension='ARQ',reportperiod=f'{y}-{mo:02d}-{day}',fiscalperiod=f'{y}-Q{q}'))
 facts=[];bases={'assets':17000,'ebitda':1300,'rnd':140,'cor':2100,'opex':650,'intexp':230}
 for j,(sid,ident)in enumerate(ids.items()):
  for item in cat:
   end=date.fromisoformat(item['reportperiod']);filing=end+timedelta(days=35);delta=19*(end.year-2008)**2+5*end.month+83*j
   values={f:str(bases[f]+(k+1)*delta)for k,f in enumerate(fields)}
   facts.append(dict(item,security_id=sid,issuer_id=ident['issuer_id'],currency='USD',origin='ARTIFICIAL',filing_day=str(filing),assumed_available_at=str(filing+timedelta(days=2))+'T22:00:00Z',actual_published_at=None,actual_available_at=None,values=values,quality={f:'VALID'for f in fields},locator=f'OWN:{sid}:{item["dimension"]}:{item["reportperiod"]}'))
 clocks={}
 for y in range(2008,2024):
  for mo in range(1,13):
   for policy,dy in [('MONTH_START',1),('MONTH_END',calendar.monthrange(y,mo)[1])]:clocks[policy,f'{y}-{mo:02d}']=f'{y}-{mo:02d}-{dy:02d}T22:00:00Z'
 meta=dict(origin='ARTIFICIAL',identities=ids,field_units={f:dict(m.UNIT)for f in fields},accounting_basis=dict(m.ACCOUNTING),report_catalog=cat,model_clocks=clocks)
 return facts,meta

def run():
 start=time.monotonic();facts,meta=fixture();sources=list(m.SPECS);calls=[m.request(f'{sid}|{year}|{source}',source,sid,str(year)+'12',clock)for sid in meta['identities']for year,clock in [(2019,'2020-01-06T22:00:00Z'),(2020,'2021-01-04T22:00:00Z')]for source in sources]
 def execute(cs,mt=meta,ff=facts,case='case'):
  events=[]
  def loader():events.append('LOADER');return ff
  rr,rc=m.calculate_batch(cs,mt,loader);check(case+' loader count receipt',len(events)==rc['payload_loader_calls']);check(case+' output order keys',[r['request_id']for r in rr]==[c['request_id']for c in cs]);receipts.append(dict(case=case,events=events,receipt=rc));probe_rows.append(dict(case=case,rows=rr));return rr,rc
 rows,rc=execute(calls,case='own_nonconstant28');check('one loader across28',rc['payload_loader_calls']==1 and len(rows)==28 and all(r['state']=='FINITE'for r in rows));check('two asof cache entries eachID',all(r['asof_selections']==2 for r in rc['prepared'].values()))
 index={(r['security_id'],r['dimension'],r['reportperiod']):r for r in facts};answers=[]
 def literal(source,sid,dim,year,mo):
  def balance(f,lag=0):n=year*12+mo-1-lag;dy=calendar.monthrange(n//12,n%12+1)[1];return F(index[sid,dim,f'{n//12}-{n%12+1:02d}-{dy}']['values'][f])
  def flow(f,lag=0):return sum((balance(f,lag+d)for d in [0,3,6,9]),F(0))if dim=='ARQ'else balance(f,lag)
  name=source.split(':')[-1]
  if name=='op_at':return(flow('ebitda')+flow('rnd'))/balance('assets')
  if name=='op_atl1':return(flow('ebitda')+flow('rnd'))/balance('assets',12)
  if name=='opex_at':return(flow('cor')+flow('opex'))/balance('assets')
  h=36 if name in ['opex_gr3','ope_gr3a']else 12
  if name.startswith('opex_gr'):return(flow('cor')+flow('opex'))/(flow('cor',h)+flow('opex',h))-1
  return(flow('ebitda')-flow('intexp')-flow('ebitda',h)+flow('intexp',h))/balance('assets')
 for row in rows:
  y=int(row['period_id'][:4]);sid=row['security_id'];source=row['source_id']
  for dim,ry,mo in [('ARY',y-1,12),('ARQ',y,6)]:
   expected=literal(source,sid,dim,ry,mo);actual=row['details']['branches'][dim]['value'];check('literal '+row['request_id']+dim,F(actual)==expected);answers.append(dict(source_id=source,security_id=sid,period=row['period_id'],dimension=dim,expected=str(expected),actual=actual))
  expected=literal(source,sid,'ARQ',y,6);check('merged '+row['request_id'],F(row['raw_exact'])==expected)
  clocks=[datetime for ref in row['used'] for k in ['native_assumed_available_at','model_anchor_next_session_close']if (datetime:=ref.get(k))]
  base=m.public_preflight();check('combined maxclock '+row['request_id'],base.aware(row['latest_input_available_at'])==max(map(base.aware,clocks)))
 # Metadata拒绝必须在loader之前；混合批只拒绝对应请求。
 good=calls[:7]
 bad=copy.deepcopy(good[0]);bad['roles']={'OP':['fundamentals.opinc']};rr,rc=execute([bad]+good[1:],case='wrongrole mixed');check('wrongrole local',rr[0]['state']=='REJECTED'and all(r['state']=='FINITE'for r in rr[1:]))
 for field,value in [('source_version','BAD'),('project_version','BAD'),('purpose','effectiveness'),('period_id','202013'),('signal_at','2021-01-04T22:00:00'),('security_id','ARTIFICIAL:UNKNOWN')]:
  call=copy.deepcopy(good[0]);call[field]=value;rr,rc=execute([call],case='preloader '+field);check(field+' denied0loader',rr[0]['state']=='REJECTED'and rc['payload_loader_calls']==0)
 held=['JKP153:cop_at','JKP153:cop_atl1','JKP153:niq_at_chg1','JKP-EXT251:eqpo_gr1a','JKP-EXT251:eqpo_gr3a','JKP153:age']
 blocked=[]
 for i,source in enumerate(held):c=copy.deepcopy(good[0]);c.update(source_id=source,request_id='held:'+str(i));blocked.append(c)
 rr,rc=execute(blocked,case='all6held');check('core6 notunlocked0loader',all(r['state']=='REJECTED'for r in rr)and rc['payload_loader_calls']==0)
 for name,field,value in [('doubleunit','scale_power10',6),('per_share','entity_scope','SECURITY_CLASS'),('unknowncurrency','currency','UNKNOWN')]:
  mt=copy.deepcopy(meta);mt['field_units']['opex'][field]=value;rr,rc=execute(good,mt,case=name);check(name+' onlyOPEX3denied',sum(r['state']=='REJECTED'for r in rr)==3 and sum(r['state']=='FINITE'for r in rr)==4)
 mt=copy.deepcopy(meta);mt['accounting_basis']['ARQ']='ART_TTM';rr,rc=execute(good,mt,case='ARQ_not_TTM');check('basis allrejected0loader',all(r['state']=='REJECTED'for r in rr)and rc['payload_loader_calls']==0)
 sid='ARTIFICIAL:AUDIT_A';mt=copy.deepcopy(meta);mt['report_catalog']=[r for r in mt['report_catalog']if r['dimension']=='ARY'];annual=[copy.deepcopy(r)for r in facts if r['dimension']=='ARY'];ac=[m.request('annual:'+s,s,sid,'202012','2021-01-04T22:00:00Z')for s in sources]
 def mutate(field,value,state='VALID',year=2019):
  ff=copy.deepcopy(annual)
  for r in ff:
   if r['security_id']==sid and r['reportperiod']==f'{year}-12-31':r['values'][field]=value;r['quality'][field]=state
  return ff
 a=index[sid,'ARY','2019-12-31'];rr,_=execute(ac,mt,mutate('rnd',None,'SOURCE_MISSING'),'trueNULL_RD0');out={r['source_id']:r for r in rr};check('sourceNULLRDallowed0',F(out['JKP153:op_at']['raw_exact'])==F(a['values']['ebitda'])/F(a['values']['assets']))
 for quality in ['HELD_UNKNOWN','REJECTED_NONRELIANCE']:
  rr,_=execute(ac,mt,mutate('rnd',None,quality),quality+' RD');check(quality+' onlyOP2held',sum(r['state']=='HELD'for r in rr)==2 and all(r['state']=='FINITE'for r in rr[2:]))
 rr,_=execute(ac,mt,mutate('rnd','0'),'validzeroRD');check('zeroRDvalidvalue',rr[0]['state']=='FINITE'and F(rr[0]['raw_exact'])==F(a['values']['ebitda'])/F(a['values']['assets']))
 rr,_=execute(ac,mt,mutate('assets','0'),'zeroassets');out={r['source_id']:r for r in rr};check('zeroassetNULLnotzero',out['JKP153:op_at']['state']=='SOURCE_NULL'and out['JKP153:opex_at']['state']=='SOURCE_NULL');check('lagassets unaffected bycurrent0',out['JKP153:op_atl1']['state']=='FINITE')
 rr,_=execute(ac,mt,mutate('assets','-1'),'negativeassets');out={r['source_id']:r for r in rr};check('negativehelperHELD_noabs',out['JKP153:op_at']['state']=='HELD'and out['JKP-EXT251:opex_gr1']['state']=='FINITE')
 rr,_=execute(ac,mt,mutate('ebitda','-99999'),'negativeOP');check('negativeOP retained',rr[0]['state']=='FINITE'and F(rr[0]['raw_exact'])<0)
 ff=mutate('cor','-99999');rr,_=execute(ac,mt,ff,'negativeCurrentCost');out={r['source_id']:r for r in rr};check('negativeCurrentCost retained noabs',out['JKP-EXT251:opex_gr1']['state']=='FINITE'and F(out['JKP-EXT251:opex_gr1']['raw_exact'])<-1)
 ff=mutate('cor','-99999',year=2018);rr,_=execute(ac,mt,ff,'negativeLagCost');check('lagCostnonpositiveNULL',next(r for r in rr if r['source_id']=='JKP-EXT251:opex_gr1')['state']=='SOURCE_NULL')
 ff=copy.deepcopy(facts)
 for r in ff:
  if r['security_id']==sid:r['issuer_id']='ARTIFICIAL:BAD_ISSUER'
 other=next(c for c in calls if c['security_id']=='ARTIFICIAL:AUDIT_B');rr,_=execute([good[0],other],meta,ff,'wrongPayloadIssuer');check('wrongpayloadissuerlocal',rr[0]['state']=='REJECTED'and rr[1]['state']=='FINITE')
 gap=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2019-12-31')];gc=[m.request('gap:'+s,s,sid,'202012','2021-01-04T22:00:00Z')for s in sources];rr,_=execute(gc,meta,gap,'quarterGap');check('missingquarter not3Qsum',all(r['state']=='HELD'for r in rr))
 short=copy.deepcopy(mt);short['report_catalog']=[r for r in short['report_catalog']if r['reportperiod']>='2019-12-31'];ff=[r for r in annual if r['reportperiod']>='2019-12-31'];rr,_=execute(ac,short,ff,'insufficienthistory');out={r['source_id']:r for r in rr};check('lag12_36nothistoryNULL',out['JKP153:op_atl1']['state']=='HELD'and out['JKP-EXT251:opex_gr3']['state']=='HELD'and out['JKP153:op_at']['state']=='FINITE')
 # Persist our arithmetic and guard evidence only; no producer expectedvalues imported.
 serial=copy.deepcopy(meta);serial['model_clocks']=[dict(policy=k[0],month=k[1],at=v)for k,v in serial['model_clocks'].items()]
 save('fixture.json',dict(facts=facts,meta=serial,calls=calls));save('main_rows.json',rows);save('literal_answers.json',answers);save('checks.json',checks);save('receipts.json',receipts);save('probe_rows.json',probe_rows)
 result=dict(status='PASS_INDEPENDENT_SIGNED7_ARTIFICIAL_QA',source_ids=7,main_rows=28,branch_Fraction_answers=len(answers),merged_Fraction_answers=28,checks=len(checks),guard_batches=len(receipts),PID=os.getpid(),exit=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_reads=0,held6_unlocked=0,effects=0);save('result.json',result);print(json.dumps(result))
if __name__=='__main__':
 try:run()
 except Exception:save('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc()));raise
