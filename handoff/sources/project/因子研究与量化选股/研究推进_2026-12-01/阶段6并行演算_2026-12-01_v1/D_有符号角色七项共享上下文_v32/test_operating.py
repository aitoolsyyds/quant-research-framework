"""Nonconstant artificial facts only. Literal Fraction oracle never calls producer math."""
import copy,json,calendar,time,resource,argparse
from datetime import date,timedelta
from fractions import Fraction as F
from pathlib import Path
import operating_context as m
R=Path(__file__).resolve().parent

def fixture():
 fields=sorted({f for s in m.SPECS.values()for f in s['source_entry']['numeric_fields']});ids={s:dict(issuer_id=s+':ISSUER',currency='USD',entity_scope='ISSUER')for s in ['ARTIFICIAL:RED','ARTIFICIAL:BLUE']};cat=[];facts=[]
 for y in range(2009,2021):
  cat.append(dict(dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY'))
  for q,mo,d in [(1,3,31),(2,6,30),(3,9,30),(4,12,31)]:cat.append(dict(dimension='ARQ',reportperiod=f'{y}-{mo:02d}-{d}',fiscalperiod=f'{y}-Q{q}'))
 for k,(sid,ident)in enumerate(ids.items()):
  for x in cat:
   end=date.fromisoformat(x['reportperiod']);filing=end+timedelta(days=40);at=filing+timedelta(days=1)
   bases={'assets':10000,'ebitda':2000,'rnd':100,'cor':3000,'opex':800,'intexp':300};values={f:str(bases[f]+7*(end.year-2009)**2+3*end.month+31*k)for f in fields}
   facts.append(dict(x,security_id=sid,issuer_id=ident['issuer_id'],currency='USD',origin='ARTIFICIAL',filing_day=str(filing),assumed_available_at=str(at)+'T21:00:00Z',actual_published_at=None,actual_available_at=None,values=values,quality={f:'VALID'for f in fields},locator=sid+':'+x['dimension']+':'+x['reportperiod']))
 clocks={}
 for y in range(2009,2023):
  for mo in range(1,13):
   label=f'{y}-{mo:02d}'
   for policy,day in [('MONTH_START',1),('MONTH_END',calendar.monthrange(y,mo)[1])]:clocks[policy,label]=f'{label}-{day:02d}T21:00:00Z'
 meta=dict(origin='ARTIFICIAL',snapshot_id='D32_LITERAL_FIXTURE_v1',identities=ids,report_catalog=cat,field_units={f:dict(m.UNIT)for f in fields},model_clocks=clocks,accounting_basis=dict(m.ACCOUNTING))
 return facts,meta

def run(out):
 out.mkdir(parents=True,exist_ok=True);start=time.monotonic();facts,meta=fixture();checks=[];receipts=[]
 def check(name,ok):assert ok,name;checks.append(name)
 def execute(calls,mt=meta,ff=facts):
  loads=[]
  rows,receipt=m.calculate_batch(calls,mt,lambda:(loads.append(True)or ff));receipts.append(receipt);check('loader matches receipt '+str(len(receipts)),len(loads)==receipt['payload_loader_calls']);return rows,receipt
 calls=[m.request(f'{sid}:{period}:{source}',source,sid,period,signal)for sid in meta['identities']for period,signal in [('201912','2020-01-06T21:00:00Z'),('202012','2021-01-04T21:00:00Z')]for source in m.SPECS]
 rows,receipt=execute(calls);check('28 complete finite merged keys',len(rows)==28 and all(r['state']=='FINITE'for r in rows));check('shared 2 sid x2 asof once',all(x['asof_selections']==2 for x in receipt['prepared'].values()))
 check('explicit output unit/entity/time semantics',all(r['unit_basis']=='DIMENSIONLESS_SAME_ISSUER_USD_NATIVE_SCALE0_NO_FX'and r['issuer_id']==meta['identities'][r['security_id']]['issuer_id']and r['actual_published_at']is None and r['actual_available_at']is None for r in rows))
 literal=[]
 def value(sid,dim,year,mo,f):return F(next(r for r in facts if r['security_id']==sid and r['dimension']==dim and r['reportperiod'].startswith(f'{year}-{mo:02d}-'))['values'][f])
 def expected(source,sid,dim,year,mo):
  def balance(f,lag=0):
   n=year*12+mo-1-lag;return value(sid,dim,n//12,n%12+1,f)
  def flow(f,lag=0):return sum((balance(f,lag+k)for k in (0,3,6,9)),F(0))if dim=='ARQ'else balance(f,lag)
  name=source.split(':')[-1]
  if name in ('op_at','op_atl1'):return(flow('ebitda')+flow('rnd'))/balance('assets',12 if name=='op_atl1'else 0)
  if name=='opex_at':return(flow('cor')+flow('opex'))/balance('assets')
  h=36 if name in ('opex_gr3','ope_gr3a')else 12
  if name.startswith('opex_gr'):return(flow('cor')+flow('opex'))/(flow('cor',h)+flow('opex',h))-1
  return(flow('ebitda')-flow('intexp')-flow('ebitda',h)+flow('intexp',h))/balance('assets')
 for row in rows:
  target=int(row['period_id'][:4]);sid=row['security_id'];source=row['source_id']
  for dim,y,mo in [('ARY',target-1,12),('ARQ',target,6)]:
   e=expected(source,sid,dim,y,mo);b=row['details']['branches'][dim];check('literal branch '+row['request_id']+dim,b['state']=='FINITE'and F(b['value'])==e);literal.append(dict(request_id=row['request_id'],dimension=dim,expected=str(e),actual=str(b['value'])))
  check('literal quarter merge '+row['request_id'],F(row['raw_exact'])==expected(source,sid,'ARQ',target,6));check('effective clock '+row['request_id'],row['latest_input_available_at']<=calls[[c['request_id']for c in calls].index(row['request_id'])]['signal_at'])
 # Wrong role is a per-call rejection, not a reason to exclude all seven.
 subset=[copy.deepcopy(c)for c in calls[:7]];subset[0]['roles']['OP']=['fundamentals.opinc'];rr,rc=execute(subset);check('role wrong local only',rr[0]['state']=='REJECTED'and all(r['state']=='FINITE'for r in rr[1:]))
 rr,rc=execute([subset[0]]);check('all denied no payload',rc['payload_loader_calls']==0)
 wrong=copy.deepcopy(meta);wrong['field_units']['opex']['scale_power10']=6;rr,rc=execute(calls[:7],wrong);check('double scale affects only3 OPEX calls',sum(r['state']=='REJECTED'for r in rr)==3 and sum(r['state']=='FINITE'for r in rr)==4)
 bad=copy.deepcopy(calls[0]);bad['security_id']='ARTIFICIAL:UNKNOWN';rr,rc=execute([bad,calls[1]]);check('unknown entity local',rr[0]['state']=='REJECTED'and rr[1]['state']=='FINITE')
 bad=copy.deepcopy(calls[0]);bad['source_id']='JKP153:niq_at_chg1';rr,rc=execute([bad]);check('NIQ not enabled',rr[0]['state']=='REJECTED'and rc['payload_loader_calls']==0)
 bad=copy.deepcopy(calls[0]);bad['source_version']='wrong';rr,rc=execute([bad,calls[1]]);check('wrong version local',rr[0]['state']=='REJECTED'and rr[1]['state']=='FINITE')
 # Annual-only precise branch controls, avoiding unrelated quarter fallback.
 am=copy.deepcopy(meta);am['report_catalog']=[x for x in am['report_catalog']if x['dimension']=='ARY'];af=[copy.deepcopy(x)for x in facts if x['dimension']=='ARY'];sid='ARTIFICIAL:RED'
 ac=[m.request('annual:'+s,s,sid,'202012','2021-01-04T21:00:00Z')for s in m.SPECS]
 def mutate(field,value,state='VALID',year=2019):
  ff=copy.deepcopy(af)
  for r in ff:
   if r['security_id']==sid and r['reportperiod']==str(year)+'-12-31':r['values'][field]=value;r['quality'][field]=state
  return ff
 rr,_=execute(ac,am,mutate('rnd',None,'SOURCE_MISSING'));by={r['source_id']:r for r in rr};annual=next(x for x in af if x['security_id']==sid and x['reportperiod']=='2019-12-31');check('true prepared RD NULL zero only OP',F(by['JKP153:op_at']['raw_exact'])==F(annual['values']['ebitda'])/F(annual['values']['assets']))
 for state in ['HELD_UNKNOWN','REJECTED_NONRELIANCE']:
  rr,_=execute(ac,am,mutate('rnd',None,state));check(state+' RD not zero',rr[0]['state']=='HELD'and rr[1]['state']=='HELD'and all(r['state']=='FINITE'for r in rr[2:]))
 rr,_=execute(ac,am,mutate('assets','0'));by={r['source_id']:r for r in rr};check('zero current OP denom NULL',by['JKP153:op_at']['state']=='SOURCE_NULL');check('zero current OPEX denom NULL',by['JKP153:opex_at']['state']=='SOURCE_NULL');check('lagged AT not current AT',by['JKP153:op_atl1']['state']=='FINITE')
 rr,_=execute(ac,am,mutate('assets','-1'));by={r['source_id']:r for r in rr};check('negative at_x helper held',by['JKP153:op_at']['state']=='HELD');check('unneeded AT not global rejection',by['JKP-EXT251:opex_gr1']['state']=='FINITE')
 ff=mutate('cor','-10000');rr,_=execute(ac,am,ff);by={r['source_id']:r for r in rr};check('negative current cost noabs',by['JKP-EXT251:opex_gr1']['state']=='FINITE'and F(by['JKP-EXT251:opex_gr1']['raw_exact'])<-1)
 ff=mutate('ebitda','-1000');rr,_=execute(ac,am,ff);check('negative OP numerator retained',rr[0]['state']=='FINITE'and F(rr[0]['raw_exact'])<0)
 ff=mutate('cor','-10000',year=2018);rr,_=execute(ac,am,ff);by={r['source_id']:r for r in rr};check('old total cost notpositive NULL',by['JKP-EXT251:opex_gr1']['state']=='SOURCE_NULL')
 gm=copy.deepcopy(meta);gap=[x for x in facts if not(x['security_id']==sid and x['dimension']=='ARQ'and x['reportperiod']=='2019-12-31')];qc=[m.request('gap:'+s,s,sid,'202012','2021-01-04T21:00:00Z')for s in m.SPECS];rr,_=execute(qc,gm,gap);check('missing quarter no ART substitute',all(r['state']=='HELD'for r in rr))
 future=copy.deepcopy(am);future['model_clocks']['MONTH_END','2020-04']='2022-01-01T21:00:00Z';rr,_=execute(ac,future,af);check('future combined clock held',all(r['state']=='HELD'for r in rr))
 qm=copy.deepcopy(meta);qm['report_catalog']=[x for x in qm['report_catalog']if x['dimension']=='ARQ'];qf=[copy.deepcopy(x)for x in facts if x['dimension']=='ARQ']
 for r in qf:
  if r['security_id']==sid and r['reportperiod']=='2019-12-31':r['values']['rnd']=None;r['quality']['rnd']='SOURCE_MISSING'
 rr,_=execute([m.request('Q4_RD','JKP153:op_at',sid,'202004','2020-05-04T21:00:00Z')],qm,qf);check('Q4 RD fallback not swallowed',rr[0]['state']=='HELD'and 'Q4' in str(rr[0]['details']))
 # Native availability, accounting basis and payload issuer remain local constraints.
 futurefacts=copy.deepcopy(af)
 for r in futurefacts:
  if r['security_id']==sid and r['reportperiod']=='2019-12-31':r['filing_day']='2021-12-01';r['assumed_available_at']='2021-12-02T21:00:00Z'
 rr,_=execute(ac,am,futurefacts);check('future native fact not current finite',all(r['state']=='HELD'for r in rr))
 wrong=copy.deepcopy(meta);wrong['accounting_basis']['ARQ']='ART_TTM';rr,rc=execute([calls[0]],wrong);check('ART masquerade blocked before loader',rr[0]['state']=='REJECTED'and rc['payload_loader_calls']==0)
 wrongfacts=copy.deepcopy(facts)
 for r in wrongfacts:
  if r['security_id']=='ARTIFICIAL:RED':r['issuer_id']='ARTIFICIAL:OTHER'
 mixed=[calls[0],next(c for c in calls if c['security_id']=='ARTIFICIAL:BLUE')];rr,_=execute(mixed,meta,wrongfacts);check('payload wrong issuer local security only',rr[0]['state']=='REJECTED'and rr[1]['state']=='FINITE')
 rr,_=execute(ac,am,mutate('rnd','0'));check('valid zero RD kept as value',rr[0]['state']=='FINITE'and F(rr[0]['raw_exact'])==F(annual['values']['ebitda'])/F(annual['values']['assets']))
 ff=mutate('cor','-10000',year=2018)
 for r in ff:
  if r['security_id']==sid and r['reportperiod']=='2018-12-31':r['values']['opex']='10000'
 rr,_=execute(ac,am,ff);check('zero old total cost explicit NULL',next(r for r in rr if r['source_id']=='JKP-EXT251:opex_gr1')['state']=='SOURCE_NULL')
 # Persist only own artificial fixtures/outputs; metadata clocks encoded losslessly.
 serial=copy.deepcopy(meta);serial['model_clocks']=[dict(policy=k[0],month=k[1],at=v)for k,v in serial['model_clocks'].items()]
 (out/'fixture.json').write_text(json.dumps(dict(facts=facts,meta=serial,calls=calls),ensure_ascii=False,indent=2)+'\n')
 for name,obj in [('calls.json',rows),('literal_answers.json',literal),('receipts.json',receipts)]: (out/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
 summary=dict(status='PASS_ARTIFICIAL_SELF_CHECK_PENDING_INDEPENDENT_QA',checks=len(checks),check_names=checks,main_outputs=len(rows),main_sources=7,finite=sum(r['state']=='FINITE'for r in rows),independent_branch_answers=len(literal),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,paid_body_reads=0,old_value_trace_body_reads=0)
 (out/'results.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in summary.items()if k!='check_names'}))
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--output-dir',type=Path,required=True);args=p.parse_args();run(args.output_dir.resolve())
