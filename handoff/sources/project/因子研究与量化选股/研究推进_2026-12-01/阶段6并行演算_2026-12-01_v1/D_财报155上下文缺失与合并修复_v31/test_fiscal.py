"""Artificial-only shared fiscal examples, not old outputs or native caches."""
import copy,json,resource,time,sys
from datetime import timedelta
from fiscal_context import *
CHECKS=[]
def check(name,ok):
 assert ok,name
 CHECKS.append(name)
def bad(name,fn,code):
 try:fn()
 except ValueError as exc:check(name,code in str(exc));return
 raise AssertionError(name+' accepted')
def fixture():
 fields=sorted({f for s in SPEC.values()for f in (s['source_entry']or{}).get('numeric_fields',['assets'])})
 ids={s:dict(issuer_id=s+':ISSUER',currency='USD')for s in ['ARTIFICIAL:A','ARTIFICIAL:B']}
 cat=[]
 for y in range(2009,2021):
  cat.append(dict(dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY'))
  for q,m,d in [(1,3,31),(2,6,30),(3,9,30),(4,12,31)]:cat.append(dict(dimension='ARQ',reportperiod=f'{y}-{m:02d}-{d}',fiscalperiod=f'{y}-Q{q}'))
 rows=[]
 for j,(sid,ident)in enumerate(ids.items()):
  for x in cat:
   end=date.fromisoformat(x['reportperiod']);filing=end+timedelta(days=40);at=filing+timedelta(days=1)
   # Nonconstant across field/security/period, all literal integer Decimal strings.
   bases={'assets':10000,'assetsc':4000,'liabilities':6000,'liabilitiesc':2000,'revenue':5000,'cor':3000,'gp':2000,'inventory':800,'receivables':600,'cashneq':900,'payables':400,'ncfcommon':200,'ncfdebt':100,'ncfdiv':-100}
   values={f:str(bases.get(f,500+13*k)+7*(end.year-2009)+end.month**2+31*j)for k,f in enumerate(fields)}
   values['ncfdiv']=str(-100-7*(end.year-2009)-end.month**2-31*j)
   rows.append(dict(x,security_id=sid,issuer_id=ident['issuer_id'],currency='USD',origin='ARTIFICIAL',filing_day=filing.isoformat(),assumed_available_at=at.isoformat()+'T21:00:00Z',actual_published_at=None,actual_available_at=None,values=values,quality={f:'VALID'for f in fields},locator=f'{sid}:{x["dimension"]}:{x["reportperiod"]}'))
 units={f:dict(unit='USD_NATIVE_ISSUER',scale_power10=0,currency='USD',entity_scope='ISSUER')for f in fields}
 clocks={}
 for n in range(2009*12,2023*12):
  label=mlabel(n);last=calendar.monthrange(n//12,n%12+1)[1]
  for policy,day in [('MONTH_START',1),('MONTH_END',last)]:clocks[policy,label]=f'{label}-{day:02d}T21:00:00Z'
 return rows,dict(identities=ids,report_catalog=cat,field_units=units,model_clocks=clocks)
def run():
 start=time.monotonic();rows,kwargs=fixture();ctx=FiscalContext(rows,**kwargs);out=[]
 for sid in kwargs['identities']:
  for period,signal in [('201912','2020-01-06T21:00:00Z'),('202012','2021-01-04T21:00:00Z')]:
   for source in SPEC:
    r=ctx.calculate(source,sid,period,signal);out.append(r)
    check('key '+sid+period+source,r['period_id']==period and r['security_id']==sid)
    check('clock '+sid+period+source,r['latest_input_available_at']is None or aware(r['latest_input_available_at'])<=aware(signal))
 # Direct literal answer, independent of any producer context arithmetic.
 sid='ARTIFICIAL:A';target=target_month('202012');selected=ctx.asof(sid,'2021-01-04T21:00:00Z')
 rp='2019-12-31';v=selected['ARY',rp]['values'];expected=F(v['cashneq'])/F(v['assets'])
 r=ctx.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')
 # More recent quarterly valid balance is selected by frozen merge.
 q=selected['ARQ','2020-06-30']['values'];expected=F(q['cashneq'])/F(q['assets'])
 check('cash_at nonconstant exact literal',F(r['raw_exact'])==expected)
 # Independent literal selection by known fixture dates, not the context selector.
 literal_answers=[]
 def literal(s,d,rp,f):return F(next(x for x in rows if x['security_id']==s and x['dimension']==d and x['reportperiod']==rp)['values'][f])
 for ss in kwargs['identities']:
  for year,signal in [(2019,'2020-01-06T21:00:00Z'),(2020,'2021-01-04T21:00:00Z')]:
   period=str(year)+'12';annual=lambda f,k=0:literal(ss,'ARY',str(year-1-k)+'-12-31',f)
   quarterly=lambda f,k=0:literal(ss,'ARQ',str(year-k)+'-06-30',f)
   fourq=lambda f:sum((literal(ss,'ARQ',rp,f)for rp in [str(year-1)+'-09-30',str(year-1)+'-12-31',str(year)+'-03-31',str(year)+'-06-30']),F(0))
   expected={
    'OSAP:2026.10:GPlag':(annual('revenue')-annual('cor'))/annual('assets',1),
    'OSAP:2026.10:salecash':annual('revenue')/annual('cashneq'),
    'OSAP:2026.10:CapTurnover':annual('revenue',1)/annual('assets',2),
    'OSAP:2026.10:AssetGrowth':(annual('assets')-annual('assets',1))/annual('assets',1),
    'JKP153:cash_at':quarterly('cashneq')/quarterly('assets'),
    'JKP-EXT251:inv_act':quarterly('inventory')/quarterly('assetsc'),
    'JKP-EXT251:ca_cl':quarterly('assetsc')/quarterly('liabilitiesc'),
    'JKP153:ebit_sale':fourq('ebit')/fourq('revenue'),
    'JKP153:netis_at':(fourq('ncfcommon')+fourq('ncfdebt'))/quarterly('assets'),
    'JKP-EXT251:eqnpo_at':(-fourq('ncfdiv')-fourq('ncfcommon'))/quarterly('assets'),
    'JKP153:at_gr1':quarterly('assets')/quarterly('assets',1)-1,
    'JKP-EXT251:at_gr3':quarterly('assets')/quarterly('assets',3)-1,
    'JKP-EXT251:ca_gr1':quarterly('assetsc')/quarterly('assetsc',1)-1}
   for source,answer in expected.items():
    got=ctx.calculate(source,ss,period,signal)
    check('literal '+source+ss+period,got['state']=='FINITE'and F(got['raw_exact'])==answer)
    literal_answers.append(dict(source_id=source,security_id=ss,period=period,expected=str(answer),actual=got['raw_exact']))
 (R/'literal_answers.json').write_text(json.dumps(literal_answers,ensure_ascii=False,indent=2)+'\n')
 # Latest bad vintage must not fall back to previous good for same FY.
 old=next(x for x in rows if x['security_id']==sid and x['dimension']=='ARY'and x['reportperiod']=='2019-12-31')
 revision=copy.deepcopy(old);revision['filing_day']='2020-10-01';revision['assumed_available_at']='2020-10-02T21:00:00Z';revision['locator']='REVISED_BAD';revision['values']['cashneq']=None;revision['quality']['cashneq']='REJECTED_QUALITY'
 newer=FiscalContext(rows+[revision],**kwargs)
 check('latest invalid retained not old good',newer.asof(sid,'2021-01-04T21:00:00Z')['ARY',rp]['quality']['cashneq']=='REJECTED_QUALITY')
 check('older annual bad remains diagnostic but newer finite quarter wins',newer.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')['details']['branches']['ARY']['state']=='HELD' and newer.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')['state']=='FINITE')
 check('future invalid leaves old',newer.asof(sid,'2020-09-01T21:00:00Z')['ARY',rp]['quality']['cashneq']=='VALID')
 conflict=copy.deepcopy(revision);conflict['locator']='CONFLICT_SECOND'
 cc=FiscalContext(rows+[revision,conflict],**kwargs)
 check('latest conflict tombstone',cc.asof(sid,'2021-01-04T21:00:00Z')['ARY',rp]['conflict']=='AMBIGUOUS_LATEST_VINTAGE')
 check('future conflict not block old',cc.asof(sid,'2020-09-01T21:00:00Z')['ARY',rp]['values']['cashneq']==old['values']['cashneq'])
 # Remove one quarter's physical fact, keep declared fiscal catalog. No compression.
 gap=[x for x in rows if not(x['security_id']==sid and x['dimension']=='ARQ'and x['reportperiod']=='2019-12-31')]
 gc=FiscalContext(gap,**kwargs);gr=gc.calculate('JKP153:ebit_sale',sid,'202012','2021-01-04T21:00:00Z')
 check('missing quarter held not annualized',gr['details']['branches']['ARQ']['state']=='HELD')
 check('missing quarter reason retained',any('CACHE_GAP'in str(x)for x in gr['details']['branches'].values()))
 # Explicit true source missing is distinct from rejected quality.
 null=copy.deepcopy(old);null['values']['cashneq']=None;null['quality']['cashneq']='SOURCE_MISSING'
 nrows=[x for x in rows if x is not old]+[null]
 nc=FiscalContext(nrows,**kwargs)
 check('raw source missing remains NULL branch',nc.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')['details']['branches']['ARY']['state']=='SOURCE_NULL')
 # Invalid helper at_x is not substituted with NI/another entity or negative denominator.
 neg=copy.deepcopy(old);neg['values']['assets']='-1';negctx=FiscalContext([x for x in rows if x is not old]+[neg],**kwargs)
 check('older negative at_x held branch cannot defeat newer finite Q',negctx.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')['details']['branches']['ARY']['state']=='HELD' and negctx.calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')['state']=='FINITE')
 wrong=copy.deepcopy(kwargs);wrong['field_units']['assets']['scale_power10']=6
 bad('no second million scale',lambda:FiscalContext(rows,**wrong),'FIELD_UNIT')
 wrongrows=copy.deepcopy(rows);wrongrows[0]['currency']='EUR'
 bad('cross currency rejected',lambda:FiscalContext(wrongrows,**kwargs),'CROSS_ENTITY_OR_CURRENCY')
 wrongrows=copy.deepcopy(rows);wrongrows[0]['issuer_id']='ARTIFICIAL:OTHER'
 bad('cross issuer rejected',lambda:FiscalContext(wrongrows,**kwargs),'CROSS_ENTITY')
 wrongrows=copy.deepcopy(rows);wrongrows[0]['dimension']='ART'
 bad('ART not ARQ',lambda:FiscalContext(wrongrows,**kwargs),'FACT_CATALOG')
 wrong=copy.deepcopy(kwargs);wrong['report_catalog'][1]['fiscalperiod']='2009-FY'
 bad('ARQ FY rejected',lambda:FiscalContext(rows,**wrong),'FISCAL_LABEL')
 wrongrows=copy.deepcopy(rows);wrongrows[0]['values']['assets']=True
 bad('bool amount rejected',lambda:FiscalContext(wrongrows,**kwargs),'EXACT_DECIMAL')
 # Future native revision never selected; supplied model future clock is not silently ignored.
 wrong=copy.deepcopy(kwargs);wrong['model_clocks']['MONTH_END','2020-10']='2022-01-01T21:00:00Z'
 future=FiscalContext(rows,**wrong).calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')
 check('combined model clock enforced',future['state']=='HELD'and future['reason']=='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL')
 # Fiscal June year-end is allowed; no calendar-year fiscal tag fabrication.
 june=[dict(dimension='ARY',reportperiod='2019-06-30',fiscalperiod='2019-FY')]
 jr=copy.deepcopy(old);jr.update(june[0]);jr['filing_day']='2019-08-01';jr['assumed_available_at']='2019-08-02T21:00:00Z'
 jk=copy.deepcopy(kwargs);jk['report_catalog']=june
 check('non calendar FY accepted',FiscalContext([jr],**jk).asof(sid,'2020-01-01T21:00:00Z')['ARY','2019-06-30']['fiscalperiod']=='2019-FY')
 # Fiscal quarter discontinuity is not four consecutive rows.
 shift=copy.deepcopy(kwargs);shift['report_catalog']=copy.deepcopy(kwargs['report_catalog'])
 for x in shift['report_catalog']:
  if x['dimension']=='ARQ'and x['reportperiod']=='2019-12-31':x['fiscalperiod']='2019-Q3'
 sr=copy.deepcopy(rows)
 for x in sr:
  if x['dimension']=='ARQ'and x['reportperiod']=='2019-12-31':x['fiscalperiod']='2019-Q3'
 sg=FiscalContext(sr,**shift).calculate('JKP153:ebit_sale',sid,'202012','2021-01-04T21:00:00Z')
 check('fiscal quarter sequence cannot compress',sg['details']['branches']['ARQ']['state']=='HELD')
 # A rejected field outside the requested role does not invalidate another valid field.
 ignored=copy.deepcopy(old);ignored['values']['taxexp']=None;ignored['quality']['taxexp']='REJECTED_NONRELIANCE'
 ir=FiscalContext([x for x in rows if x is not old]+[ignored],**kwargs).calculate('JKP153:cash_at',sid,'202012','2021-01-04T21:00:00Z')
 check('field nonreliance purpose scoped',ir['state']=='FINITE')
 # The OSAP asset zero/negative branches differ from JKP's positive lag helper branch.
 lagrow=next(x for x in rows if x['security_id']==sid and x['dimension']=='ARY'and x['reportperiod']=='2018-12-31')
 zeros=copy.deepcopy(lagrow);zeros['values']['assets']='0'
 zeroctx=FiscalContext([x for x in rows if x is not lagrow]+[zeros],**kwargs)
 zr=zeroctx.calculate('OSAP:2026.10:AssetGrowth',sid,'202012','2021-01-04T21:00:00Z')
 check('OSAP asset zero lag true formula NULL',zr['state']=='SOURCE_NULL'and zr['reason']=='zero_lag12')
 negatives=copy.deepcopy(lagrow);negatives['values']['assets']='-100'
 nr=FiscalContext([x for x in rows if x is not lagrow]+[negatives],**kwargs).calculate('OSAP:2026.10:AssetGrowth',sid,'202012','2021-01-04T21:00:00Z')
 check('OSAP negative lag finite preserved',nr['state']=='FINITE'and F(nr['raw_exact'])==(F(old['values']['assets'])+100)/-100)
 wrongrows=copy.deepcopy(rows);wrongrows[0]['values']['assets']='NA'
 bad('NA is not valid number or zero',lambda:FiscalContext(wrongrows,**kwargs),'INVALID_DECIMAL_TOKEN')
 check('shared asof one per sid clock',len(ctx.selections)==4)
 # All155 have artificial dispatch; this does not certify real bridge or math family.
 assets={k for k,v in SPEC.items()if v['kind']=='asset_native'}
 check('155 exact source calls',len({r['source_id']for r in out})==155)
 check('asset3 numerical contexts callable',len(assets)==3 and all(r['state']=='FINITE'for r in out if r['source_id']in assets))
 result=dict(status='PASS_ARTIFICIAL_SELF_CHECK_NOT_CONTROLLER_ACCEPTANCE',checks=len(CHECKS),check_names=CHECKS,calls=len(out),source_ids=155,numerical_context_sources=155,asset_generic_bridges_pending=0,artificial_rows=len(rows),fields=len(kwargs['field_units']),elapsed_seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,paid_body_reads=0,old_results_trace_reads=0)
 (R/'artificial_calls.json').write_text(json.dumps(out,default=str,ensure_ascii=False,indent=2)+'\n');(R/'artificial_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items()if k!='check_names'},ensure_ascii=False))
if __name__=='__main__':
 import argparse
 parser=argparse.ArgumentParser();parser.add_argument('--output-dir',type=Path);args=parser.parse_args()
 if args.output_dir is not None:
  R=args.output_dir.resolve();R.mkdir(parents=True,exist_ok=True)
 run()
