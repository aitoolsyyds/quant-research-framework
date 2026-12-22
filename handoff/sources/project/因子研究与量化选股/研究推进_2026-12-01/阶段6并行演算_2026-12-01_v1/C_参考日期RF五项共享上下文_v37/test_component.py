"""Explicit independent Fraction answers, role/clock/missing artificial negatives."""
from pathlib import Path
from copy import deepcopy
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date
import json,os,resource,time,argparse
from component import calculate,request,SPECS,RF_ROUTE
from fixtures import fixture,cell
checks=[]
def check(n,c):
 if not c:raise AssertionError(n)
 checks.append(n)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError):check(n,True);return
 raise AssertionError('NOT_REJECTED:'+n)
def run(short,x):return calculate(request('JKP153:'+short),x)
def target(z,p='ARTIFICIAL:A',period='202012'):return next(r for r in z['rows']if(r['security_id'],r['period_id'])==(p,period))
def oracle(dto,sid,p,period):
 # Independent selection and literal sample moments; no production math imported.
 rows={r['date']:r['fields']for r in dto['rows']if r['security_id']==p};dates=[s['date']for s in dto['sessions']];rf={r['month']:F.from_float(r['value'])/2100 for r in dto['rf']['rows']};end=int(period[:4])*12+int(period[4:])-1
 width=1 if sid in{'rmax1_21d','rmax5_21d'}else 6 if sid=='ami_126d'else 12
 a=[]
 for prev,d in zip(dates,dates[1:]):
  k=date.fromisoformat(d).year*12+date.fromisoformat(d).month-1
  if not end-width+1<=k<=end:continue
  q=rows[d];lag=rows[prev];ret=F.from_float(q['price_index']['value'])/F.from_float(lag['price_index']['value'])-1
  a.append((d,ret,ret-rf[d[:7].replace('-','')],F.from_float(q['price_split']['value']),F.from_float(q['volume']['value'])))
 if sid=='prc_highprc_252d':return a[-1][3]/max(r[3]for r in a)
 current=[r for r in a if r[0][:7]==period[:4]+'-'+period[4:]]
 if sid=='rmax1_21d':return max(r[1]for r in current)
 if sid=='rmax5_21d':return sum(sorted((r[1]for r in current),reverse=True)[:5])/5
 if sid=='ami_126d':return sum(abs(r[1])/r[3]/r[4]*1000000 for r in a)/len(a)
 top=sum(sorted((r[1]for r in current),reverse=True)[:5])/5;xs=[r[2]for r in a];n=len(xs);vv=(n*sum(v*v for v in xs)-sum(xs)**2)/(n*(n-1))
 with localcontext()as c:
  c.prec=100;dec=lambda f:Decimal(f.numerator)/Decimal(f.denominator)
  return dec(top)/dec(vv).sqrt()
def main():
 ap=argparse.ArgumentParser();ap.add_argument('--output-dir',required=True);args=ap.parse_args();out=Path(args.output_dir);out.mkdir(parents=True,exist_ok=False)
 begin=time.monotonic();x=fixture();results={};diffs=[]
 for sid in SPECS:
  z=calculate(request(sid),x);results[sid]=z;check('four_keys:'+sid,len(z['rows'])==4)
  for r in z['rows']:
   ans=oracle(x,sid.split(':')[-1],r['security_id'],r['period_id'])
   with localcontext()as c:
    c.prec=100;v=Decimal(ans.numerator)/Decimal(ans.denominator)if isinstance(ans,F)else ans
    good=r['raw']is not None and abs(Decimal.from_float(r['raw'])-v)<=Decimal('1e-12')+Decimal('1e-10')*abs(v)
   if not good:diffs.append({'source_id':sid,'key':[r['security_id'],r['period_id']],'raw':r['raw'],'answer':str(v),'status':r['status'],'held':r['held_reasons']})
   check('Fraction_Decimal100:'+sid+str((r['security_id'],r['period_id'])),good)
  check('nonconstant:'+sid,len({r['raw']for r in z['rows']})>1)
 # Explicit literal signed prices: last80 / max100 =4/5, no high intraday field.
 y=deepcopy(x);ds=sorted(r['date']for r in y['rows']if r['security_id']=='ARTIFICIAL:A'and r['date'][:4]=='2020')
 for i,d in enumerate(ds):cell(y,'ARTIFICIAL:A',d,'price_split')['value']=80. if i==len(ds)-1 else 100. if i==0 else 90.
 check('P_adj_literal_last80_over_max100',target(run('prc_highprc_252d',y))['raw']==.8)
 req=request('JKP153:rmax1_21d');req['RF_route']='FRENCH_DAILY_VINTAGE_202609';reject('daily_RF_request_not_proxy',lambda:calculate(req,x))
 req=request('JKP153:rmax1_21d');req['RF_route']='FRENCH_MONTHLY_RF';reject('monthly_RF_request_not_proxy',lambda:calculate(req,x))
 req=request('JKP153:prc_highprc_252d');req['P_adj_field']='stocks.closeadj';reject('P_adj_no_global_substitution',lambda:calculate(req,x))
 req=request('JKP153:prc_highprc_252d');req['apply_adjfct']=0;reject('bool_false_not_zero_alias',lambda:calculate(req,x))
 req=request('JKP153:rmax1_21d');req['project_version']='source_equivalent';reject('wrong_project',lambda:calculate(req,x))
 req=request('JKP153:rmax1_21d');req['purpose']='effect_test';reject('effects_forbidden',lambda:calculate(req,x))
 y=deepcopy(x);y['origin']='REAL';reject('REAL_no_delta_inheritance',lambda:run('prc_highprc_252d',y))
 y=deepcopy(x);y['rows'][0]['fields']['future_label']={};reject('future_column',lambda:run('rmax1_21d',y))
 y=deepcopy(x);y['ff3']['family']='FF5';reject('FF5_no_family_fallback',lambda:run('rmax1_21d',y))
 y=deepcopy(x);y['ff3']['rows'][-1]['market_nonmissing']=.1;reject('market_numeric_not_date_bool',lambda:run('rmax1_21d',y))
 for frequency,unit in[('daily','DECIMAL_PER_DAY'),('monthly','DECIMAL_PER_MONTH')]:
  y=deepcopy(x);y['rf']['frequency']=frequency;y['rf']['unit']=unit;reject('RF_frequency_unit:'+unit,lambda:run('rmax1_21d',y))
 y=deepcopy(x);y['ff3']['rows']=[r for r in y['ff3']['rows']if r['date']!='2020-12-15'];check('missing_reference_date_local_period',target(run('rmax1_21d',y))['status']=='HELD'and target(run('rmax1_21d',y),period='201912')['status']=='VALID')
 y=deepcopy(x);y['rf']['rows']=[r for r in y['rf']['rows']if r['month']!='202012'];check('missing_month_RF_no_zero_fallback',target(run('rmax1_21d',y))['status']=='HELD')
 y=deepcopy(x);cell(y,'ARTIFICIAL:A','2020-12-15','volume')['unit']='USD';check('bad_volume_only_ami',target(run('ami_126d',y))['status']=='HELD'and target(run('rmax1_21d',y))['status']=='VALID'and target(run('prc_highprc_252d',y))['status']=='VALID')
 y=deepcopy(x);cell(y,'ARTIFICIAL:A','2020-12-15','price_split')['source_field']='stocks.closeadj';check('P_adj_role_unknown_not_fallback',target(run('prc_highprc_252d',y))['status']=='HELD')
 y=deepcopy(x);cell(y,'ARTIFICIAL:A','2020-12-15','price_index')['assumed_available_at']='2099-01-01T00:00:00Z';check('future_clock_local_security',target(run('rmax1_21d',y))['status']=='HELD'and target(run('rmax1_21d',y),p='ARTIFICIAL:B')['status']=='VALID')
 y=deepcopy(x);y['schedules'][-1]['score_at']='2020-12-31T21:00:00Z';check('incomplete_RF_month_held',target(run('rmax1_21d',y))['status']=='HELD')
 # Known bool false removes date, never becomes a numeric zero return.
 y=deepcopy(x);next(r for r in y['ff3']['rows']if r['date']=='2020-12-15')['market_nonmissing']=False
 check('bool_false_explicit_exclusion',any(r['reason']=='FF3_DATE_MASK_FALSE_NOT_ZERO_RETURN'for r in target(run('rmax1_21d',y))['excluded']))
 # Explicitly known source null -> fewer valid observations, not unknown or zero.
 y=deepcopy(x)
 for r in y['rows']:
  if r['security_id']=='ARTIFICIAL:A'and r['date'].startswith('2020-12')and r['date']>'2020-12-10':r['fields']['price_index']['value']=None;r['fields']['price_index']['state']='SOURCE_NULL'
 z=target(run('rmax1_21d',y));check('min15_NULL_not_held_or_zero',z['status']=='NULL'and z['raw']is None and z['selected_rows']<15)
 y=deepcopy(x)
 for r in y['rows']:
  if r['security_id']=='ARTIFICIAL:A'and r['date'].startswith('2020-12'):r['fields']['volume']['value']=0.
 check('zero_volume_not_unknown',target(run('ami_126d',y))['status']=='VALID')

 # Each retained minimum is exercised, not inferred from the metric name.
 for n in [119,120]:
  y=deepcopy(x);days=sorted(r['date']for r in y['rows']if r['security_id']=='ARTIFICIAL:A'and r['date'].startswith('2020'))
  for d in days[n:]:
   c=cell(y,'ARTIFICIAL:A',d,'price_split');c['state']='SOURCE_NULL';c['value']=None
  z=target(run('prc_highprc_252d',y));check('P_adj_minprice_boundary:'+str(n),z['counts']['valid_price']==n and z['status']==('NULL'if n==119 else'VALID'))
 for n in [59,60]:
  y=deepcopy(x);days=sorted(r['date']for r in y['rows']if r['security_id']=='ARTIFICIAL:A'and'2020-07'<=r['date'][:7]<='2020-12')
  for d in days[n:]:
   c=cell(y,'ARTIFICIAL:A',d,'volume');c['state']='SOURCE_NULL';c['value']=None
  z=target(run('ami_126d',y));check('AMI_min_dolvol_boundary:'+str(n),z['counts']['ami_dolvol_nonnull']==n and z['status']==('NULL'if n==59 else'VALID'))
 # Keep only five known RF months: annual ret_exc cannot reach120; no daily fallback.
 y=deepcopy(x)
 for r in y['rf']['rows']:
  if '202001'<=r['month']<='202007':r['state']='SOURCE_NULL';r['value']=None
 for sid in ['prc_highprc_252d','rmax5_rvol_21d']:
  check('ret_exc_min120_no_known_NULL_fill:'+sid,target(run(sid,y))['status']=='NULL')
 y=deepcopy(x)
 for r in y['rf']['rows']:
  if '202007'<=r['month']<='202010':r['state']='SOURCE_NULL';r['value']=None
 check('AMI_min60_ret_exc_no_fallback',target(run('ami_126d',y))['status']=='NULL')
 y=deepcopy(x);next(r for r in y['rf']['rows']if r['month']=='202012')['assumed_available_at']='2099-01-01T00:00:00Z'
 check('RF_future_clock_not_just_price_clock',target(run('rmax1_21d',y))['status']=='HELD')
 y=deepcopy(x);next(r for r in y['ff3']['rows']if r['date']=='2020-12-15')['assumed_available_at']='2099-01-01T00:00:00Z'
 check('FF3_future_clock_held',target(run('rmax1_21d',y))['status']=='HELD')
 # No dependence on caller output order; original source groups sorted internally.
 y=deepcopy(x)
 for q in y['schedules']:q['output_ids'].reverse()
 a=run('rmax5_rvol_21d',x)['rows'];b=run('rmax5_rvol_21d',y)['rows'];key=lambda r:(r['security_id'],r['period_id']);check('output_order_invariance',sorted(a,key=key)==sorted(b,key=key))
 for r in x['rf']['rows']:r['value']=0.
 check('actual_RF_zero_is_legal_not_missing',target(run('rmax5_rvol_21d',x))['status']=='VALID')
 result={'status':'PASS_ARTIFICIAL_FIVE_ROLE_CONTEXT_ONLY','checks':checks,'count':len(checks),'PID':os.getpid(),'elapsed_seconds':time.monotonic()-begin,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'output_rows':20,'source_ids':list(SPECS),'original_or_real_or_trace_reads':0,'mathematical_differences':diffs,'effects':0,'held6_or_coverage_edited':False}
 assert result['peak_RSS_bytes']<512*1024**2
 (out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'artificial_outputs.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
