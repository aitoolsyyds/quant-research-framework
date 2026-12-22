from pathlib import Path
import sys,json,math,importlib.util,hashlib
from datetime import date,datetime,timezone,timedelta
from decimal import Decimal,localcontext
from fractions import Fraction as F
import pandas as pd
H=Path(__file__).resolve().parent;P=H.parent
sys.path.insert(0,str(H));import math_kernel as k
spec=importlib.util.spec_from_file_location('pinned_qcut',P/'A_完整总体与市场余项_v9/source_qcut.py');q=importlib.util.module_from_spec(spec);spec.loader.exec_module(q)
runtime=P.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime';sys.path.insert(0,str(runtime));import polars as pl
checks=[]
def check(name,ok,detail=None):
 checks.append(dict(name=name,pass_=bool(ok),detail=detail));assert ok,name

def reject(name,fn,text):
 try:fn()
 except ValueError as e:check(name,text in str(e),str(e));return
 raise AssertionError(name)
clock=datetime(2021,1,4,21,tzinfo=timezone.utc)
def row(n,m,age,p=10,ret=.01):
 return dict(permaticker=n,month=m,vendor_observed_month_count=age,vendor_history_origin=date(2010,1,4),vendor_left_censored=False,last_observed_closeunadj=p,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=ret,monthly_return_status=0,assumed_available_at=clock,endpoint_source_row_id=n*100+age,v16_locator=f'fixture:{n}:{m}')
# Standalone excludes exact left boundary; calendar holes do not invent observed rows.
r=[row(1,'2020-10',12),row(1,'2020-12',13),row(2,'2020-12',277)]
r[-1].update(vendor_history_origin=date(1997,12,31),vendor_left_censored=True)
a=k.standalone_age(r,[1,2,3],'2020-12',clock)
check('age_missing_calendar_month_not_filled',a[0]['value']==13)
check('age_left_boundary_excluded',a[1]['value']is None and a[1]['status']=='SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED')
check('age_absent_target_kept_NULL',a[2]['value']is None)
reject('duplicate_month_reject',lambda:k.standalone_age(r+[r[0]],[1],'2020-12',clock),'DUPLICATE')
late=[dict(r[0],assumed_available_at=clock+timedelta(seconds=1))]
reject('late_clock_reject',lambda:k.standalone_age(late,[1],'2020-10',clock),'AFTER_DECISION')
reject('naive_clock_reject',lambda:k.standalone_age(r,[1],'2020-12',clock.replace(tzinfo=None)),'TIMEZONE')
reject('issuer_age_source_reject',lambda:k.standalone_age(r,[1],'2020-12',clock,source_id='JKP153:age'),'WRONG_AGE_SOURCE')
reject('age_effects_reject',lambda:k.standalone_age(r,[1],'2020-12',clock,purpose='effects'),'WRONG_AGE_PURPOSE')
# Independent count answer from sorted distinct observed keys, gap Oct->Dec preserved.
observed=[('2019-01',),('2019-03',),('2020-12',)]
check('observed_count_independent_not_calendar_elapsed',len({x[0]for x in observed})==3)
# FAM complete endpoint rank; one young member has missing lag and must still affect qcut.
rows=[]
for n in range(1,11):
 for j in range(6):rows.append(row(n,f'2020-{7+j:02}',n*12+j,ret=(n+j)/100))
rows=[x for x in rows if not(x['permaticker']==1 and x['month']=='2020-09')]
for x in rows:
 if x['permaticker']==2 and x['month']=='2020-08':x['last_observed_closeunadj']=4.99
out=k.fam_endpoint(rows,list(range(1,11)),'2020-12',clock,lambda a:q.source(a,5)[0])
check('qcut_precedes_finite_momentum',all(x.get('rank_reference_n')==10 for x in out))
check('missing_lag_does_not_fill0',out[0]['value']is None and out[0]['age_quintile']==1)
check('price_filter_before_calendar_lag',out[1]['value']is None)
# Independent literal source pandas reindex lags after filter.
df=pd.DataFrame(rows);df['ret']=df['monthly_price_index_return_last_observed'];df['age']=df['vendor_observed_month_count'];df['m']=df['month'].map(k.month_index)
df=df[(df.age>=12)&(df.last_observed_closeunadj.abs()>=5)].copy();lookup=df.set_index(['permaticker','m'])['ret']
ep=df[df.month.eq('2020-12')].copy();ep['value']=1.
for lag in range(1,6):ep['value']*=1+pd.Series([lookup.get((int(a),int(b)-lag),float('nan'))for a,b in zip(ep.permaticker,ep.m)],index=ep.index)
ep['value']-=1;ep['q']=pd.qcut(ep.age,5,labels=False,duplicates='drop')+1;ep.loc[ep.q.ne(1),'value']=float('nan')
for z,(_,v)in zip(out,ep.iterrows()):check('FAM_literal_source_'+str(z['permaticker']),(z['value']is None and pd.isna(v['value']))or(z['value']==v['value']))
# Nominal signs and explicit NULL vs unknown are distinct.
check('negative_nominal_abs_pass',k.price_age_filter(row(99,'2020-12',20,-5))=='PASS')
check('proven_price_SOURCE_NULL_pass',k.price_age_filter(dict(row(99,'2020-12',20),last_observed_closeunadj=None,nominal_price_state='SOURCE_NULL'))=='PASS')
check('unknown_price_not_SOURCE_NULL',k.price_age_filter(dict(row(99,'2020-12',20),last_observed_closeunadj=None)).startswith('HELD'))
check('known_source_return_NULL_only_zero',k.return_value(dict(row(1,'2020-12',20),return_state='SOURCE_NULL',monthly_price_index_return_last_observed=None))==0.)
check('unknown_return_not_zero',k.return_value(dict(row(1,'2020-12',20),monthly_return_status=1,monthly_price_index_return_last_observed=None))is None)
# Lower rather than linear. Test actual frozen local Polars path and raw NaN/zero semantics.
polars_cases=[]
for name,vals in [('neg',[-.4,-.2,-.1]+[.01]*37),('positive',[.1,.2,.3]),('zero',[0.,0.,1.]),('negative_zero_mix',[-.2,0.,0.]),('allNULL',[None,None]),('NaN',[float('nan'),-.1,.2]),('allNaN',[float('nan')]),('negative_inf',[float('-inf'),-.1,.2])]:
 d=pl.DataFrame({'ret':vals},schema={'ret':pl.Float64});cut=d.select(pl.col('ret').quantile(.05,interpolation='lower')).item();tail=d.filter(pl.col('ret')<=pl.lit(cut)).with_columns((pl.col('ret')/pl.lit(cut)).log().alias('v'));mean=tail.select(pl.col('v').mean()).item();polars_cases.append(dict(name=name,input=repr(vals),cutoff=repr(cut),tail_rows=tail.height,mean=repr(mean)))
 if all(x is None or math.isfinite(x)for x in vals):
  check('lower_source_'+name,k.lower_quantile(vals)==cut)
  cand=k.tail_factor(vals)
  if cand['value']is not None:check('tail_mean_'+name,abs(float(cand['value'])-mean)<=1e-14)
check('lower_is_not_linear',k.lower_quantile([float(x)for x in range(40)])==1.)
check('positive_cutoff_not_arbitrarily_rejected',k.tail_factor([.1,.2,.3])['status'].startswith('FINITE'))
check('zero_cutoff_not_silently_finite',k.tail_factor([0.,0.,1.])['value']is None)
reject('NaN_plugin_branch_hold',lambda:k.tail_factor([float('nan'),-.1]),'NONFINITE')
# Exact known log answer: 40 values, lower p5=-.2; retained -.4,-.2 => log2/2.
with localcontext()as c:
 c.prec=140;ans=Decimal(2).ln()/2
check('independent_log_identity',abs(Decimal(k.tail_factor([-.4,-.2]+[.01]*38)['value'])-ans)<Decimal('1e-95'))
# Actual observed row ordering deliberately skips a calendar month, NULL rows stay in window.
r=[]
for i in range(140):
 mi=2000*12+i+i//20;y,m=divmod(mi,12);x=float(i%17)/16;r.append(dict(month=f'{y:04}-{m+1:02}',ret=3+2*x,tailex=x))
z=k.rolling_beta(r)
check('min71_no_beta',z[70]['value']is None)
check('min72_with_intercept',z[71]['value']==2 and z[71]['intercept']==3)
check('120_observed_rows_not_calendar_slots',z[-1]['window_observed_rows']==120 and z[-1]['value']==2)
# Independent centered high precision covariance, not normal-equation sums.
w=r[-120:]
with localcontext()as c:
 c.prec=120;xs=[Decimal.from_float(a['tailex'])for a in w];ys=[Decimal.from_float(a['ret'])for a in w];mx=sum(xs)/len(xs);my=sum(ys)/len(ys);b=sum((x-mx)*(y-my)for x,y in zip(xs,ys))/sum((x-mx)**2 for x in xs)
check('independent_centered_covariance',float(b)==z[-1]['value'])
rr=[dict(x)for x in r]
for i in range(20,69):rr[i]['ret']=None
u=k.rolling_beta(rr)[-1];check('NULL_rows_preserved_before_pairdrop',u['window_observed_rows']==120 and u['valid_pairs']==71 and u['value']is None)
rr[68]['ret']=r[68]['ret'];u=k.rolling_beta(rr)[-1];check('exact72_pairs',u['valid_pairs']==72 and u['value']==2)
non=[dict(x)for x in r];non[-1]['ret']=float('nan');check('NaN_not_NULLdrop',k.rolling_beta(non)[-1]['status'].startswith('HELD_NONFINITE'))
singular=[dict(x,tailex=1.)for x in r];check('singular_plugin_not_guessed',k.rolling_beta(singular)[-1]['status'].startswith('HELD_SINGULAR'))
reject('beta_duplicate_month_reject',lambda:k.rolling_beta(r+[r[-1]]),'DUPLICATE')
# A finite youngest member proves nonzero arithmetic in addition to NULL guards.
rr=[dict(x)for x in rows]
for x in rr:
 if x['permaticker']==2 and x['month']=='2020-08':x['last_observed_closeunadj']=5.
u=k.fam_endpoint(rr,list(range(1,11)),'2020-12',clock,lambda a:q.source(a,5)[0])
exact=F(1)
for x in range(2,7):exact*=1+F(x,100)
check('FAM_finite_youngest_independent_product',u[1]['value']is not None and abs(u[1]['value']-float(exact-1))<1e-14)
check('all_tied_age_no_qcut_bin',q.source([20.]*10,5)[0]==[None]*10)
for n in range(1,102):
 vals=[float(i)for i in range(n)]
 actual=pl.Series(vals).quantile(.05,interpolation='lower')
 check('lower_rank_N'+str(n),k.lower_quantile(vals)==actual)
result=dict(status='PASS_ARTIFICIAL_MATH_WITH_EXPLICIT_PLUGIN_BRANCH_HOLDS',checks=len(checks),failures=sum(not x['pass_']for x in checks),results=checks,polars_version=pl.__version__,pandas_version=pd.__version__,polars_ols_installed=importlib.util.find_spec('polars_ols')is not None,polars_native_semantics=polars_cases,real_payload_reads=0)
(H/'artificial_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['results','polars_native_semantics']},ensure_ascii=False))
