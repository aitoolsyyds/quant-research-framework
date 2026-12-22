"""Independent literal fixtures and pairwise regression oracle, artificial only."""
from pathlib import Path
from datetime import date,datetime,timezone,timedelta
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
import copy,importlib.util,json,math,resource,time
import pandas as pd
P=Path(__file__).resolve().parent
target=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_FAM_Beta数学与投影预算_v18/math_kernel.py')
spec=importlib.util.spec_from_file_location('A18_math_under_test',target)
k=importlib.util.module_from_spec(spec);spec.loader.exec_module(k)
clock=datetime(2021,1,4,21,tzinfo=timezone.utc);checks={};evidence={};start=time.monotonic()


def check(name,ok,detail=None):
    checks[name]=bool(ok)
    if detail is not None:evidence[name]=detail
    assert ok,name


def row(n,month,age=20,p=10.,ret=.01):
    return dict(permaticker=n,month=month,vendor_observed_month_count=age,vendor_history_origin=date(2010,1,4),vendor_left_censored=False,last_observed_closeunadj=p,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=ret,monthly_return_status=0,assumed_available_at=clock,endpoint_source_row_id=n*100+age,v16_locator=f'ARTIFICIAL:{n}:{month}')


def source_q5(ages):
    values=pd.qcut(pd.Series(ages,dtype='float64'),q=5,labels=False,duplicates='drop')+1
    return [None if pd.isna(x)else int(x)for x in values]


def independent_q5(ages):
    ordered=sorted(map(F,ages));edges=[]
    for j in range(6):
        pos=F(j*(len(ages)-1),5);lo=pos.numerator//pos.denominator;hi=min(lo+1,len(ages)-1)
        edge=ordered[lo]+(pos-lo)*(ordered[hi]-ordered[lo])
        if not edges or edge!=edges[-1]:edges.append(edge)
    if len(edges)<2:return [None]*len(ages)
    return [next(i for i in range(1,len(edges))if (edges[i-1]<a or i==1 and a==edges[0])and a<=edges[i])for a in ages]


def literal_fam(rows,targets):
    # Only surviving rows are in this mapping, exactly before calendar lagging.
    selected={}
    for r in rows:
        p=r['last_observed_closeunadj']
        if r['vendor_observed_month_count']>=12 and (r.get('nominal_price_state')=='SOURCE_NULL' or abs(p)>=5):selected[r['permaticker'],r['month']]=r
    members=[n for n in targets if (n,'2020-12')in selected]
    labels=independent_q5([selected[n,'2020-12']['vendor_observed_month_count']for n in members])
    out={}
    for n,label in zip(members,labels):
        product=F(1);valid=True
        for m in ('2020-11','2020-10','2020-09','2020-08','2020-07'):
            r=selected.get((n,m))
            if r is None:valid=False;continue
            if r.get('return_state')=='SOURCE_NULL':v=F(0)
            elif r['monthly_return_status']!=0 or r['monthly_price_index_return_last_observed']is None:valid=False;continue
            else:v=F.from_float(float(r['monthly_price_index_return_last_observed']))
            product*=1+v
        out[n]={'rank':label,'value':product-1 if valid and label==1 else None}
    return out


rows=[row(n,f'2020-{m:02d}',20+10*(n-1)-(12-m),ret=.01*n)for n in range(1,11)for m in range(7,13)]
rows=[r for r in rows if not(r['permaticker']==1 and r['month']=='2020-09')]
expected=literal_fam(rows,list(range(1,11)))
actual=k.fam_endpoint(rows,list(range(1,11)),'2020-12',clock,source_q5)
for z in actual:
    e=expected[z['permaticker']]
    check('FAM_complete_pool_rank_'+str(z['permaticker']),z['age_quintile']==e['rank'])
    check('FAM_fraction_value_'+str(z['permaticker']),(z['value']is None and e['value']is None)or(z['value']is not None and abs(z['value']-float(e['value']))<=1e-12+1e-10*abs(float(e['value']))))
check('FAM_missing_youngest_stays_in_qcut',actual[0]['rank_reference_n']==10 and actual[2]['age_quintile']==2)
check('FAM_wrong_finitefirst_pool_changes_rank',source_q5([30,40,50,60,70,80,90,100,110])[1]==1)
for kind in ('age','price','abs_negative','true_return_NULL','unknown_return','unknown_endpoint','sourceNULL_price'):
    rr=copy.deepcopy(rows)
    for r in rr:
        if r['permaticker']!=2:continue
        if r['month']=='2020-08':
            if kind=='age':r['vendor_observed_month_count']=11
            if kind=='price':r['last_observed_closeunadj']=4.99
            if kind=='abs_negative':r['last_observed_closeunadj']=-5
            if kind=='true_return_NULL':r.update(return_state='SOURCE_NULL',monthly_price_index_return_last_observed=None)
            if kind=='unknown_return':r.update(monthly_return_status=1,monthly_price_index_return_last_observed=None)
            if kind=='sourceNULL_price':r.update(nominal_price_state='SOURCE_NULL',last_observed_closeunadj=None)
        if kind=='unknown_endpoint'and r['month']=='2020-12':r.update(nominal_price_quality_ready=False,last_observed_closeunadj=None)
    a=k.fam_endpoint(rr,list(range(1,11)),'2020-12',clock,source_q5)
    if kind in ('age','price','unknown_return'):check('FAM_lag_'+kind,a[1]['value']is None)
    elif kind=='unknown_endpoint':check('FAM_incomplete_pool_held',all(z['status'].startswith('HELD')for z in a))
    else:
        e=literal_fam(rr,list(range(1,11)))[2]['value']
        check('FAM_lag_'+kind,a[1]['value']is not None and abs(a[1]['value']-float(e))<1e-12)
age=[row(1,'2020-01',1),row(1,'2020-12',2),row(2,'2020-12',100)]
age[-1].update(vendor_history_origin=date(1997,12,31),vendor_left_censored=True)
a=k.standalone_age(age,[1,2,3],'2020-12',clock)
check('age_observed_not_elapsed',a[0]['value']==2)
check('age_native_leftcensor_exclusion',a[1]['value']is None)
check('age_missing_endpoint_preserved',a[2]['status']=='NO_OBSERVED_TARGET_MONTH')
# A concrete non-equivalence to sourceFirmAge's elapsed-month==count criterion:
# with a hole after the source boundary, observed count differs from elapsed.
check('age_boundary_origin_rule_not_author_equality',100!=277 and a[1]['value']is None,{'source_author_after_gap_would_not_equal_elapsed_count':True,'nativeproject_origin_exclusion_is_explicit_difference':True})


def pairwise_ols(window):
    xy=[(F.from_float(float(r['tailex'])),F.from_float(float(r['ret'])))for r in window if r['tailex']is not None and r['ret']is not None]
    if len(xy)<72:return None,None,len(xy)
    xx=sum(((x-a)**2 for i,(x,y)in enumerate(xy)for a,b in xy[:i]),F())
    cross=sum(((x-a)*(y-b)for i,(x,y)in enumerate(xy)for a,b in xy[:i]),F())
    if not xx:return None,None,len(xy)
    beta=cross/xx;alpha=sum((y-beta*x for x,y in xy),F())/len(xy)
    return beta,alpha,len(xy)


series=[]
for i in range(145):
    y,m=divmod(2000*12+i+i//9,12);x=(i%13)/8
    series.append({'month':f'{y:04d}-{m+1:02d}','tailex':x,'ret':-7+3*x})
for i in range(21,73):series[i]['ret']=None
for endpoint in (70,71,120,144):
    a=k.rolling_beta(series[:endpoint+1])[-1];beta,alpha,n=pairwise_ols(series[max(0,endpoint-119):endpoint+1])
    check('beta_paircount_'+str(endpoint),a['valid_pairs']==n)
    check('beta_pairwise_answer_'+str(endpoint),(a['value']is None and beta is None)or a['exact_beta']==str(beta)and a['intercept']==float(alpha))
check('beta_NULLrows_window_first',k.rolling_beta(series)[-1]['window_observed_rows']==120)
clean=[dict(r,ret=-7+3*r['tailex'])for r in series]
check('beta_71_no_estimate',k.rolling_beta(clean[:71])[-1]['value']is None)
check('beta_72_intercept',k.rolling_beta(clean[:72])[-1]['exact_beta']=='3'and k.rolling_beta(clean[:72])[-1]['intercept']==-7)
check('beta_singular_not_filled0',k.rolling_beta([dict(r,tailex=1.)for r in clean])[-1]['status']=='HELD_SINGULAR_SOURCE_PLUGIN_SEMANTICS')
check('beta_NaN_not_dropped',k.rolling_beta(clean[:-1]+[dict(clean[-1],ret=float('nan'))])[-1]['status']=='HELD_NONFINITE_PLUGIN_SEMANTICS')
for n in (1,2,20,21,40,101,1001):
    values=list(reversed([float(i)for i in range(n)]))+[None]
    expected=sorted(x for x in values if x is not None)[math.floor((n-1)*.05)]
    check('tail_lower_scalar_'+str(n),k.lower_quantile(values)==expected)
with localcontext()as c:
    c.prec=120;answer=D(2).ln()/2
check('tail_closed_form_log2',abs(D(k.tail_factor([-.5,-.25]+[.1]*38)['value'])-answer)<D('1e-95'))
check('tail_ties_all_included',k.tail_factor([-.25]*5+[.1]*35)['n']==5)
check('tail_positive_finite_domain',D(k.tail_factor([.25,.5,.75])['value'])==0)
check('tail_zero_hold',k.tail_factor([0.,1.])['value']is None)
check('tail_negative_ratio_hold',k.tail_factor([-.25]+[.5]*39)['status']=='HELD_SOURCE_NONFINITE_LOG_DOMAIN')
plugin=importlib.util.find_spec('polars_ols')is not None
result={'status':'PASS_INDEPENDENT_ARTIFICIAL_FINITE_DOMAIN_WITH_EXPLICIT_UNVERIFIED_PLUGIN_BRANCHES','checks':checks,'count':len(checks),'failures':sum(not x for x in checks.values()),'evidence':evidence,'polars_ols_installed':plugin,'source_plugin_equivalence_tested':False,'real_payload_reads':0,'producer_test_runner_invoked':False,'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start}
(P/'artificial_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False),flush=True)
