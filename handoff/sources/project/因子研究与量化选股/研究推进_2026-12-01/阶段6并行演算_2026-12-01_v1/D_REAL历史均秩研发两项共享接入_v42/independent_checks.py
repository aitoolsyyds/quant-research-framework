"""Current-buffer independent scalar arithmetic. No old factor answers or data reads."""
from fractions import Fraction as F
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from datetime import date
import re

def carrier(rows,m):
    active=[]
    for r in rows:
        try:d=date.fromisoformat(r['reportperiod'])
        except(ValueError,TypeError):return None
        index=d.year*12+d.month-1
        if index+6<=m<=index+17:active.append(r)
    return max(active,key=lambda r:r['reportperiod'])if active else None

def value(row,f):
    if row is None or f not in row['cells']:return None
    cell=row['cells'][f]
    return D(cell['value'])if cell['status']=='valid_native_fact'and cell['value']is not None else None

def rd_literal(rows,target):
    ordered=sorted(rows,key=lambda r:(int(re.fullmatch(r'([0-9]{4})-FY',r['fiscalperiod'])[1]),r['reportperiod']))
    ordered=[r for r in ordered if r['reportperiod']<=target['reportperiod']];years=[int(r['fiscalperiod'][:4])for r in ordered]
    if len(set(years))!=len(years):raise ValueError('independent duplicateFY')
    with localcontext()as dc:
        dc.prec=110;dc.rounding=ROUND_HALF_EVEN;X=[];Y=[]
        for i,r in enumerate(ordered):
            a,b=value(r,'revenue'),value(r,'rnd');u=value(r,'revenueusd');previous=value(ordered[i-1],'revenueusd')if i else None
            X.append((1+b/a).ln()if a is not None and a>0 and b is not None and b>=0 else None)
            Y.append(u.ln()-previous.ln()if u is not None and u>0 and previous is not None and previous>0 else None)
        t=len(ordered)-1;start=t
        while start>0 and years[start]-years[start-1]==1:start-=1
        freqpos=list(range(max(start,t-7),t+1));olspos=list(range(max(0,t-7),t+1));out=[]
        for lag in range(1,6):
            frequency=F(sum(i>=lag and X[i-lag]is not None and X[i-lag]>0 for i in freqpos),len(freqpos))if len(freqpos)>=6 else None
            pairs=[(X[i-lag],Y[i])for i in olspos if i>=lag and X[i-lag]is not None and Y[i]is not None]
            if len(pairs)<6 or frequency is not None and frequency<F(1,2):out.append(dict(lag=lag,n=len(pairs),slope=None,frequency=str(frequency)));continue
            # Independent uncentered covariance identity, Decimal110; producer uses centeredDecimal80+QR.
            n=D(len(pairs));sx=sum(x for x,y in pairs);sy=sum(y for x,y in pairs);den=n*sum(x*x for x,y in pairs)-sx*sx
            if not den:raise ValueError('independent singular')
            slope=(n*sum(x*y for x,y in pairs)-sx*sy)/den;out.append(dict(lag=lag,n=len(pairs),slope=str(slope),frequency=str(frequency)))
        finite=[D(g['slope'])for g in out if g['slope']is not None]
        return dict(value=str(sum(finite)/len(finite))if finite else None,gammas=out,years=years,OLSpositions=olspos,frequencypositions=freqpos)

def check_current(ctx,ranks,rdparts,features,targets):
    records=[];failures=[];weighted=0;final_rd=0;diagnostic_rd=0
    candidates=sorted((sid for sid in targets if all(part.get(sid,{}).get('ratio')is not None for part,error,refs,times in ranks)),key=lambda s:int(s.split(':')[1]))[:3]
    for sid in candidates:
        expected=[];ratio_checks=[]
        for year,(part,error,refs,times)in zip([2019,2018,2017,2016,2015],ranks):
            m=year*12+11;nrows,ne,nrefs=ctx.history(m,sid);old,oe,orefs=ctx.history(m-12,sid);n=carrier(nrows,m);p=carrier(old,m-12);num=value(n,'revenueusd');den=value(p,'revenueusd')
            ratio=F(num)/F(den);match=ratio==F(part[sid]['ratio']);rank=1+sum(F(r['ratio'])>ratio or F(r['ratio'])==ratio and int(other.split(':')[1])<int(sid.split(':')[1])for other,r in part.items()if r['ratio']is not None)
            if not match or rank!=part[sid]['rank']:failures.append('MR'+sid+str(year))
            expected.append(rank);ratio_checks.append(dict(year=year,ratio=str(ratio),expected_rank=rank,actual_rank=part[sid]['rank'],cohort_error=error))
        exact=sum((F(w)*r for w,r in zip([5,4,3,2,1],expected)),F(0))/15;feature=next(r for r in features if r['source_id'].endswith('MeanRankRevGrowth')and r['security_id']==sid)
        conditional=any(r[1]for r in ranks)
        if not conditional and feature['value_status']=='FINITE':
            if F(feature['exact_rational'])!=exact:failures.append('weighted'+sid)
        elif conditional and feature['value_status']!='HELD':failures.append('unknownpool_notheld'+sid)
        records.append(dict(source='MeanRankRevGrowth',security_id=sid,expected_weighted=str(exact),final_state=feature['value_status'],diagnostic_conditioned_rank_only=conditional,checks=ratio_checks));weighted+=1
    finite_cases=[]
    for m,part in sorted(rdparts.items()):
        for sid,item in sorted(part.items(),key=lambda x:int(x[0].split(':')[1])):
            if item['value']is not None:finite_cases.append((sid,m,item,False))
    # If complete reference is HELD, a separately labelled local math diagnostic cannot upgrade final signal.
    if not finite_cases:
        for sid in sorted(targets,key=lambda s:int(s.split(':')[1])):
            (r,status),refs=ctx.carrier(2020*12+11,sid)
            if r is None or status!='VALID_CARRIER':continue
            end=date.fromisoformat(r['reportperiod']);m=end.year*12+end.month-1+6
            rows,error,_=ctx.history(m,sid)
            if error:continue
            a=next((x for x in rows if x['reportperiod']==r['reportperiod']),None)
            if a is None:continue
            item=ctx.shared_math.rd_case(rows,a)if hasattr(ctx,'shared_math')else __import__('real_context').k.rd_case(rows,a)
            if item['value']is not None:
                finite_cases.append((sid,m,dict(item,reportperiod=a['reportperiod']),True))
                if len(finite_cases)>=3:break
    for sid,m,item,diagnostic in finite_cases[:3]:
        rows,error,refs=ctx.history(m,sid);target=next(r for r in rows if r['reportperiod']==item['reportperiod']);oracle=rd_literal(rows,target)
        if oracle['value']is None:failures.append('RD_expectedNULL'+sid);continue
        got=D(item['value']);want=D(oracle['value']);ok=abs(got-want)<=D('1e-10')+D('1e-8')*abs(want)
        if not ok:failures.append('RD_value'+sid)
        records.append(dict(source='RDAbility',security_id=sid,cohort=m,diagnostic_local_OLS_only_not_final_cohort_signal=diagnostic,actual=str(got),independent=oracle,match=ok));diagnostic_rd+=int(diagnostic);final_rd+=int(not diagnostic)
    if failures:raise AssertionError('Independent arithmetic mismatches: '+','.join(failures))
    return dict(summary=dict(MR_weighted_cases=weighted,RD_certified_cohort_cases=final_rd,RD_diagnostic_only_cases=diagnostic_rd,mismatches=0,full_final_finite_claim='Only explicitly finite complete-cohort outputs; conditioned/local diagnostics do not upgradeHELD'),records=records)
