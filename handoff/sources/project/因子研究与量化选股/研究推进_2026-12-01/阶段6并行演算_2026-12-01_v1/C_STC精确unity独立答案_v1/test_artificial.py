from pathlib import Path
from fractions import Fraction as F
import datetime,hashlib,json,os,resource,sys,time
from independent import calculate,half_weighted,PROFILE
H=Path(__file__).resolve().parent

def main():
    started=time.monotonic();checks=[];answers=[]
    def check(name,condition):
        assert condition,name
        checks.append(name)
    for n in [0,1,49,50,58,59,66,67,68,69,85]:
        r=calculate([F(1)]*n)
        check('length_'+str(n),len(r['output'])==max(0,n-67))
    # Closed-form EMA of a+b*t: a+b*(t-(N-1)/2). Both SMA seeds lie on it.
    for a,b in [(0,0),(13,0),(1,1),(10**12,1),(7,-3),(F(1,7),F(2,9))]:
        x=[F(a)+F(b)*t for t in range(90)];r=calculate(x)
        check('affine_macd_'+str((a,b)),all(z==F(27,2)*b for z in r['macd']))
        check('affine_zero_STC_'+str((a,b)),all(z==0 for z in r['output']))
        check('affine_zero_branches_'+str((a,b)),set(r['stage1_branch']+r['stage2_branch'])=={'ZERO_RANGE_HOLD'})
        answers.append(dict(name='affine',a=str(a),b=str(b),macd=str(F(27,2)*b),outputs=list(map(str,r['output']))))
    fixtures={'alternating':[F(100+(-1)**t*7)for t in range(90)],'jump':[F(3 if t<61 else 19)for t in range(90)],'irregular':[F(100+(t*t*17+t*3)%37,7+(t%3))for t in range(90)]}
    for name,x in fixtures.items():
        r=calculate(x)
        check(name+'_bounds',all(0<=z<=100 for z in r['output']))
        check(name+'_shift_scale',calculate([F(7,3)*v+10**12 for v in x])['output']==r['output'])
        check(name+'_prefix',calculate(x[:80])['output']==r['output'][:13])
        answers.append(dict(name=name,input=list(map(str,x)),macd=list(map(str,r['macd'])),pf=list(map(str,r['pf'])),k1=list(map(str,r['k1'])),k2=list(map(str,r['k2'])),output=list(map(str,r['output'])),stage1_branch=r['stage1_branch'],stage2_branch=r['stage2_branch']))
    # Literal finite EMA expansion checks optimized weighted-prefix evaluation.
    from independent import ema_weighted
    x=fixtures['irregular']
    for N in [23,50]:
        a=F(2,N+1);b=1-a;seed=sum(x[50-N:50],F(0))/N
        expanded=[b**k*seed+sum((a*b**(k-j)*x[49+j]for j in range(1,k+1)),F(0))for k in range(12)]
        check('EMA_literal_convolution_N'+str(N),ema_weighted(x,N)[:12]==expanded)
        check('EMA_unit_weight_N'+str(N),all(b**k+sum((a*b**(k-j)for j in range(1,k+1)),F(0))==1 for k in range(12)))
    # Direct finite convolution identity verifies the optimized weighted prefix form.
    seq=[F(1,3),F(7,9),F(2),F(-1,5)]
    hand=[seq[0]/(2**k)+sum((seq[j]/(2**(k-j+1))for j in range(1,k+1)),F(0))for k in range(len(seq))]
    check('half_finite_convolution',half_weighted(seq)==hand)
    # Last value zero does not clear last positive-range fraction.
    from independent import stage
    st,k,br=stage(list(map(F,range(10)))+[F(9)]*12)
    check('range_zero_holds_nonzero',br[-1]=='ZERO_RANGE_HOLD'and k[-1]==100 and st[-1]==100)
    for name,bad in [('none',None),('nan',float('nan')),('inf',float('inf')),('bool',True)]:
        x=[F(1)]*90;x[60]=bad
        try:calculate(x)
        except ValueError:checks.append('strict_prefix_reject_'+name)
        else:raise AssertionError(name)
    # No threshold/epsilon branch: arbitrarily tiny exact range remains positive.
    from independent import stage
    _,_,tiny=stage([F(i,10**100)for i in range(10)])
    check('tiny_exact_range_positive',tiny==['POSITIVE_RANGE'])
    result={'status':'PASS_ARTIFICIAL_EXACT_ONLY_REAL_PENDING','profile':PROFILE,'checks':checks,'check_count':len(checks),'answers':answers,'source_reads':0,'paid_or_real_rows':0,'A_math_imports':0,'elapsed_seconds':time.monotonic()-started,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'pid':os.getpid(),'python':sys.version,'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
    (H/'artificial_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items()if k not in ['answers','checks']},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
