"""Only artificial HLC, independent source-state trace and exact-formula checks."""
from pathlib import Path
from decimal import Decimal, localcontext
import ctypes, hashlib, json, math, resource, sys, time
from fractions import Fraction as F

H=Path(__file__).resolve().parent
A=H.parent/'A_多字段48技术组件_v7'
D=Decimal

def ref(p):
    return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}

def fixtures():
    out={}
    for kind in ['wave','up','down','flat']:
        b=[100+5*math.sin(i*.17)+i*.01 for i in range(180)] if kind=='wave' else [float(i+10) for i in range(180)] if kind=='up' else [float(200-i) for i in range(180)] if kind=='down' else [10.]*180
        out['ordinary_'+kind]={'high':[z+1.5+.1*(i%3) for i,z in enumerate(b)],'low':[z-1.2-.1*(i%2) for i,z in enumerate(b)],'close':b}
    base={k:v[:150] for k,v in out['ordinary_wave'].items()}
    out['pressure_exact_flat']={k:[7.]*150 for k in base}
    out['pressure_zero_volume']={k:v[:] for k,v in base.items()}
    out['pressure_tiny_quote_units']={k:[v*1e-24 for v in x] for k,x in base.items()}
    out['pressure_high_offset']={k:[1e15+v for v in x] for k,x in base.items()}
    out['boundary_decimal_flat']={k:[.1]*180 for k in base}
    out['boundary_subnormal']={k:[5e-324*(1+i%4) for i in range(180)] for k in base}
    return out

def source_float(cols, *, coeff='beta', update='products', guard=True, direct_signal=False):
    n,avg,sig=10,21,4
    b=(n-1)/(n+1);k=1-b
    bb=(avg-1)/(avg+1);kk=1-bb
    if coeff=='alpha':k=2/(n+1);b=1-k;kk=2/(avg+1);bb=1-kk
    def step(x,z,k,b):return k*x+b*z if update=='products' else z+k*(x-z)
    esa=d=wt=0.;ap_sum=dev_sum=ci_sum=signal_sum=0.
    prevap=prevesa=0.;wts=[];trace=[];result=[]
    for t,(hi,lo,cl) in enumerate(zip(cols['high'],cols['low'],cols['close'])):
        ap=(hi+lo+cl)/3.
        if t<n:ap_sum+=ap;esa=ap_sum/n if t==n-1 else 0.
        else:esa=step(ap,esa,k,b)
        num=ap-esa;fixed=False;scaled=None;ci=None
        if t>=n-1:
            fixed=guard and t>=n and ap==prevap and esa==prevesa
            if fixed:num=0.
            dev=abs(num);j=t-(n-1)
            if j<n:dev_sum+=dev;d=dev_sum/n if j==n-1 else 0.
            else:d=step(dev,d,k,b)
            if j>=n-1:
                z=j-(n-1);scaled=.015*d;ci=num/scaled if scaled>0 else 0.
                if z<avg:ci_sum+=ci;wt=ci_sum/avg if z==avg-1 else 0.
                else:wt=step(ci,wt,kk,bb)
                if z>=avg-1:
                    wts.append(wt);signal_sum+=wt
                    if len(wts)>=sig:
                        val=sum(wts[-sig:])/sig if direct_signal else signal_sum/sig
                        result.append([wt,val]);signal_sum-=wts[-sig]
        trace.append({'t':t,'ap':ap,'esa':esa,'num':num,'d':d,'ci':ci,'scaledDev':scaled,'fixed':fixed})
        prevap,prevesa=ap,esa
    return result,trace

def ideal(cols,precision):
    with localcontext() as ctx:
        ctx.prec=precision
        cv=lambda x:D.from_float(x)
        tp=[(cv(h)+cv(l)+cv(c))/3 for h,l,c in zip(cols['high'],cols['low'],cols['close'])]
        def ema(v,n):
            z=sum(v[:n],D(0))/n;out=[z];a=D(2)/(n+1)
            for x in v[n:]:z=z+a*(x-z);out.append(z)
            return out
        e=ema(tp,10);dev=[abs(tp[i+9]-z) for i,z in enumerate(e)]
        mad=ema(dev,10)
        # Preserve the cached oracle's binary64 literal .015, not a new decimal coefficient.
        ci=[(tp[i+18]-e[i+9])/(cv(.015)*z) if z>0 else D(0) for i,z in enumerate(mad)]
        wt=ema(ci,21)
        return [[wt[i],sum(wt[i-3:i+1],D(0))/4] for i in range(3,len(wt))]

def native(cols,lib):
    n=len(cols['close']);arr=[(ctypes.c_double*n)(*cols[f]) for f in ['high','low','close']]
    o1=(ctypes.c_double*n)();o2=(ctypes.c_double*n)();b=ctypes.c_int();cnt=ctypes.c_int();fn=lib.wavetrend
    ptr=ctypes.POINTER(ctypes.c_double)
    fn.argtypes=[ctypes.c_int,ctypes.c_int,ptr,ptr,ptr,ctypes.c_int,ctypes.c_int,ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ptr,ptr]
    fn.restype=ctypes.c_int
    assert fn(0,n-1,*arr,10,21,4,ctypes.byref(b),ctypes.byref(cnt),o1,o2)==0
    assert b.value==41
    return [[o1[i],o2[i]] for i in range(cnt.value)]

def exact_formula(cols):
    """Rational product-form EMA; independent of Decimal rounding and z+= update."""
    def ema(v,n):
        z=sum(v[:n],F(0))/n;out=[z];a=F(2,n+1);beta=1-a
        for x in v[n:]:z=a*x+beta*z;out.append(z)
        return out
    tp=[(F(h)+F(l)+F(c))/3 for h,l,c in zip(cols['high'],cols['low'],cols['close'])]
    e=ema(tp,10);dev=[abs(tp[t+9]-x) for t,x in enumerate(e)];mad=ema(dev,10)
    ci=[(tp[t+18]-e[t+9])/(F(.015)*d) if d>0 else F(0) for t,d in enumerate(mad)]
    w=ema(ci,21)
    with localcontext() as ctx:
        ctx.prec=160
        dec=lambda v:D(v.numerator)/D(v.denominator)
        return [[dec(w[t]),dec(sum(w[t-3:t+1],F(0))/4)] for t in range(3,len(w))]

def mismatch(a,b):
    return [(i+41,j) for i,(aa,bb) in enumerate(zip(a,b)) for j,(x,y) in enumerate(zip(aa,bb)) if abs(D.from_float(x)-D(y))>D('1e-12')+D('1e-10')*abs(D(y))]

def main():
    start=time.monotonic()
    contract=json.loads((A/'contract.json').read_text())['functions']['TALIB::WAVETREND']
    paths=[A/n for n in ['contract.json','native.py','oracle.py','source_reference.c','source_reference.dylib','compile_receipt.json','test_math.py','test_pressure.py','artificial_math_tests.json','pressure_math_tests.json']]+[Path(contract[k]['path']) for k in ['source_C','source_yaml']]
    before={str(p):ref(p) for p in paths}
    (H/'bindings_before.json').write_text(json.dumps(before,indent=2)+'\n')
    assert ref(Path(contract['source_C']['path']))==contract['source_C']
    lib=ctypes.CDLL(str(A/'source_reference.dylib'))
    existing={}
    for n,prefix in [('artificial_math_tests.json','ordinary_'),('pressure_math_tests.json','pressure_')]:
        for r in json.loads((A/n).read_text())['checks']:
            if r['source_id']=='TALIB::WAVETREND':existing[prefix+r['fixture']]=r
    reports=[];locations=[]
    for name,cols in fixtures().items():
        c=native(cols,lib);py,trace=source_float(cols);assert c==py,(name,'SOURCE_BINARY64_TRACE_DIFFERENCE')
        q80=ideal(cols,80);q160=ideal(cols,160)
        rational=exact_formula(cols)
        exact_error=max(abs(x-y) for a,b in zip(q160,rational) for x,y in zip(a,b))
        assert exact_error<D('1e-140'),(name,'RATIONAL_IDEAL_DISAGREEMENT',exact_error)
        assert len(c)==len(q80)==len(q160)
        failures=mismatch(c,q80)
        if name in existing:
            prior={(x['input_ordinal'],['outWT1','outWT2'].index(x['output'])) for x in existing[name]['failures']}
            assert set(failures)==prior,(name,'RECORDED_MISMATCH_LOCATIONS_CHANGED')
        convergence=max(abs(x-y) for a,b in zip(q80,q160) for x,y in zip(a,b))
        alternatives={}
        for label,kwargs in [('alpha_first',{'coeff':'alpha'}),('difference_update',{'update':'difference'}),('no_fixpoint',{'guard':False}),('direct_signal_window',{'direct_signal':True})]:
            z,_=source_float(cols,**kwargs)
            alternatives[label]={'source_unequal_scalars':sum(x!=y for a,b in zip(z,c) for x,y in zip(a,b)),'vs_ideal_tolerance_failures':len(mismatch(z,q80))}
        for t,j in failures:
            locations.append({'case':name,'ordinal':t,'output':['outWT1','outWT2'][j],'native':repr(c[t-41][j]),'independent_formula80':str(q80[t-41][j]),'independent_formula160':str(q160[t-41][j]),'trace':trace[t]})
        reports.append({'case':name,'output_scalars':len(c)*2,'source_float_exact_matches_native':True,'native_vs_ideal_failures':len(failures),'ideal80_160_max_abs_difference':str(convergence),'rational_product_form_vs_decimal160_max_abs_difference':str(exact_error),'fixpoint_count':sum(x['fixed'] for x in trace),'scaled_zero_count_after_CI_start':sum(x['scaledDev']==0 for x in trace[18:]),'ablation_diagnostics':alternatives})
    after={str(p):ref(p) for p in paths};assert before==after
    (H/'bindings_after.json').write_text(json.dumps(after,indent=2)+'\n')
    (H/'all_failure_locations.json').write_text(json.dumps(locations,indent=2,allow_nan=False)+'\n')
    report={'status':'PASS_ARTIFICIAL_SOURCE_BEHAVIOR_AND_FORMULA_DIAGNOSIS_ONLY','source_version':contract['source_version'],'parameters':contract['parameters'],'lookback':41,'ordinary_failure_scalars':sum(r['native_vs_ideal_failures'] for r in reports[:4]),'pressure_failure_scalars':sum(r['native_vs_ideal_failures'] for r in reports[4:8]),'cases':reports,'source_unchanged':True,'real_rows':0,'external_calls':0,'seconds':time.monotonic()-start,'peak_rss_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'python':sys.version,'exit_code':0}
    (H/'result.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2))

if __name__=='__main__':main()
