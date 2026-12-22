from independent_math import *
from datetime import datetime,timezone,timedelta
from pathlib import Path
import json,os,time,resource
P=Path(__file__).resolve().parent;t=time.monotonic();checks=[]
def ck(name,ok):assert ok,name;checks.append(name)
c=datetime(2021,1,4,21,tzinfo=timezone.utc)
for daily,codes in [(True,DAILY),(False,MONTHLY)]:
 for e,reason in codes.items():ck(('daily'if daily else'monthly')+'_known_exclusion_'+str(e),classify(None,e,0,None,c,daily)==('KNOWN_EXCLUDED',reason))
for n,args,want in [('valid',(.1,0,0,c),'VALID'),('bool_enum',(.1,True,0,c),'HELD'),('unknown_enum',(None,99,0,c),'HELD'),('nonnull_excluded',(.1,2,0,c),'HELD'),('missing_valid',(None,0,0,c),'HELD'),('nan_valid',(float('nan'),0,0,c),'HELD'),('quality_contradiction',(.1,0,800,c),'HELD'),('unrelated_mask',(.1,0,1,c),'VALID'),('negative_mask',(.1,0,-1,c),'HELD'),('bool_mask',(.1,0,True,c),'HELD'),('invalid_endpoint',(-1.01,0,0,c),'HELD'),('missing_clock',(.1,0,0,None),'HELD'),('late_clock',(.1,0,0,c+timedelta(seconds=1)),'KNOWN_EXCLUDED')]:ck(n,classify(*args,c)[0]==want)
ck('provenance_required',classify(.1,0,0,c,c,provenance=False)[0]=='HELD')
ck('empty_domain',tail([])['status']=='NATIVE_EMPTY_AFTER_QUALITY_FILTER');ck('zero_cutoff',tail([0.0]*21)['value']is None)
lo,hi=log_bound_positive(F(2));ln2=Decimal(2).ln(context=__import__('decimal').Context(prec=120));ck('exact_rational_ln2_enclosure',F(ln2)-F(1,10**119)<=lo<=hi<=F(ln2)+F(1,10**119))
z=tail([-.5,-.25,-.25]+[.1]*19);ck('lower_rank1',z['rank']==1);ck('inclusive_ties3',z['n']==3);ck('literal_ln2_over3',abs(z['value']-ln2/3)<Decimal('1e-27'))
# Decimal comparisons under explicit high precision, not ambient context.
with localcontext()as ctx:
 ctx.prec=120;ck('ln2_over3_120digits',abs(z['value']-ln2/3)<Decimal('1e-118'))
ck('permutation_invariant',tail(list(reversed([-.5,-.25,-.25]+[.1]*19)))==z)
for q in [F(1),F(1,2),F(3,2),F(1,3),F(10)]:
 a,b=log_bound_positive(q)
 with localcontext()as ctx:ctx.prec=120;v=Decimal(q.numerator).ln()-Decimal(q.denominator).ln();ck('series_enclosure_'+str(q),F(v)-F(1,10**118)<=a<=b<=F(v)+F(1,10**118))
r=[dict(x=float(i),y=float(2+3*i),xs='VALID',ys='VALID')for i in range(140)]
a=beta(r);ck('affine_slope3_intercept2',a['exact']==3 and a['intercept']==2);ck('last120',a['observed']==120)
for i in range(20,69):r[i]['ys']='KNOWN_EXCLUDED'
ck('truncate_before_pair_drop_71',beta(r)['pairs']==71);ck('below72',beta(r)['status']=='NATIVE_LT72_VALID_PAIRS');r[68]['ys']='VALID';ck('72_exactly',beta(r)['pairs']==72 and beta(r)['exact']==3)
r[-1]['xs']='HELD';ck('held_does_not_drop',beta(r)['status']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT');r[-1]['xs']='VALID';r[0]['xs']='HELD';ck('held_outside_window_no_effect',beta(r)['exact']==3)
s=[dict(x=1.,y=float(i),xs='VALID',ys='VALID')for i in range(120)];ck('singular_held',beta(s)['value']is None)
s=[dict(x=float(i),y=float(3*i-7),xs='VALID',ys='VALID')for i in range(120)];ck('negative_intercept',beta(s)['intercept']==-7)
res=dict(status='PASS_PUBLIC_INDEPENDENT_ORACLE',checks=checks,count=len(checks),PID=os.getpid(),seconds=time.monotonic()-t,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,new_real_body_reads=0,production_math_imports=0)
(P/'public_result.json').write_text(json.dumps(res,indent=2)+'\n');print(json.dumps(res),flush=True)
