"""Proposed Decimal80 mathematical profile; only human fixtures authorized now."""
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from fractions import Fraction
import re
import numpy as np
PRECISION=80;DISPERSION_SQUARED_MIN=D('1e-16')
ABS_TOL=D('1e-10');REL_TOL=D('1e-8');ORTHOGONAL_TOL=D('1e-60')
VERSION='D.RD.Decimal80.CenteredOLS.QRcheck.23.PROPOSED'
def annual_order(rows):
 if not rows:return {'state':'SOURCE_NULL_EMPTY_HISTORY','rows':[]}
 if len({r['security_id']for r in rows})!=1:return {'state':'HELD_CROSS_ENTITY','rows':[]}
 out=[]
 for r in rows:
  if r.get('dimension','ARY')!='ARY':return {'state':'HELD_NON_ARY_ROW','rows':[]}
  m=re.fullmatch(r'([0-9]{4})-FY',str(r['fiscalperiod']))
  if not m or not(1<=int(m[1])<=9999):return {'state':'HELD_INVALID_FISCAL_YEAR_LABEL','rows':[]}
  # Reportend is not fiscalyear; strict dates are checked independently.
  from datetime import date
  if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',str(r['reportperiod'])):return {'state':'HELD_INVALID_REPORTPERIOD','rows':[]}
  try:end=date.fromisoformat(r['reportperiod'])
  except (ValueError,TypeError):return {'state':'HELD_INVALID_REPORTPERIOD','rows':[]}
  out.append(dict(r,fiscal_year=int(m[1]),_report_end=end))
 if len({r['fiscal_year']for r in out})!=len(out):return {'state':'HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION','rows':[]}
 out.sort(key=lambda r:(r['fiscal_year'],r['_report_end']))
 if any(b['_report_end']<=a['_report_end']for a,b in zip(out,out[1:])):return {'state':'HELD_FY_REPORT_ORDER_CONFLICT','rows':[]}
 for r in out:del r['_report_end']
 return {'state':'ORDERED','rows':out}
def transformed(revenue,rnd,revenueusd,previous_revenueusd):
 with localcontext()as c:
  c.prec=PRECISION;c.rounding=ROUND_HALF_EVEN
  x=(D(1)+D(rnd)/D(revenue)).ln()if revenue is not None and rnd is not None and revenue>0 and rnd>=0 else None
  y=D(revenueusd).ln()-D(previous_revenueusd).ln()if revenueusd is not None and previous_revenueusd is not None and revenueusd>0 and previous_revenueusd>0 else None
  return x,y

def solve_window(xs,ys):
 """Caller provides already last8 annualpositions; pairdrop happens only here."""
 if len(xs)!=len(ys)or len(xs)>8:raise ValueError('last8 annualpositions only')
 pairs=[(D(x),D(y))for x,y in zip(xs,ys)if x is not None and y is not None]
 if any(not x.is_finite()or not y.is_finite()for x,y in pairs):return {'state':'HELD_NONFINITE_INPUT','slope':None}
 if len(pairs)<6:return {'state':'SOURCE_NULL_LT6_VALID_PAIRS','slope':None,'n':len(pairs)}
 with localcontext()as c:
  c.prec=PRECISION;c.rounding=ROUND_HALF_EVEN;n=D(len(pairs));mx=sum(x for x,y in pairs)/n;my=sum(y for x,y in pairs)/n
  xx=sum((x-mx)**2 for x,y in pairs);xy=sum((x-mx)*(y-my)for x,y in pairs)
  if xx==0:return {'state':'HELD_EXACT_OR_PRECISION_SINGULAR','slope':None,'n':int(n)}
  scale=max(D(1),*(abs(x)for x,y in pairs));disp2=xx/(n*scale**2)
  if disp2<=DISPERSION_SQUARED_MIN:return {'state':'HELD_NEAR_SINGULAR_FIXED_DISPERSION','slope':None,'dispersion_squared':str(disp2),'n':int(n)}
  beta=xy/xx;alpha=my-beta*mx;residual=[y-alpha-beta*x for x,y in pairs]
  e0=abs(sum(residual));e1=abs(sum((x-mx)*r for (x,y),r in zip(pairs,residual)))
  scale0=max(D(1),sum(abs(y)for x,y in pairs));scale1=max(D(1),(xx*sum((y-my)**2 for x,y in pairs)).sqrt())
  if e0>ORTHOGONAL_TOL*scale0 or e1>ORTHOGONAL_TOL*scale1:return {'state':'HELD_DECIMAL_ORTHOGONALITY_FAILURE','slope':None}
  out={'state':'FINITE_DECIMAL80_PROJECT','slope':str(beta),'intercept':str(alpha),'n':int(n),'dispersion_squared':str(disp2),'residual_sum':str(e0),'residual_x_sum':str(e1)}
  # Independent numerical linear algebra: standardized design + NumPy reduced QR.
  x=np.asarray([float(x)for x,y in pairs]);y=np.asarray([float(y)for x,y in pairs]);xm=x.mean();ym=y.mean();sd=np.sqrt(np.mean((x-xm)**2))
  if not np.isfinite(x).all()or not np.isfinite(y).all()or not np.isfinite(sd)or sd==0:return {'state':'HELD_FLOAT64_REFERENCE_UNAVAILABLE','slope':None}
  z=(x-xm)/sd;Q,R=np.linalg.qr(np.column_stack([np.ones(len(x)),z]),mode='reduced')
  rank=int(np.sum(np.abs(np.diag(R))>1e-12))
  if rank!=2:return {'state':'HELD_REFERENCE_RANK_OR_NONFINITE','slope':None}
  coef=np.linalg.solve(R,Q.T@(y-ym))
  b=float(coef[1]/sd);a=float(ym+coef[0]-b*xm)
  if rank!=2 or not np.isfinite(b)or not np.isfinite(a):return {'state':'HELD_REFERENCE_RANK_OR_NONFINITE','slope':None}
  db=abs(beta-D(str(b)));da=abs(alpha-D(str(a)))
  if db>ABS_TOL+REL_TOL*abs(beta)or da>ABS_TOL+REL_TOL*abs(alpha):return {'state':'HELD_NUMERIC_CROSSCHECK_FIXED_TOLERANCE','slope':None,'decimal_slope':str(beta),'reference_slope':str(b),'decimal_intercept':str(alpha),'reference_intercept':str(a)}
  out.update(reference_slope=str(b),reference_intercept=str(a),crosscheck='PASS_FIXED_ABS1e-10_PLUS_REL1e-8')
  return out

def gamma(x,y,years,t,lag):
 if not(1<=lag<=5)or len(x)!=len(y)or len(x)!=len(years):raise ValueError('exactlagandannualgrids')
 pos=range(max(0,t-7),t+1);xs=[x[i-lag]if i>=lag else None for i in pos];ys=[y[i]for i in pos]
 start=t
 while start>0 and years[start]-years[start-1]==1:start-=1
 fpos=list(range(max(start,t-7),t+1));frequency=Fraction(sum(i>=lag and x[i-lag]is not None and x[i-lag]>0 for i in fpos),len(fpos))if len(fpos)>=6 else None
 if frequency is not None and frequency<Fraction(1,2):return {'state':'SOURCE_NULL_FREQUENCY_LT_HALF','slope':None,'frequency':str(frequency)}
 out=solve_window(xs,ys);out['frequency']=str(frequency)if frequency is not None else None;return out

def mean_available(results):
 if any(r['state'].startswith('HELD_')for r in results):return {'state':'HELD_REQUIRED_GAMMA_NOT_CERTIFIED','value':None}
 finite=[D(r['slope'])for r in results if r['slope']is not None]
 if not finite:return {'state':'SOURCE_NULL_ALL_GAMMAS','value':None}
 with localcontext()as c:c.prec=PRECISION;c.rounding=ROUND_HALF_EVEN;return {'state':'FINITE_PROJECT','value':str(sum(finite)/D(len(finite)))}
