"""Exact zero test for fundamental DFT of a rational window, conditional on its N.
Coefficients use newest-first window; production uses integer cyclotomic remainders.
"""
from fractions import Fraction as F
from functools import lru_cache
from math import isfinite,gcd
VERSION='PROJECT_HT_NATIVE_STATE_EXACT_DFT_DOMAIN_COMPONENT_V1_RATIONAL_FINITE_PATCH_V19'
def trim(a):
 a=list(a)
 while len(a)>1 and a[-1]==0:a.pop()
 return a

def divide_monic(a,b):
 a=trim(a);b=trim(b);assert b[-1]==1;q=[0]*max(1,len(a)-len(b)+1)
 while len(a)>=len(b)and a!=[0]:
  k=len(a)-len(b);v=a[-1];q[k]=v
  for j,c in enumerate(b):a[j+k]-=v*c
  a=trim(a)
 return trim(q),a
@lru_cache(maxsize=50)
def phi(n):
 if not isinstance(n,int)or isinstance(n,bool)or n<1 or n>50:raise ValueError('N_OUT_OF_REGISTERED_RANGE')
 p=[-1]+[0]*(n-1)+[1]
 for d in range(1,n):
  if n%d==0:p,r=divide_monic(p,phi(d));assert r==[0]
 return tuple(p)
def certify(window,N):
 if not isinstance(N,int)or isinstance(N,bool)or not 2<=N<=50:return {'status':'UNKNOWN_OR_OUT_OF_SCOPE_N'}
 if len(window)!=N:return {'status':'INCOMPLETE_EXACT_WINDOW','N':N,'rows':len(window)}
 # int and Fraction are finite exact rationals; conversion to float is neither
 # necessary nor safe for finite exact intermediates beyond binary64 range.
 def finite_registered(v):
  if isinstance(v,bool):return False
  if isinstance(v,(int,F)):return True
  return isinstance(v,float)and isfinite(v)
 if any(not finite_registered(v)for v in window):return {'status':'UNKNOWN_NONFINITE_WINDOW','N':N}
 vals=list(map(F,window));den=1
 for v in vals:den=den*v.denominator//gcd(den,v.denominator)
 integers=[v.numerator*(den//v.denominator)for v in vals];q,remainder=divide_monic(integers,phi(N));zero=remainder==[0]
 return {'status':'EXACT_ZERO_FUNDAMENTAL_PHASE_UNDEFINED'if zero else'EXACT_NONZERO_PROJECTION_NO_NUMERIC_ERROR_CERTIFICATE','N':N,'rows':len(window),'scale_denominator_hex':hex(den),'cyclotomic_coefficients_ascending':list(phi(N)),'remainder_coefficients_hex_ascending':[hex(v)for v in remainder],'zero_exact':zero,'conditional_on_given_smoothed_window_and_actual_native_N':True,'full_recursive_state_certificate':False}
