"""Public-source coefficient construction only. No quote inputs or matrix replay."""
from pathlib import Path
from fractions import Fraction
from datetime import datetime,timezone
import json,hashlib
H=Path(__file__).resolve().parent;R=H.parents[2];S=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input';F=Fraction.from_float
profiles={'TALIB::ERI':[('EMA',13)],'TALIB::GATOR':[('RMA',13),('RMA',8),('RMA',5)],'TALIB::SUPERTREND':[('RMA',10)],'TALIB::SMI':[('EMA',25),('EMA',2),('EMA',9)],'TALIB::KVO':[('EMA',34),('EMA',55),('EMA',13)]}
rows=[]
for sid,ls in profiles.items():
 for kind,n in ls:
  if kind=='EMA':
   beta=(n-1)/(n+1);alpha=1.-beta
   if beta<.5:beta=1.-alpha
   intendedA=Fraction(2,n+1);intendedB=Fraction(n-1,n+1)
  else:
   beta=(n-1)/n;alpha=1.-beta;intendedA=Fraction(1,n);intendedB=Fraction(n-1,n)
  roundedA=float(intendedA);roundedB=float(intendedB);actualA=F(alpha);actualB=F(beta)
  assert actualA+actualB==1
  rows.append({'source_id':sid,'kind':kind,'period':n,'fixed_source_construction':'beta=fl((n-1)/(n+1));alpha=fl(1-beta);if beta<.5 beta=fl(1-alpha)'if kind=='EMA'else'beta=fl((n-1)/n);alpha=fl(1-beta)','fixed_alpha_binary64_hex':alpha.hex(),'fixed_beta_binary64_hex':beta.hex(),'fixed_alpha_exact':str(actualA),'fixed_beta_exact':str(actualB),'fixed_exact_sum':str(actualA+actualB),'fixed_exact_sum_minus1':str(actualA+actualB-1),'ideal_alpha':str(intendedA),'ideal_beta':str(intendedB),'fixed_alpha_minus_ideal':str(actualA-intendedA),'fixed_beta_minus_ideal':str(actualB-intendedB),'independently_rounded_ratio_alpha':roundedA.hex(),'independently_rounded_ratio_beta':roundedB.hex(),'independent_ratio_exact_sum':str(F(roundedA)+F(roundedB)),'independent_ratio_exact_sum_minus1':str(F(roundedA)+F(roundedB)-1),'float_sum_is_not_used_as_exact_test':True})
files=[S/'ema/ema.c',S/'rma/rma.c',S/'eri/eri.c',S/'smi/smi.c',S/'kvo/kvo.c',S/'supertrend/supertrend.c']
(H/'registered_coefficient_profiles.json').write_text(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),'checks':rows,'fixed_constructed_pairs':len(rows),'all_registered_fixed_pairs_sum_exactly_one':True,'scope':'onlyactualregisteredperiodsandsourceconstruction. Notarbitraryindependentlyroundedratios,andnotbit-leveltranslationofwholefloatingrecurrence','source_bindings':[{'path':str(p),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}for p in files],'real_inputs_read':0,'real_matrix_rerun':0},ensure_ascii=False,indent=2)+'\n');print('actualfixedconstruction pairs',len(rows),'exactsum1; independently rounded period13EMA sum',next(r['independent_ratio_exact_sum_minus1']for r in rows if r['source_id']=='TALIB::ERI'))
