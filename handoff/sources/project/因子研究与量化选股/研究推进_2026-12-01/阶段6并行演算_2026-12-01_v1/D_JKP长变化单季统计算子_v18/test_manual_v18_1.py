import json,sys
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
sys.dont_write_bytecode=True
from operators import calculate
from stat_context import PurposeContext,InputIssue,merge
P=Path(__file__).resolve().parent;checks=[];T=24000
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
def close(a,b):
 with localcontext()as dc:dc.prec=120;assert abs(a-b)<=max(Decimal(1),abs(b))*Decimal('1e-74')
now={k:cell(v)for k,v in {'assets':100,'revenue':120,'cor':90,'gp':30}.items()};old={k:cell(v)for k,v in {'assets':50,'revenue':100,'cor':95,'gp':5}.items()}
for n in ['gmar_ch5','gpoa_ch5']:
 for dim in ['ARY','ARQ']:
  assert calculate(n,PurposeContext({T:now,T-60:old},T,dim),61)==F(1,5);checks.append({'case':n+'_'+dim,'expected':'1/5','pass':True})
 try:calculate(n,PurposeContext({T:now,T-60:old},T,'ARY'),60);raise AssertionError('countescaped')
 except InputIssue as e:assert e.code.startswith('CACHE_');checks.append({'case':n+'_count60','pass':True})
r={T-lag:{'revenue':cell(10),'ncfo':cell((lag//3+1)*10)}for lag in range(0,48,3)};c=PurposeContext(r,T,'ARQ');got=calculate('ocfq_saleq_std',c,46)
with localcontext()as dc:dc.prec=100;want=(Decimal(68)/3).sqrt()
close(got,want);assert c.statistics['effective_n']==16 and c.statistics['variance_rational']=='68/3';checks.append({'case':'volq16_sample_ddof1','expected_variance':'68/3','pass':True})
for n,passcase in [(8,True),(7,False)]:
 sparse={T-lag:r[T-lag]for lag in range(0,n*3,3)};sparse[T-45]={'revenue':cell(0),'ncfo':cell(None,'REJECTED_FIELD_QUALITY_4')};c=PurposeContext(sparse,T,'ARQ')
 try:
  value=calculate('ocfq_saleq_std',c,46);assert passcase
  with localcontext()as dc:dc.prec=100;expected=Decimal(6).sqrt()
  close(value,expected);assert all(x['enum']is None and x['physical_ordinal']is None for x in c.logical_nulls)
 except InputIssue as e:assert not passcase and e.code=='SOURCE_VOLQ_N_LT8'
 checks.append({'case':'volq_min_n_'+str(n),'source_nulls_notfakeVALID':True,'pass':True})
constant={T-lag:{'revenue':cell(10),'ncfo':cell(20)}for lag in range(0,48,3)};assert calculate('ocfq_saleq_std',PurposeContext(constant,T,'ARQ'),46)==0;checks.append({'case':'volq_zero_sd_retained','pass':True})
for state,reason in [('SOURCE_MISSING','HELD_'),('REJECTED_FIELD_QUALITY_4','REJECTED_')]:
 bad={m:dict(row)for m,row in r.items()};bad[T-6]['ncfo']=cell(None,state)
 try:calculate('ocfq_saleq_std',PurposeContext(bad,T,'ARQ'),46);raise AssertionError('invalidCFOdropped')
 except InputIssue as e:assert e.code.startswith(reason);checks.append({'case':'volq_not_drop_'+state,'pass':True})
sales={T-lag:{'revenue':cell(lag*lag+7*lag+100)}for lag in range(0,39,3)};c=PurposeContext(sales,T,'ARQ');value=calculate('saleq_su',c,37)
with localcontext()as dc:dc.prec=100;wanted=3*Decimal(6).sqrt()/4
close(value,wanted);assert c.statistics['effective_n']==8 and c.statistics['mean_rational']=='-552'and c.statistics['variance_rational']=='31104';checks.append({'case':'SU_prior8changes_shift3_excludes_current','expected_mean':'-552','expected_variance':'31104','pass':True})
for omitted,passcase in [([3],True),([3,6],False)]:
 s={m:row for m,row in sales.items()if T-m not in omitted};c=PurposeContext(s,T,'ARQ')
 try:calculate('saleq_su',c,37);assert passcase and c.statistics['effective_n']==7
 except InputIssue as e:assert not passcase and e.code=='SOURCE_SURPRISE_N_NOT_GT6'
 checks.append({'case':'SU_n_'+str(8-len(omitted)),'pass':True})
linear={T-lag:{'revenue':cell(100+lag)}for lag in range(0,39,3)}
try:calculate('saleq_su',PurposeContext(linear,T,'ARQ'),37);raise AssertionError('zeroSDescaped')
except InputIssue as e:assert e.code=='SOURCE_SURPRISE_OLD_SD_ZERO';checks.append({'case':'SU_zero_SD_NULL','pass':True})
negative={m:{'revenue':cell(-row['revenue']['value'])}for m,row in sales.items()}
with localcontext()as dc:dc.prec=100;negative_expected=-wanted
close(calculate('saleq_su',PurposeContext(negative,T,'ARQ'),37),negative_expected);checks.append({'case':'rawSALEq_negative_notSALE_x_cleaning','pass':True})
for n,count in [('ocfq_saleq_std',45),('saleq_su',36)]:
 try:calculate(n,PurposeContext(r if n.startswith('ocf')else sales,T,'ARQ'),count);raise AssertionError('countescaped')
 except InputIssue as e:assert e.code.startswith('CACHE_');checks.append({'case':n+'_calendarcount'+str(count),'pass':True})
for n in ['ocfq_saleq_std','saleq_su']:
 try:calculate(n,PurposeContext({},T,'ARY'),100);raise AssertionError('annualquarterfabricated')
 except InputIssue as e:assert e.code.startswith('SOURCE_ANNUAL_');checks.append({'case':n+'_ARY_explicitNULL','pass':True})
a={'value':None,'reportperiod':'2019-12-31','dimension':'ARY'};q={'value':Decimal(0),'reportperiod':'2020-06-30','dimension':'ARQ'};chosen,_=merge(a,q);assert chosen['value']==0;checks.append({'case':'merged_true_std_zero_preserved','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
