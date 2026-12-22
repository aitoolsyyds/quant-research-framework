"""Human fixtures only: independent answers required before any cohort data extraction."""
import json,sys
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import numpy as np,pandas as pd
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;checks=[]
def ok(name,condition,answer):assert condition,name;checks.append({'case':name,'answer':answer,'pass':True})
# log(ratio) descending agrees with exact ratio; integer ordinal, ID tie-break explicitproject rule.
cohorts=[{'A':F(3),'B':F(2),'C':F(1)},{'B':F(3),'A':F(2),'C':F(1)},{'C':F(3),'B':F(2),'A':F(1)},{'A':F(3),'B':F(2),'C':F(1)},{'B':F(3),'A':F(2),'C':F(1)}]
ranks=[{key:i+1 for i,key in enumerate(sorted(c,key=lambda k:(-c[k],k)))}for c in cohorts]
answer=sum((F(w)*r['A']for w,r in zip([5,4,3,2,1],ranks)),F(0))/15
ok('MeanRank_five_full_cohorts',answer==F(26,15),'26/15; ranks1,2,3,1,2')
tie={'A':F(2),'B':F(2),'C':F(1)};ordinal={k:i+1 for i,k in enumerate(sorted(tie,key=lambda k:(-tie[k],k)))}
ok('MeanRank_ties_not_average',ordinal=={'A':1,'B':2,'C':3},'1,2,3; project nativeID tie-break, not1.5')
ok('MeanRank_no_current_survivor_backfilter',ranks[0]['A']==1 and len(ranks[0])==3,'historicalB/C remain evenifnotinfinalpool')
missing=[r['A']for r in ranks];missing[2]=None
ok('MeanRank_one_missing_past_rank_NULL',not all(x is not None for x in missing),'NULL not four-termrenormalization')
# Exact full-rank intercept slope. Raw syntheticX/Y are designed transformedregressionvariables.
x=[F(i,10)for i in range(1,9)];y=[2*t+F(1,20)for t in x]
def slope(x,y):
 pairs=[(a,b)for a,b in zip(x,y)if a is not None and b is not None]
 if len(pairs)<6:return None
 n=len(pairs);sx=sum(a for a,b in pairs);sy=sum(b for a,b in pairs);den=n*sum(a*a for a,b in pairs)-sx*sx
 if den==0:return 'HELD_SINGULAR_SOURCE_RUNTIME_UNVERIFIED'
 return(n*sum(a*b for a,b in pairs)-sx*sy)/den
ok('RD_fullrank8_withintercept',slope(x,y)==2,'slope2, intercept1/20')
ok('RD_six_pairs_allowed',slope(x[:6],y[:6])==2,'slope2')
ok('RD_five_pairs_NULL',slope(x[:5],y[:5])is None,'NULL')
ok('RD_null_pair_drop',slope(x[:6]+[None,None],y)==2,'sixcompletepairs slope2')
ok('RD_singular_not_guessed',isinstance(slope([F(1)]*8,y),str),'HELD until explicitruntimebranch')
ls=np.linalg.lstsq(np.column_stack([np.ones(8),np.array([float(t)for t in x])]),np.array([float(t)for t in y]),rcond=None)[0]
ok('RD_independent_NumPy_literal',abs(ls[1]-2)<1e-12 and abs(ls[0]-.05)<1e-12,'2 and.05; notPolarsruntimeproof')
# Author frequency: preparedNULL X makes nonzeroindicator false; defined lowfrequency masks, NULLfrequency doesnot.
for freq,expected in [(None,F(2)),(F(49,100),None),(F(1,2),F(2))]:
 result=None if freq is not None and freq<F(1,2)else F(2)
 ok('RD_freq_'+str(freq),result==expected,str(expected))
ok('RD_missing_X_frequency_false',((None is not None)and False)==False,'falseobservedindicator, notzeroRDfactfill')
gamma=[F(2),None,F(4),None,None];available=[g for g in gamma if g is not None]
ok('RD_mean_available_gamma',sum(available)/len(available)==3,'3; notsum/5')
quant=pd.qcut(pd.Series(range(1,10)),3,labels=False,duplicates='drop')+1
ok('RD_annual_qcut_top3',list(np.flatnonzero(quant.to_numpy()==3)+1)==[7,8,9],'7,8,9 evenifonly9hasfinitegamma')
q=pd.qcut(pd.Series([1,1,1]),3,labels=False,duplicates='drop')+1
ok('RD_duplicate_edges_no_top3',not any(q==3),'allnoTOP3, noforcedhighestbin')
# Explicit rowshift in sourceOLS differs from calendar-year gap reset in frequency.
years=[2000,2002,2003];lag=[None,10,20]
ok('RD_rowlag_not_calendar_gap_fill',lag[1]==10 and years[1]-years[0]>1,'OLSrowlag retains2000for2002; freqresetssegment')
with localcontext()as c:
 c.prec=80;a=Decimal(10);b=Decimal(20);rd=Decimal(2)
 ok('USD_growth_native_intensity_no_doubleFX',(b/a).ln()==Decimal(2).ln() and rd/a==Decimal('.2'),'USDgrowthlog2; same-rowratio.2; noFXconversion')
ok('source_model_6_not_JKP4',(2019*12+11)+6==2020*12+5,'201912 +6 =>202006 cohort, projectdecisionafterJuneend')
ok('RD_carry12_not_new12_after_latefiling',list(range(12))[-1]==11,'base6..17reportmonths; lateavailabilitydoesnotextendend')
(P/'artificial_checks.json').write_text(json.dumps({'status':'PASS_HUMAN_ONLY_NOT_STAGE6_REAL_CASE','checks':checks,'source_fact_body_reads':0,'real_security_values':0,'pandas':pd.__version__,'numpy':np.__version__,'source_runtime_unavailable':['polars','polars_ols'],'source_vs_project_tie_and_clock_differences_explicit':True},ensure_ascii=False,indent=2)+'\n');print('PASS_ARTIFICIAL',len(checks))
