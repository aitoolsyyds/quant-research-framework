import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from flow_context import PurposeContext,strict_four_quarters,InputIssue
from operators import calculate,EXPRESSIONS
P=Path(__file__).resolve().parent;checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
row={'gp':cell(30),'assets':cell(100),'revenue':cell(80),'cor':cell(50),'ppnenet':cell(20),'ebit':cell(12),'intexp':cell(3),'ebitda':cell(16),'ebt':cell(9),'taxexp':cell(2),'rnd':cell(4)}
answers={'gp_at':F(3,10),'gp_atl1':F(3,8),'gp_ppen':F(3,2),'gp_sale':F(3,8),'ebit_sale':F(3,20),'ebit_at':F(3,25),'ebit_int':F(4),'ebitda_at':F(4,25),'ebitda_ppen':F(4,5),'ebitda_sale':F(1,5),'pi_sale':F(9,80),'tax_pi':F(2,9),'rd_sale':F(1,20),'rd_at':F(1,25)}
for n,w in answers.items():
 ctx=PurposeContext({24000:row,23988:{'assets':cell(80)}},24000,'ARY');got=calculate(n,ctx,25);assert got==w;checks.append({'case':n,'expected':str(w),'actual':str(got),'pass':True})
# Fiscal quarter labels include a non-calendar June fiscal year, correct four actual periods.
months=[24230,24233,24236,24239];labels=dict(zip(months,['2020-Q1','2020-Q2','2020-Q3','2020-Q4']));records={m:{'revenue':cell(i),'assets':cell(100+i)}for m,i in zip(months,[1,2,3,4])}
result,audit=strict_four_quarters(records,labels);assert result[months[-1]]['revenue']['value']==10 and result[months[-1]]['assets']['value']==104;checks.append({'case':'four_quarter_sum_and_balance_not_summed','pass':True})
badlabels=dict(labels);badlabels[months[1]]='2019-Q4';r,_=strict_four_quarters(records,badlabels);assert r[months[-1]]['revenue']['value']is None;checks.append({'case':'fiscal_sequence_gap_not_compressed','pass':True})
bad={m:dict(r)for m,r in records.items()};bad[months[1]]={'revenue':cell(None,'REJECTED_FIELD_QUALITY_4'),'assets':cell(100)};r,_=strict_four_quarters(bad,labels);assert r[months[-1]]['revenue']['state']=='REJECTED_FIELD_QUALITY_4';checks.append({'case':'bad_quality_never_zero_or_coalesced','pass':True})
bad[months[1]]={'revenue':cell(None,'SOURCE_MISSING'),'assets':cell(100)};r,_=strict_four_quarters(bad,labels);assert r[months[-1]]['revenue']['state']=='HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND';checks.append({'case':'Q4_source_YTD_fallback_not_invented','pass':True})
for dim,want in [('ARY',F(99)),('ARQ',F(30))]:
 r=dict(row);r['gp']=cell(99);c=PurposeContext({24000:r},24000,dim);assert c.gross_profit()==want;checks.append({'case':'gp_'+dim+'_role_branch','pass':True})
r=dict(row);r['gp']=cell(None,'SOURCE_MISSING');c=PurposeContext({24000:r},24000,'ARY');assert c.gross_profit()==30;checks.append({'case':'annual_GP_sourceNULL_fallback_only','pass':True})
for n,field,v,code in [('ebit_at','assets',0,'SOURCE_'),('tax_pi','ebt',-1,'SOURCE_'),('ebit_sale','revenue',-1,'HELD_'),('ebit_at','ebit',None,'HELD_')]:
 r=dict(row);r[field]=cell(v,'SOURCE_MISSING'if v is None else'VALID')
 try:calculate(n,PurposeContext({24000:r},24000,'ARY'),25);raise AssertionError('did not reject')
 except InputIssue as e:assert e.code.startswith(code);checks.append({'case':n+'_'+field+'_'+str(v),'reason':e.code,'pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
