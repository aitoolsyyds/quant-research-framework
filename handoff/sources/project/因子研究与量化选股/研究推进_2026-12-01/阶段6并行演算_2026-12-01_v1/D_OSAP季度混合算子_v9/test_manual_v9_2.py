import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators_v9_2 import calculate
from quarter_panel_v9_1 import QuarterPanel,Cell,Issue,quarter_start,month
P=Path(__file__).resolve().parent
vals={100:{'assets':200,'revenue':120,'cor':80,'sgna':20,'rnd':10,'taxexp':12},97:{'assets':160,'revenue':100,'cor':60,'sgna':15,'rnd':8,'taxexp':10},88:{'assets':100,'revenue':80,'cor':40,'sgna':10,'rnd':4,'taxexp':8}}
def panel(name,changes=None,no_y=False):
 q={m:{f:Cell(F(v),'VALID',({'dimension':'ARQ','reportperiod':str(base),'field':f},))for f,v in data.items()}for base,data in vals.items()for m in range(base,min(101,base+3))};y={m:{'assets':Cell(F(v),'VALID',({'dimension':'ARY','reportperiod':str(m),'field':'assets'},))}for m,v in[(100,1000),(88,800)]}
 for(dim,m,f),v in(changes or{}).items():
  grid=q if dim=='ARQ'else y;grid[m][f]=Cell(F(v)if v is not None and not isinstance(v,str)else None,'SOURCE_MISSING'if v is None else v if isinstance(v,str)else'VALID',({'dimension':dim,'reportperiod':str(m),'field':f},))
 if no_y:y.pop(100)
 return QuarterPanel(q,y,100,name)
checks=[]
def check(name,want,changes=None,error=None,no_y=False):
 ctx=panel(name,changes,no_y)
 try:got=calculate(name,ctx);assert error is None and got==want,(name,got,want)
 except Issue as exc:assert error and exc.code.startswith(error),(name,exc.code,error)
 checks.append({'name':name,'expected':str(want)if want is not None else None,'error':error,'branches':ctx.branches,'match':True})
for n,w in [('GPlag_q',F(1,4)),('OPLeverage_q',F(1,2)),('OperProfRDLagAT_q',F(3,16)),('CapTurnover_q',F(3,4)),('sgr_q',F(1,2)),('rd_sale_q',F(1,20)),('AssetGrowth_q',F(1)),('ChTax',F(1,200))]:check(n,w)
check('OPLeverage_q',F(2,5),{('ARQ',100,'sgna'):None})
check('OperProfRDLagAT_q',F(1,8),{('ARQ',100,'rnd'):None})
check('OperProfRDLagAT_q',None,{('ARQ',100,'sgna'):None},error='SOURCE_DEFINED_NULL')
check('GPlag_q',F(1,8),{('ARQ',100,'revenue'):None})
check('GPlag_q',None,{('ARQ',97,'assets'):0},error='SOURCE_EXPLICIT_L3_ASSETS_NULL_OR_ZERO')
check('AssetGrowth_q',None,{('ARQ',88,'assets'):0},error='HELD_UNBOUND_SOURCE_NONFINITE_ZERO_DEN')
check('sgr_q',None,{('ARQ',88,'revenue'):0},error='SOURCE_EXPLICIT_ZERO_NULL')
check('rd_sale_q',None,{('ARQ',88,'rnd'):0},error='SOURCE_POSTFILTER_ZERO_NULL')
check('rd_sale_q',None,{('ARQ',88,'rnd'):0,('ARQ',88,'revenue'):0},error='SOURCE_NAN_DROPPED_BY_PANDAS_EXPORT')
check('CapTurnover_q',None,{('ARQ',100,'revenue'):0,('ARQ',97,'assets'):0},error='SOURCE_NAN_DROPPED_BY_PANDAS_EXPORT')
check('ChTax',None,no_y=True,error='MISSING_CURRENT_ANNUAL_INNER_JOIN_MODEL_ROW')
check('ChTax',None,{('ARY',88,'assets'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('OperProfRDLagAT_q',None,{('ARQ',100,'rnd'):'REJECTED_NATIVE_financial_nonreliance'},error='REJECTED_NATIVE_financial_nonreliance')
for report,filed,expected in [('2020-09-30','2020-11-15',month('2020-12-01')),('2020-09-30','2021-02-15',month('2021-02-01')),('2020-09-30','2021-04-15',None),('2020-04-30','2020-06-15',month('2020-07-01'))]:
 assert quarter_start(report,filed)==expected;checks.append({'project_clock':[report,filed],'expected_month':expected,'match':True})
(P/'manual_checks_v9_2.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'ARTIFICIAL_ONLY':True,'results':checks,'source_fact_or_quality_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks)}))
