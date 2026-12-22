import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,InputState
from context import AnnualContext,Cell
P=Path(__file__).resolve().parent
base={0:{'revenue':120,'cor':70,'inventory':30,'receivables':20,'sgna':15,'assets':200,'assetsc':80,'investmentsnc':5},12:{'revenue':100,'cor':60,'inventory':20,'receivables':10,'sgna':10,'assets':150,'assetsc':70,'investmentsnc':2},24:{'revenue':80,'cor':50,'inventory':10,'receivables':8,'sgna':8,'assets':130,'assetsc':60,'investmentsnc':1}}
def context(changes=None,absent=()):
 grid={100-lag:{k:Cell(F(v),'VALID',({'reportperiod':str(lag),'field':k},))for k,v in row.items()}for lag,row in base.items()if lag not in absent}
 for (lag,field),value in(changes or{}).items():
  status=value if isinstance(value,str)else'SOURCE_MISSING'if value is None else'VALID';grid[100-lag][field]=Cell(F(value)if status=='VALID'else None,status,({'reportperiod':str(lag),'field':field},))
 return AnnualContext(grid,100)
checks=[]
def check(name,expected,changes=None,absent=(),error=None):
 c=context(changes,absent)
 try:
  actual=calculate(name,c);assert error is None and actual==expected,(name,actual,expected,error)
 except InputState as e:
  assert error is not None and e.code.startswith(error),(name,e.code,error);actual=None
 checks.append({'name':name,'expected':str(expected)if expected is not None else None,'error':error,'branches':c.branches,'PASS':True})
answers={'GrSaleToGrInv':F(-2,3),'GrSaleToGrReceivables':F(-8,9),'GrSaleToGrOverhead':F(-1,3),'GrGMToGrSales':F(2,21),'pchgm_pchsale':F(1,20),'pchsaleinv':F(-1,5),'ChNCOA':F(37,150)}
for name,want in answers.items():check(name,want)
for name,want in {'GrSaleToGrInv':F(-3,10),'GrSaleToGrReceivables':F(-4,5),'GrSaleToGrOverhead':F(-3,10),'GrGMToGrSales':F(1,20)}.items():check(name,want,absent=(24,))
check('GrSaleToGrInv',F(-3,10),{(24,'revenue'):-100})
check('GrSaleToGrInv',None,{(12,'inventory'):0,(24,'inventory'):0},error='SOURCE_EXPLICIT_DENOMINATOR_NULL')
check('GrSaleToGrReceivables',None,{(12,'receivables'):0,(24,'receivables'):0},error='HELD_UNBOUND_SOURCE_ZERO_DIVISION')
check('GrGMToGrSales',None,{(12,'cor'):100,(24,'cor'):80},error='SOURCE_EXPLICIT_DENOMINATOR_NULL')
check('pchgm_pchsale',None,{(12,'cor'):100},error='HELD_UNBOUND_SOURCE_ZERO_DIVISION')
for lag in (0,12):check('pchsaleinv',None,{(lag,'inventory'):0},error='SOURCE_EXPLICIT_DENOMINATOR_NULL')
check('pchsaleinv',None,{(12,'revenue'):0},error='SOURCE_EXPLICIT_DENOMINATOR_NULL')
check('ChNCOA',F(4,15),{(0,'investmentsnc'):None,(12,'investmentsnc'):None})
check('ChNCOA',F(-37,150),{(12,'assets'):-150,(12,'assetsc'):-230,(12,'investmentsnc'):2})
check('ChNCOA',None,{(0,'investmentsnc'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
for name in ['GrSaleToGrInv','GrSaleToGrReceivables','GrGMToGrSales']:
 check(name,None,{(0,'revenue'):'REJECTED_NATIVE_ambiguous_latest_vintage'},error='REJECTED_NATIVE_ambiguous_latest_vintage')
check('GrGMToGrSales',None,{(12,'revenue'):F(1,10**13),(24,'revenue'):F(1,10**13)},error='SOURCE_EXPLICIT_DENOMINATOR_NULL')
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'data':'ARTIFICIAL_ONLY','results':checks,'source_fact_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks)}))
