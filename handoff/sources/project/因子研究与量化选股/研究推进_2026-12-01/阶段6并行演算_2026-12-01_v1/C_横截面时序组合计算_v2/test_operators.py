from pathlib import Path
import json,sys,math
sys.dont_write_bytecode=True
from operators import Production,rank,variance,pearson
from oracle import SourceASTOracle
from fractions import Fraction
H=Path(__file__).resolve().parent;c=json.loads((H/'contract.json').read_text());data={};units={};pools=[]
for t in range(10):
 pools.append(list(range(1,8))if t<6 else list(range(1,9)))
 for p in range(1,9):
  base=50.+p*2+t%3;row=(base-.5,base+2.,base-2.,base,float((p*7+t*3)%13));data[p,t]=row;units[p,t]=True
# Current pool newcomer has no historical rank but ordinary raw pre-Nasdaq bars exist.
prod=Production(data,pools,units);a=prod.compute(9);oracle=SourceASTOracle(data,pools,units);b=oracle.compute(c['specs'],9);count=0;issues=[]
for sid,out in a.items():
 for p,x in out.items():
  y=b[sid][p];ok=(x is None)==(y is None)and(x is None or abs(float(x)-float(y))<=1e-12+1e-10*abs(float(y)));count+=1
  if not ok:issues.append({'sid':sid,'p':p,'actual':str(x),'expected':str(y)})
assert not issues,issues
assert a['003'][8]is None and a['013'][8]is None and a['044'][8]is None # historicalrank missing, no fixed-endpoint pool substitution
assert a['010'][8]is not None and a['020'][8]is not None # raw same-class non-Nasdaq lookback allowed
rev=Production(data,[list(reversed(p))for p in pools],units).compute(9);assert rev==a
# Missing quote, known pre-common unit and zero-variance complete-window semantics.
bad=data.copy();bad.pop((1,8));o=Production(bad,pools,units).compute(9);assert o['010'][1]is None and o['020'][1]is None
u=units.copy();u[2,8]=False;o=Production(data,pools,u).compute(9);assert o['010'][2]is None
assert pearson([Fraction(1)]*5,[Fraction(i)for i in range(5)])is None
assert variance([Fraction(1)]*5)==0
assert rank({1:Fraction(0),2:Fraction(0),3:None},[1,2,3])=={1:Fraction(3,4),2:Fraction(3,4),3:None}
assert rank({1:None,2:None},[1,2])=={1:None,2:None}
(H/'test_result.json').write_text(json.dumps({'status':'PASS_SEVEN_FORMULAS_ARTIFICIAL_AST_ORACLE','scalar_comparisons':count,'issues':issues,'dynamic_pool_newcomer_not_fake_ranked':True,'raw_preNasdaq_sameclass_allowed':True,'knownpreunit_andmissing_invalid':True,'zero_variance_corr_NULL_covstd_zero_valid':True,'permutation_exact':True,'real_cache_reads':0,'source_quote_reads':0,'production_node_stats':prod.node_stats,'oracle_node_stats':oracle.node_stats},ensure_ascii=False,indent=2)+'\n');print('PASS',count,'independent sourceAST scalar cases + dynamicpool/zero/missing/permutation, realdata0')
