"""Public/artificial branch and arithmetic checks, no real input reads."""
from pathlib import Path
import importlib.util,json,sys
from fractions import Fraction as F
import numpy as np
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic历史价格变化率八项_v6'
s=importlib.util.spec_from_file_location('B_manual_eight',H/'manual_eight.py');b=importlib.util.module_from_spec(s);s.loader.exec_module(b)
s=importlib.util.spec_from_file_location('C_public_AST_only',C/'oracle.py');a=importlib.util.module_from_spec(s);s.loader.exec_module(a)
cfg=json.loads((C/'contract.json').read_text());spec=next(x for x in cfg['specs']if x['source_id']=='FORMULAIC101:001')
def empty():
 return {f:np.full((1,253),np.nan)for f in ['open','high','low','close','volume']}
pools=[[0]for _ in range(253)];checks=[]
for label,closes,expected in [('inactive_missing_old',[1.,2.,3.,4.,5.,6.],F(1,2)),('unknowncondition',[1.,2.,3.,4.,np.nan,6.],None),('negative_branch_missing_old',[6.,5.,4.,3.,2.,1.],None)]:
 mats=empty();mats['close'][0,-6:]=closes
 features=b.build_features(mats,[0]);rank=b.rank({0:features[0]['arg001']});got=None if rank[0]is None else rank[0]-F(1,2);ref=a.SourceASTOracle(mats,[0],pools).compute([spec],252)['001'][0]
 assert got==ref==expected;checks.append(dict(check=label,result=str(got),expected=str(expected),literal_AST=str(ref)))
m=empty()
for f in ['open','high','low','close','volume']:m[f][0,:]=100.
m['close'][0,-2]=120.;m['close'][0,-1]=108.
v=b.build_features(m,[0])[0];assert v['sum019']==F(11,10)
assert F.from_float(m['close'][0,-1])/F.from_float(m['close'][0,2])-1==F(2,25)
checks.append(dict(check='daily_sum_vs_compound',arithmetic_daily_sum='1/10',compounded='2/25',plus_one_literal019=str(v['sum019'])))
m['close'][0,-1]=np.nan;v=b.build_features(m,[0])[0];assert v['sum052']is None
checks.append(dict(check='052_cancelled_tail_missing_still_NULL',result=str(v['sum052'])))
# Mean tied ranks and raw zero-L1 literal behavior.
assert b.rank({0:F(1),1:F(1),2:None})=={0:F(3,4),1:F(3,4),2:None}
checks.append(dict(check='tied_rank_Nvalid',result='3/4,3/4,NULL'))
(H/'artificial_checks.json').write_text(json.dumps(dict(status='PASS_PUBLIC_ARTIFICIAL_CHECKS',checks=checks,real_input_reads=0,C_production_imports=0,only_C_AST_import_artificial=True),indent=2)+'\n')
print('PASS artificial branch3 + arithmetic + cancelledtail +rank; no paid rows')

