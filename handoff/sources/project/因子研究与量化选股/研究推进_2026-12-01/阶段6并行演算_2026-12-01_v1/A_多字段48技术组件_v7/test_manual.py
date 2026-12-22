import sys
sys.dont_write_bytecode=True
from pathlib import Path
from fractions import Fraction
from decimal import Decimal
import json,ctypes,math
from native import C,call,LIB
from test_math import equal
H=Path(__file__).resolve().parent;out=[]
base={'open':[7.]*80,'high':[8.]*80,'low':[6.]*80,'close':[7.]*80,'volume':[1000.]*80}
want={'ichimoku':[7]*4,'accbands':[Fraction(88,7),7,Fraction(18,7)],'alligator':[7]*3,'ce':[2,12],'cksp':[6,8],'frama':[7],'kc':[11,7,3],'supertrend':[1,1],'stoch':[50,50],'mfi':[0],'adx':[0],'ac':[0],'adxr':[0],'ao':[0],'asi':[0],'dx':[0],'eri':[1,-1],'fisher':[0,0],'fractal':[0,0],'gator':[0,0],'imi':[50],'kdj':[50,50,50],'macdv':[0,0,0],'minus_di':[0],'minus_dm':[0],'plus_di':[0],'plus_dm':[0],'pso':[0],'qstick':[0],'si':[0],'smi':[0,0],'sqzmom':[0,3],'stochf':[50,50],'ultosc':[50],'vortex':[1,1],'wavetrend':[0,0],'adosc':[0],'efi':[0],'emv':[0],'pvo':[0],'cvi':[0],'massi':[25],'rvir':[50],'ha':[7,8,6,7]}
for name,expected in want.items():
 sid='TALIB::'+name.upper();c=C[sid];b,y=call(sid,{f:base[f]for f in c['fields']});qs=[Decimal(v.numerator)/Decimal(v.denominator)if isinstance(v,Fraction)else Decimal(v)for v in expected];assert all(equal(v,q,t)for v,q,t in zip(y[-1],qs,c['output_types'])),(name,y[-1],expected);out.append({'source_id':sid,'fixture':'constant_close7_high8_low6_volume1000','expected':list(map(str,expected)),'actual_last':y[-1]})
# SAR reversal chart worked independently: low<=previousSAR, thenhigh>=shortSAR.
for name,expected in [('sar',[[1.],[3.],[.5]]),('sarext',[[1.],[-3.],[.5]])]:
 b,y=call('TALIB::'+name.upper(),{'high':[2.,3.,2.,4.],'low':[1.,2.,.5,2.]});assert y==expected;out.append({'source_id':'TALIB::'+name.upper(),'fixture':'long_short_long_reversals','expected':expected,'actual':y})
b,y=call('TALIB::SI',{'open':[1.,1.],'high':[2.,3.],'low':[.5,1.],'close':[1.,2.]});assert y==[[25.]];out.append({'source_id':'TALIB::SI','fixture':'swing_n1.5_r2_k2_limit3','expected':25,'actual':y})
b,y=call('TALIB::ASI',{'open':[1.,1.],'high':[2.,3.],'low':[.5,1.],'close':[1.,2.]});assert y==[[0.],[25.]];out.append({'source_id':'TALIB::ASI','fixture':'seed0_plus_swing25','expected':[0,25],'actual':y})
# Confirmed fractal visible on t4, namespivot t2; no backdating the signal.
cols={'high':[10.,11.,15.,11.,10.,100.],'low':[9.,8.,5.,8.,9.,1.]};b,y=call('TALIB::FRACTAL',cols);bb,short=call('TALIB::FRACTAL',{f:v[:5]for f,v in cols.items()});assert y[0]==short[0]==[100,100];out.append({'source_id':'TALIB::FRACTAL','fixture':'two_sided_pivot2_confirm4_future5_independent','expected':[100,100],'actual':y[0],'signal_ordinal':4,'chart_pivot_ordinal':2})
# Zigzag seed downlow1, reversal BEFOREextension, equalhigh moves pivotindex forward.
z={'high':[2.,3.,3.,2.,4.],'low':[1.,2.,2.9,1.,3.]};b,y=call('TALIB::ZIGZAG',z);assert y==[[3.,1,1],[3.,1,2],[1.,-1,3],[4.,1,4]];bb,short=call('TALIB::ZIGZAG',{f:v[:3]for f,v in z.items()});assert y[:2]==short;out.append({'source_id':'TALIB::ZIGZAG','fixture':'threshold_reversal_then_equal_extreme_index','actual':y,'prefix_causal':True})
# Directional ties anduptrend definitions separate +DM sum from DIpercentage.
N=60;col={'high':[float(i+10)for i in range(N)],'low':[float(i+8)for i in range(N)],'close':[float(i+9)for i in range(N)]}
for name,expected in [('plus_di',50),('minus_di',0),('dx',100),('adx',100),('adxr',100)]:
 d=C['TALIB::'+name.upper()];b,y=call(d['source_id'],{f:col[f]for f in d['fields']});assert abs(y[-1][0]-expected)<1e-12;out.append({'source_id':d['source_id'],'fixture':'up1_trueRange2','expected':expected,'actual':y[-1][0]})
z=Fraction(13)
for i in range(14,N):z=z*13/14+1
b,y=call('TALIB::PLUS_DM',{f:col[f]for f in ['high','low']});assert abs(Fraction.from_float(y[-1][0])-z)<Fraction(1,10**12);out.append({'source_id':'TALIB::PLUS_DM','fixture':'13change seed thenWilder-sum','expected_exact':str(z),'actual':y[-1][0]})
# KVO uses seed1 rather than SMA; genuine zero-range sequence haszeroVF.
b,y=call('TALIB::KVO',{f:[1000. if f=='volume' else 7.]*80 for f in C['TALIB::KVO']['fields']});assert y[-1]==[0.,0.];out.append({'source_id':'TALIB::KVO','fixture':'zero_HL_range_force0','expected':[0,0],'actual':y[-1]})
# Real source display helpers are observed and kept distinct from signal timestamps.
shifts={}
for name,expected in [('ichimoku',[0,0,26,26]),('alligator',[8,5,3]),('gator',[5,3]),('fractal',[-2,-2])]:
 d=C['TALIB::'+name.upper()];fn=getattr(LIB,name+'_display_shift');fn.argtypes=[ctypes.c_int]*(len(d['parameters'])+1);fn.restype=ctypes.c_int;got=[fn(*d['parameters'].values(),i)for i in range(len(d['outputs']))];assert got==expected;shifts[d['source_id']]={'source_display_shifts':got,'signal_available_time_not_shifted':True}
(H/'manual_component_tests.json').write_text(json.dumps({'checks':out,'source_IDs_with_manual_expected':len({r['source_id']for r in out}),'display_shift_checks':shifts,'marketdata':False},indent=2)+'\n');print('manual',len(out),'sourceIDs',len({r['source_id']for r in out}),'chart shifts',shifts)
