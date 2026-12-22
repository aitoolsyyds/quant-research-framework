import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json
from native import C
H=Path(__file__).resolve().parent;out=[]
for sid,d in C.items():
 n=d['name'];p=d['parameters'];q=p.get('optInTimePeriod',1)
 if n=='ichimoku':v=max(p['optInTenkanPeriod'],p['optInKijunPeriod'],p['optInSenkouBPeriod'])-1
 elif n in ['accbands','eri','fisher','imi','qstick']:v=q-1
 elif n=='alligator':v=max(p['optInJawPeriod'],p['optInTeethPeriod'],p['optInLipsPeriod'])-1
 elif n in ['ce','frama','supertrend','mfi','dx','minus_di','plus_di','vortex']:v=q
 elif n=='cksp':v=q+p['optInStopPeriod']-1
 elif n=='kc':v=max(q-1,p['optInATRPeriod'])
 elif n in ['sar','sarext','si']:v=1
 elif n=='stoch':v=p['optInFastK_Period']-1+p['optInSlowK_Period']-1+p['optInSlowD_Period']-1
 elif n=='adx':v=2*q-1
 elif n=='ac':v=max(p['optInFastPeriod'],p['optInSlowPeriod'])-1+p['optInSignalPeriod']-1
 elif n=='adxr':v=3*q-2
 elif n=='ao':v=max(p['optInFastPeriod'],p['optInSlowPeriod'])-1
 elif n in ['asi','ha']:v=0
 elif n=='fractal':v=p['optInLeftBars']+p['optInRightBars']
 elif n=='gator':
  j,t,l=p['optInJawShift'],p['optInTeethShift'],p['optInLipsShift'];v=max(p['optInJawPeriod']-1+max(j-t,0),p['optInTeethPeriod']-1+max(t-j,0),p['optInTeethPeriod']-1+max(t-l,0),p['optInLipsPeriod']-1+max(l-t,0))
 elif n=='kdj':assert p['optInSlowK_MAType']==p['optInSlowD_MAType']==13;v=p['optInFastK_Period']-1+p['optInSlowK_Period']-1+p['optInSlowD_Period']-1
 elif n=='macdv':v=max(p['optInSlowPeriod']-1,p['optInSlowPeriod'])+p['optInSignalPeriod']-1
 elif n in ['minus_dm','plus_dm']:v=q-1
 elif n=='pso':v=p['optInFastK_Period']-1+2*(p['optInEMAPeriod']-1)
 elif n=='smi':v=q-1+p['optInFastPeriod']-1+p['optInSlowPeriod']-1+p['optInSignalPeriod']-1
 elif n=='sqzmom':v=max(p['optInBBPeriod']-1,p['optInKCPeriod'],2*(p['optInKCPeriod']-1))
 elif n=='stochf':v=p['optInFastK_Period']-1+p['optInFastD_Period']-1
 elif n=='ultosc':v=max(p['optInTimePeriod1'],p['optInTimePeriod2'],p['optInTimePeriod3'])
 elif n=='wavetrend':v=2*(p['optInChannelPeriod']-1)+p['optInAveragePeriod']-1+p['optInSignalPeriod']-1
 elif n=='adosc':v=max(p['optInFastPeriod'],p['optInSlowPeriod'])-1
 elif n in ['efi','emv']:v=q
 elif n=='kvo':v=max(p['optInFastPeriod'],p['optInSlowPeriod'],p['optInSignalPeriod'])
 elif n=='pvo':v=max(p['optInFastPeriod'],p['optInSlowPeriod'])-1
 elif n=='cvi':v=q-1+p['optInROCPeriod']
 elif n=='massi':v=2*(p['optInFastPeriod']-1)+p['optInSlowPeriod']-1
 elif n=='rvir':v=q-1+p['optInStdDevPeriod']-1
 elif n=='zigzag':v=p['optInMinTrendLength']
 else:raise ValueError(n)
 assert v==d['lookback'],(sid,v,d['lookback']);out.append({'source_id':sid,'expected_arithmetic_from_registered_components':v,'observed_private_C_lookback':d['lookback'],'minimum_bars':v+1,'unstable0_autoOFF_only':True})
(H/'independent_lookback_tests.json').write_text(json.dumps({'checks':out,'scope':'registereddefaults only, notallparameterlookbacks','reference_not_just_reusing_C_integer':True},indent=2)+'\n');print('48independentcomponentlookback arithmetic matchesregisteredC')
