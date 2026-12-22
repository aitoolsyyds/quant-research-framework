"""037 dependency-boundary repair. Historical component cannot receive current O."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,math
p=Path(__file__).resolve().parent.parent/'C_Formulaic018_037计算_v5/kernels.py';s=importlib.util.spec_from_file_location('accepted037_fraction_math',p);k=importlib.util.module_from_spec(s);s.loader.exec_module(k)
VERSION='PROJECT_FORMULAIC037_SEPARATE_COMPONENT_DEPENDENCIES_V2'
def valid(values):return all(math.isfinite(float(v))and v>0 for v in values)
def history_component(historical_open200,close201):
 if len(historical_open200)!=200 or len(close201)!=201:raise ValueError('EXACT_200_OPEN_201_CLOSE_SLOTS_REQUIRED')
 if not valid(historical_open200)or not valid(close201):return None
 o=list(map(F.from_float,map(float,historical_open200)));c=list(map(F.from_float,map(float,close201)));ms=k.moments([a-b for a,b in zip(o,c[:-1])],c[1:])
 if ms is None:return None
 xy,xx,yy=ms;return (1 if xy>0 else -1 if xy<0 else 0)*xy*xy/(xx*yy)
def current_component(current_open,current_close):
 if not valid([current_open,current_close]):return None
 return F.from_float(float(current_open))-F.from_float(float(current_close))
def calculate(opens,closes,pids):
 first={};second={}
 for i,p in enumerate(pids):
  first[p]=history_component(opens[i,:200],closes[i,:201]);second[p]=current_component(opens[i,200],closes[i,200])
 a=k.rank(first);b=k.rank(second);return {'first_keys':first,'second_keys':second,'rank1':a,'rank2':b,'raw':{p:None if a[p]is None or b[p]is None else a[p]+b[p]for p in pids},'first_denominator':sum(x is not None for x in first.values()),'second_denominator':sum(x is not None for x in second.values())}
