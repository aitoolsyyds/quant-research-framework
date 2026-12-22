from pathlib import Path
import json,sys,math
sys.dont_write_bytecode=True
import pandas as pd
from qlib.data.ops import Rank,Mean,Ref,Std
class Fixture:
 def __init__(self,values):self.series=pd.Series(values,dtype=float)
 def load(self,*args):return self.series.copy()
cases=[]
def run(name,operator,expected):
 actual=operator._load_internal('ARTIFICIAL_ONLY',0,len(expected)-1).tolist()
 assert len(actual)==len(expected)
 for a,b in zip(actual,expected):assert (b is None and math.isnan(a)) or (b is not None and abs(a-b)<1e-14),(name,a,b)
 cases.append({'name':name,'actual':[None if math.isnan(x)else x for x in actual],'expected':expected,'pass':True})
run('time_rank_ties_partial_window',Rank(Fixture([1,2,2,4,3]),5),[1,1,5/6,1,.8])
run('time_rank_missing_no_calendar_compression',Rank(Fixture([1,float('nan'),3]),2),[1,None,1])
run('mean_source_min_periods_1',Mean(Fixture([1,2,3]),3),[1,1.5,2])
run('ref1_retains_missing',Ref(Fixture([1,float('nan'),3]),1),[None,1,None])
run('std_source_ddof1',Std(Fixture([1,3]),2),[None,math.sqrt(2)])
Path(__file__).with_name('component_probe_result.json').write_text(json.dumps({'status':'PASS_5_ARTIFICIAL_SOURCE_COMPONENT_PROBES_ONLY','cases':cases,'real_data_reads':0,'scope':'Qlib native _load_internal only; no provider/dispatcher/guard/PIT/full variants acceptance'},indent=2)+'\n')
print('PASS',len(cases),'artificial component probes; real data0')
