"""Artificial cache clock invariance probe; no source or old real output reads."""
from pathlib import Path
from copy import deepcopy
from datetime import datetime,timedelta
import importlib.machinery,sys,json
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;C=R.parent/'C_横截面34共享上下文_v36'
orig=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,name):
 p=Path(loader.path)
 if p.suffix=='.py'and p.is_relative_to(R.parent):return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return orig(loader,name)
importlib.machinery.SourceFileLoader.get_code=source_only;sys.path.insert(0,str(C))
from artificial_fixtures import fixture,row
from component import calculate,request
x=fixture();x['schedules']=x['schedules'][-1:];t=259;p0,p1=x['ids'][:2]
late=x['schedules'][0]['signal_available_at'];row(x,p0,t)['fields']['high']['available_at']=late
first=calculate(request('FORMULAIC101:022'),x)
y=deepcopy(x);y['schedules'][0]['output_ids']=[p1,p0]+y['ids'][2:]
second=calculate(request('FORMULAIC101:022'),y)
a=next(z for z in first['rows']if z['security_id']==p1);b=next(z for z in second['rows']if z['security_id']==p1)
result=dict(observation='UNRELATED_LOCAL_CLOCK_CACHED_IN_CS_RANK_TRACE',source='FORMULAIC101:022',p0=p0,p1=p1,p0_high_available=late,common_ready=x['calendar'][t]['input_ready_at'],p1_after_p0=a,p1_first=b,raw_equal=a['raw']==b['raw'],status_equal=a['status']==b['status'],clock_equal=a['latest_input_available_at']==b['latest_input_available_at'],explanation='022 reads per-security H/V before CS rank(SD(C,20)); the rank caches preexisting ctx.max_clock even though its saved refs contain only C. p1 inherits p0 high clock depending output order.')
(R/'clock_probe_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(raw_equal=result['raw_equal'],status_equal=result['status_equal'],clock_equal=result['clock_equal'],first_clock=a['latest_input_available_at'],second_clock=b['latest_input_available_at'])))
