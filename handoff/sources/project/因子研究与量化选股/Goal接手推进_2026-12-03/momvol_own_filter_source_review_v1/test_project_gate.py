from pathlib import Path
import json
from project_gate import classify,FIRMAGE,SOURCE
H=Path(__file__).resolve().parent
base=dict(native=1004,month='2010-01',source_id='OSAP:2026.10:FirmAge',context_version=FIRMAGE,source_version=SOURCE,signal_available_at='2010-02-01T21:00:01+00:00',latest_input_available_at='2010-02-01T21:00:00+00:00',prefix_complete=True,target_observation='OBSERVED',observed_prefix_count=23)
cases=[]
for name,patch,state in [('count1',{'observed_prefix_count':1},'SOURCE_NULL'),('count23',{},'SOURCE_NULL'),('count24',{'observed_prefix_count':24},'PENDING_REFERENCE'),('leftcensored_value_NULL',{'value':None,'state':'SOURCE_NULL'},'SOURCE_NULL'),('falseprefix',{'prefix_complete':False},'HELD'),('unknownclock',{'latest_input_available_at':None},'HELD'),('lateclock',{'latest_input_available_at':'2010-03-01T21:00:00+00:00'},'HELD'),('no_currentrow',{'target_observation':'CONFIRMED_NO_OBSERVATION'},'HELD'),('boolean_count',{'observed_prefix_count':True},'HELD')]:
 got=classify(dict(base,**patch),fact_pin_verified=True,prefix_binding_verified=True);assert got['state_candidate']==state,(name,got);cases.append(name)
assert classify(base)['state_candidate']=='HELD'
with (H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='10_ARTIFICIAL_ADOPTED_PROJECT_AGE_GATE_CASES_PASSED',cases=10,real_market_payload_opens=0,formal_credit=0,final_factor_certified=False),f,indent=2)
print('10 artificial project own-age cases passed')
