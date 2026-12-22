"""Two explicit DTO-frequency rejections on final frozen API, no numeric replay."""
from pathlib import Path
import json
from qa import api,R
registry=api.Registry();cases=[]
q=registry.request('FORMULAIC101:033');loads=[]
try:api.calculate_supplied([q],context_headers={'CS_DAILY':{'origin':'ARTIFICIAL','frequency':'monthly'}},load_payload=lambda:loads.append(1))
except ValueError as exc:
 assert str(exc)=='EXACT_ARTIFICIAL_DTO_HEADERS'and not loads;cases.append(dict(case='wrong_daily_header',exception=str(exc),loader_calls=0))
else:raise AssertionError('wrong header accepted')
q=registry.request('OSAP:2026.10:MomRev');loads=[]
try:api.calculate_supplied([q],context_headers={'CS_MONTHLY':{'origin':'ARTIFICIAL','frequency':'monthly'}},load_payload=lambda:(loads.append(1)or {'CS_MONTHLY':{'origin':'ARTIFICIAL','frequency':'daily','rows':[]}}))
except ValueError as exc:
 assert str(exc)=='BODY_INPUT_FREQUENCY'and loads==[1];cases.append(dict(case='daily_body_under_monthly_header',exception=str(exc),loader_calls=1))
else:raise AssertionError('wrong body accepted')
(R/'dto_negative_result.json').write_text(json.dumps(dict(status='PASS_TWO_LOCAL_DTO_REJECTIONS',cases=cases,full_numeric_rerun=False),indent=2)+'\n');print('PASS',len(cases))
