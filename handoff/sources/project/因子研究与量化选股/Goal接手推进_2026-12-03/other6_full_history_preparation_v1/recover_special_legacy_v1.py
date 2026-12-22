import sys
from oracle_job import *
phase,task=sys.argv[1:]
job,=(r for r in json.loads((HERE/'ALL_SCOPE_READY.json').read_bytes())['records'] if r['task']==task);assert job['bucket'] in {27,30} and int(job['year'])<2024 and job['status']!='ALREADY_FORMALLY_ACCEPTED_DO_NOT_RECOMPUTE'
own=HERE/task/'execution_v1'
m,c=bind(own)
if phase=='projection':result=m.materialize(m.pin(own/'PROJECTION_SCOPE.json'),own/'PROJECTION.json')
elif phase=='expected':result=c.calculate(m.pin(own/'PROJECTION.json'),m.pin(own/'EXPECTED_SCOPE.json'),own/'EXPECTED_CANDIDATE.json')
else:raise ValueError(phase)
print(json.dumps(result))
