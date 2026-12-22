import sys
from oracle_job import *
phase,task=sys.argv[1:]
assert task in {'other39-daily6.00.2012','other39-daily6.00.2020'}
own=HERE/task/'execution_v1'
m,c=bind(own)
if phase=='projection':result=m.materialize(m.pin(own/'PROJECTION_SCOPE.json'),own/'PROJECTION.json')
elif phase=='expected':result=c.calculate(m.pin(own/'PROJECTION.json'),m.pin(own/'EXPECTED_SCOPE.json'),own/'EXPECTED_CANDIDATE.json')
else:raise ValueError(phase)
print(json.dumps(result))
