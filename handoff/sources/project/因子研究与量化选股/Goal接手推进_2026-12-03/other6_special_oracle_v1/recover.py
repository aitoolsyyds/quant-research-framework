from pathlib import Path
import sys,json
import materialize_samples as m
import calculate_expected as c
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_full_history_preparation_v1'
phase,task=sys.argv[1:];b,y=map(int,task.split('.')[-2:]);assert b in {27,30} and y in {2024,2025};own=PREP/task/'execution_v1';m.HERE=own;c.HERE=own
if phase=='projection':result=m.materialize(m.pin(own/'PROJECTION_SCOPE_special_v1.json'),own/'PROJECTION.json')
elif phase=='expected':result=c.calculate(m.pin(own/'PROJECTION.json'),m.pin(own/'EXPECTED_SCOPE_special_v1.json'),own/'EXPECTED_CANDIDATE.json')
else:raise ValueError(phase)
print(json.dumps(result))
