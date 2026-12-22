from pathlib import Path
import sys,json,runpy
HERE=Path(__file__).resolve().parent
import supplement as s
import pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
phase,task=sys.argv[1:];s.need(task=='cross26.bucket37.supplement','EXACT_TASK')
release=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in release['pins']:s.checked(ref)
s.context()
if phase=='prepare':result=s.prepare_data()
elif phase=='expected':
 runpy.run_path(str(HERE/'build_expected.py'),run_name='__main__');result=dict(status='EXPECTED_CANDIDATE_CREATED_NOT_PRODUCTION')
elif phase=='verify':
 module=runpy.run_path(str(s.FROZEN/'verify_supplement.py'));native=HERE/'native'/task
 result=module['verify'](s.pin(native/'prepare.launch.json'),s.pin(native/'prepare.exit.json'))
 with (HERE/'SUPPLEMENT_ACCEPTANCE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
else:raise ValueError(phase)
print(json.dumps(result))
