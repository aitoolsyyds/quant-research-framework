import sys
sys.path.insert(0, '/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/history_storage_pack_candidate/middle_year_capacity_sample_candidate/native_123136_2014_candidate')
import contract as C
import json
from pathlib import Path
ex=C.expectation()
paths,allowed=C.install_role_guard(Path(sys.argv[1]),ex,'check')
a=C.original_adapter(Path(sys.argv[1]))
annual,entry,book,base,req,spec,oracle,targets=a.basis(C.NATIVE)
batch,codec,rt,frame=base.runtime(req)
assert len(rt[5])==265 and targets=={C.NATIVE:ex['days']}
assert req['parts']==ex['d74'] and req['output_cap']==64<<20
assert not paths and not allowed
before=False
try:
    Path(ex['d74'][0]['path']).open('rb')
except ValueError as error:
    before=str(error).startswith('BODY_OUTSIDE_EXACT_ROLE_ALLOWLIST:')
assert before
print(json.dumps({'definitions':len(rt[5]),'keys':req['component_keys'],'target':sorted(targets),'output_cap':req['output_cap'],'rejected_B_market_open':before,'actual_market_body_opens':len(paths)}))
