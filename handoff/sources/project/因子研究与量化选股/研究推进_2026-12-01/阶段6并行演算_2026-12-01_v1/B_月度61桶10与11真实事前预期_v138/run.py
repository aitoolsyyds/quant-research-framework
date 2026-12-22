"""Run or verify the pinned B127 serial path for the approved 10/11 wave."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
BASE=HERE.parent/'B_月度61桶05与06真实事前预期_v127'
INDEX=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/B133月度61桶10与11事前独立预期串行放行索引_v1.json')
SHA='5d39b64c8eff5238e79b3a615e310f3d601cdcc9804d5929728c750d228224f5'
RUNNER=('run_expectations.py',5384,'845ae14a463ee697e1332dd6b2fa62d2834a2cf4e5b326fe987060a383476d35')
VERIFIER=('freeze_delivery.py',8227,'9bbb8c38ceb5f36b704784bc9d5a6b343014268481b62b890197d7fc979c25be')


def module(name,spec):
    filename,size,digest=spec
    path=BASE/filename
    raw=path.read_bytes()
    if (len(raw),sha256(raw).hexdigest())!=(size,digest):
        raise SystemExit('Exact frozen B127 code changed: '+filename)
    obj=ModuleType(name)
    obj.__file__=str(path)
    exec(compile(raw,str(path),'exec'),vars(obj))
    return obj


def main():
    runner=module('run_expectations',RUNNER)
    runner.HERE=HERE
    if sys.argv[1:]==[str(INDEX),SHA]:
        return runner.main(INDEX,SHA)
    if sys.argv[1:]==['--freeze',str(INDEX),SHA]:
        sys.modules['run_expectations']=runner
        check=module('b127_frozen_verifier',VERIFIER)
        save=check.save
        def bind(name,obj):
            if name in ('expectation_summary.json','delivery_manifest.json'):
                obj=dict(obj,status=obj['status'].replace('B127_','B138_',1),
                         original_frozen_tools=[dict(path=str(BASE/f),bytes=n,sha256=h) for f,n,h in (RUNNER,VERIFIER)])
            return save(name,obj)
        check.save=bind
        return check.main(str(INDEX),SHA)
    raise SystemExit('run.py [--freeze] EXACT_CONTROLLER_INDEX SHA')


if __name__=='__main__':
    raise SystemExit(main())
