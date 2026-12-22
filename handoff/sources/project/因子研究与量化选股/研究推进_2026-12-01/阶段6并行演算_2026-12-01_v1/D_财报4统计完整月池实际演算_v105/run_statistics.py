"""Use the frozen D103 wrapper with D105's four-source scope and readiness."""
import hashlib
import json
from pathlib import Path
from types import ModuleType

H=Path(__file__).resolve().parent
D103=H.parent/'D_财报75完整月池实际演算_v103'
MANIFEST='a70f10409f266107b7be50d57a0c496f3cd7c0162ca9b26addf4b98929df7964'


def require(value,reason):
    if not value:
        raise ValueError(reason)


def pinned(member):
    p=Path(member['path'])
    raw=p.read_bytes()
    require(p.resolve()==p and len(raw)==member['bytes'] and hashlib.sha256(raw).hexdigest()==member['sha256'],
          'D105_EXACT_D103_MEMBER:'+p.name)
    return raw


def wrapper():
    p=D103/'delivery_manifest.json'
    raw=p.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==MANIFEST,'D105_D103_FROZEN_RUN')
    members=json.loads(raw)['own_members']
    require(pinned(members['native.exit']).strip()==b'0','D105_PRIOR_NATIVE_TERMINAL')
    f=members['run_flow.py']
    body=pinned(f)
    src=body.decode()
    edits={
      "D99=B/'D_财报75严格四季流量完整月池准备_v99'":"D99=B/'D_财报4统计完整月池准备_v102'",
      "C104=B/'C_财报75严格四季流量事前独立预期_v104'":"C104=B/'C_财报4统计事前独立预期_v105'",
      'D103财报75完整月池实际计算放行_v1.json':'D105财报4统计完整月池实际计算放行_v1.json',
      'aa95c3630820a8232e4481a00e4d0e5505c1e30d2586af833ac549d9e5bb3bcb':
          '4fcf618ad1675e6437425606e43c2c4ad1e0c3e2f2feab871beae9233475e9b6',
      'D103_FULL_FLOW75_READY_FOR_INDEPENDENT_COMPARISON':'D105_FULL_STAT4_READY_FOR_INDEPENDENT_COMPARISON',
      'ROOT_RELEASED_FISCAL75_202012_CORRECTNESS_ONLY':'ROOT_RELEASED_FISCAL4_STAT_202012_CORRECTNESS_ONLY',
      "members['flow.py']":"members['statistics_lane.py']",
      "if k not in ('status','scope_limits')":"if k!='status'",
      "and plan['status']=='D99_COMPLETE_PUBLIC_PLAN_REAL_RUN_PENDING_RELEASE'\n            and plan['scope_limits']==[desc,*b.plan['scope_limits'][1:]],":
          "and plan['status']=='D102_PUBLIC_4_STAT_REAL_PENDING',",
      '194250':'10360','==75':'==4',"len(plan['numeric_fields'])==25":"len(plan['numeric_fields'])==5",'1350':'72',
      'C104_INDEPENDENT_FIXED_SAMPLE_EXPECTATIONS_READY':'C105_INDEPENDENT_FIXED_SAMPLE_EXPECTATIONS_READY',
      "sys.modules.get('flow')":"sys.modules.get('statistics_lane')",
      "ModuleType('flow')":"ModuleType('statistics_lane')",
      "sys.modules['flow']":"sys.modules['statistics_lane']",
      "sys.modules.pop('flow')":"sys.modules.pop('statistics_lane')",
    }
    for old,new in edits.items():
        require(old in src,'D105_EXACT_SCOPE_BINDING:'+old)
        src=src.replace(old,new)
    src=src.replace('D103_','D105_')
    m=ModuleType('_d105_bound_d103')
    m.__file__=__file__
    exec(compile(src,f['path']+':D105_4_STAT_SCOPE','exec'),m.__dict__)
    prev=m.executor
    def executor():
        native,cost=prev()
        return native,cost+len(raw)+len(body)+members['native.exit']['bytes']
    m.executor=executor
    return m


if __name__=='__main__':
    wrapper().main()
