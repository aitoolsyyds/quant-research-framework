"""Resolve the seven parameter discrepancies from frozen public contracts only."""
from collections import Counter
from copy import deepcopy
from pathlib import Path
import hashlib
import json
from types import ModuleType

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
B43=B/'B_财报162输出单位边界_v43'
D32=B/'D_有符号角色七项共享上下文_v32'
D99=B/'D_财报75严格四季流量完整月池准备_v99'
C104=B/'C_财报75严格四季流量事前独立预期_v104'
D103=B/'D_财报75完整月池实际演算_v103'


def take(p):
    raw=p.read_bytes()
    return raw,dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def read(p):
    data,pin=take(p)
    return json.loads(data),pin


def main():
    m,mp=read(B43/'unit_mapping.json')
    s,sp=read(D32/'specs.json')
    plan,dp=read(D99/'execution_plan.json')
    exposed={x['source_id']:x for x in plan['operator_cards']}
    affected=set(s['records'])
    assert len(affected)==7 and affected<=set(exposed)
    result,rp=read(CTL/'D103财报75完整月池独立对照中控结果_v1.json')
    ids=Counter()
    seen=set()
    for x in result['differences']:
        sid,n,month,clock=x['key']
        assert sid in affected and x['field']=='parameters' and x['producer']=={}
        assert x['expected']=={'component':sid.split(':',1)[1]} and n in plan['targets']
        assert month==plan['period'] and clock==plan['decision_at'] and (sid,n) not in seen
        seen.add((sid,n))
        ids[sid]+=1
    assert len(seen)==18130 and all(ids[x]==2590 for x in affected)
    cb,cp=take(C104/'run.py')
    assert "parameters={'component':name}" in cb.decode().splitlines()[128]
    bridge,bp=take(B/'D_财报原生版本证据修复_v60/bridge.py')
    assert "parameters=deepcopy(output_unit['parameters'])" in bridge.decode().splitlines()[215]
    ad,ap=take(B/'D_财报162跨日期人工输入适配_v49/adapter.py')
    assert "['sources']" in ad.decode().splitlines()[38] and 'unit_mapping.json' in ad.decode().splitlines()[38]
    matcher=ModuleType('_d106_public_unit_boundary')
    mf,up=take(B43/'unit_boundary.py')
    matcher.__file__=up['path']
    exec(compile(mf,up['path'],'exec'),matcher.__dict__)
    unit=matcher.UnitBoundary(m)
    cases=[]
    for name in sorted(affected):
        rec=m['sources'][name]
        card=exposed[name]
        assert 'source_parameters' not in s['records'][name]
        assert 'parameters' not in s['records'][name]['source_entry']
        assert card['source_parameters']==rec['parameters']=={} and rec['components']==['raw_exact']
        assert card['source_version']==rec['source_version'] and card['project_version']==rec['project_version']
        toy=dict(source_id=name,source_version=rec['source_version'],project_version=rec['project_version'],
            parameters={},security_id=rec['targets'][0],component_id='raw_exact',
            raw_kind='rational_exact',period_id='202012',signal_available_at='2021-01-04T21:00:00+00:00',
            unit_basis=rec['output_unit'],raw_exact=None,origin='ARTIFICIAL')
        assert unit.correct(toy)==toy
        changed=dict(toy,parameters={'component':name.split(':',1)[1]})
        try:
            unit.correct(changed)
        except ValueError as e:
            assert str(e)=='EXACT_PARAMETERS'
        else:
            raise AssertionError('unexpected metadata alias acceptance')
        fixed=dict(changed,parameters=deepcopy(card['source_parameters']))
        assert fixed==toy and unit.correct(fixed)==toy
        cases.append(dict(source=name,keys=ids[name],canonical_parameters={},typed_component='raw_exact',
           component_alias_rejected_by_frozen_acceptance=True,
           checked_independent_envelope_patch_preserves_non_parameter_fields=True))
    output=dict(status='D103_PARAMETERS_MATCH_FROZEN_CONTRACT_SEVEN_ORACLE_LABELS_DO_NOT',
      ownership='The original 75-source producer output has the correct parameter envelope.',
      recommended_action='C104 metadata normalization should derive parameters per source from the frozen D99 plan. Preserve the frozen original oracle and its raw results. Expose a versioned read-only envelope normalization or an explicit equivalence comparator; no D103 overlay is proposed.',
      evidence=dict(B43_exact_output_parameters=mp,D32_signed_source_identity=sp,D99_frozen_source_parameters=dp,
        C104_oracle_serializer=cp,D60_output_envelope=bp,D49_loaded_registry=ap,B43_parameter_guard=up,
        control_comparison=rp,production_readiness=take(D103/'RESULT_READY.json')[1]),
      discrepancy_count=len(seen),cases=cases,original_amount_reads=0,producer_body_reads=0,
      independent_value_body_reads=0,labels_effects=0)
    with (H/'diagnosis.json').open('x') as f:json.dump(output,f,ensure_ascii=False,indent=2)
    print('D106_PARAMETERS',len(cases),len(seen),flush=True)

if __name__=='__main__':
    main()
