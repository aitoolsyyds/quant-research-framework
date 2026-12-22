"""Bind the remaining four D89 statistics definitions to the existing D99 provider."""
import hashlib
import json
from pathlib import Path
from types import ModuleType

H=Path(__file__).resolve().parent
D99=H.parent/'D_财报75严格四季流量完整月池准备_v99'
D99_SHA='aa95c3630820a8232e4481a00e4d0e5505c1e30d2586af833ac549d9e5bb3bcb'
IDS={'JKP-EXT251:gmar_ch5','JKP-EXT251:gpoa_ch5','JKP153:ocfq_saleq_std','JKP153:saleq_su'}


def require(value,reason):
    if not value:
        raise ValueError(reason)


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def bound(desc):
    p=Path(desc['path'])
    b=p.read_bytes()
    require(pin(p,b)==desc and p.resolve()==p,'D102_PIN_DRIFT:'+p.name)
    return b


def setup():
    p=D99/'delivery_manifest.json'
    raw=p.read_bytes()
    desc=pin(p,raw)
    require(desc['sha256']==D99_SHA,'D102_D99_FROZEN')
    files=json.loads(raw)['members']
    r=files['flow.py']
    flow=ModuleType('_d102_d99_flow')
    flow.__file__=r['path']
    exec(compile(bound(r),r['path'],'exec'),flow.__dict__)
    b=flow.setup()
    records=json.loads(bound(b.pins['D89_sources']))['all_162_individual_rows']
    cards=[c for c in records if c['group']=='E_JKP_STRICT4Q_STATISTICS']
    counts={}
    for c in records:
        counts[c['group']]=counts.get(c['group'],0)+1
    require(sorted(counts.values())==[4,8,28,47,75] and len({c['source_id'] for c in records})==162,
            'D102_EXACT_REMAINING_GROUP')
    require(set(c['source_id'] for c in cards)==IDS and len(cards)==4 and
            all(c['dimensions']==['ARY','ARQ'] and c['strict_four_quarters'] and c['style']=='JKP_STATISTICS'
                for c in cards),'D102_EXACT_FOUR')
    numeric=sorted({f for c in cards for f in c['effective_numeric_fields']+c['additional_validated_preparation_fields']})
    require(numeric==['assets','cor','gp','ncfo','revenue'],'D102_EXACT_NUMERIC_FIELDS')
    plan=dict(b.plan,operator_cards=cards,sources=[c['source_id'] for c in cards],numeric_fields=numeric,
              expected_keys=10360,status='D102_PUBLIC_SCOPE_ONLY')
    require(len(plan['targets'])==2590 and plan['period']=='202012'
            and plan['decision_at']=='2021-01-04T21:00:01+00:00','D102_SCORING_AXIS')
    b.plan=plan
    b.pins=dict(b.pins,D99_manifest=desc,D99_provider=r)
    b.independent_input_interface=flow.independent_input_interface
    return b
