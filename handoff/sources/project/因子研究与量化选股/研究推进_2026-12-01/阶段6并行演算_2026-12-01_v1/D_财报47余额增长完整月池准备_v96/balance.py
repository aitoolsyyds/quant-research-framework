"""D96 scope plus the existing typed loader, selector, formula and bucket paths."""
import hashlib
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

H=Path(__file__).resolve().parent
P=H.parent
D94=P/'D_财报8年季混合完整月池准备_v94'
D89=P/'D_财报162正式计算扩展排程_v89'
D94_SHA='fc0ec4c4761c530c7875271a69eb2be2cd417f56d5bb73343553425b2a767070'
D89_SHA='57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5'


def require(condition,reason):
    if not condition:
        raise ValueError(reason)


def descriptor(path,body):
    return dict(path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())


def manifest_member(directory,sha,name):
    path=directory/'delivery_manifest.json'
    body=path.read_bytes()
    manifest=descriptor(path,body)
    require(manifest['sha256']==sha,'D96_FROZEN_MANIFEST_DRIFT')
    return manifest,json.loads(body)['members'][name]


def bound(pin):
    p=Path(pin['path'])
    body=p.read_bytes()
    require(descriptor(p,body)==pin,'D96_EXACT_FILE_DRIFT:'+p.name)
    return body


def setup():
    d94,source=manifest_member(D94,D94_SHA,'mixed.py')
    loader=importlib.util.module_from_spec(importlib.util.spec_from_file_location('_d96_d94_loader',source['path']))
    exec(compile(bound(source),source['path'],'exec'),loader.__dict__)
    d92,bucket,ns,d92pin,d93pin=loader.imports()
    d89,dx=manifest_member(D89,D89_SHA,'fiscal162_sources.json')
    _,planpin=manifest_member(loader.D92,d92pin['sha256'],'execution_plan.json')
    original=json.loads(bound(planpin))
    cards=[c for c in json.loads(bound(dx))['all_162_individual_rows'] if c['group']=='C_JKP_BALANCE_AND_GROWTH']
    ids=[c['source_id'] for c in cards]
    fields=sorted({f for c in cards for f in c['effective_numeric_fields']+c['additional_validated_preparation_fields']})
    require(len(ids)==len(set(ids))==47 and set(ids).isdisjoint(original['sources']),'D96_EXACT_47_GROUP')
    require(all(c['dimensions']==['ARY','ARQ'] and c['strict_four_quarters'] is False for c in cards)
            and len(fields)==13,'D96_EXACT_STOCK_AND_FIELD_SCOPE')
    plan=dict(original,status='D96_PUBLIC_PREPARED_SCOPE_ONLY',sources=ids,operator_cards=cards,
              numeric_fields=fields,expected_keys=121730)
    require(len(plan['targets'])==len(set(plan['targets']))==2590 and len(ids)*len(plan['targets'])==121730
            and plan['period']=='202012' and plan['decision_at']=='2021-01-04T21:00:01+00:00'
            and plan['prepared_reads']['max_files']==709
            and plan['prepared_reads']['full_prepared_file_bytes']==350760923,'D96_EXACT_UNCHANGED_SHARED_AXIS')
    p=dict(D92_manifest=d92pin,D93_manifest=d93pin,D94_manifest=d94,D94_dimensions_loader=source,
           D89_manifest=d89,D89_sources=dx,D92_plan=planpin)
    return SimpleNamespace(plan=plan,load_pool=ns['load_pool'],stack=ns['stack'],d92=d92,bucket=bucket,pins=p)
