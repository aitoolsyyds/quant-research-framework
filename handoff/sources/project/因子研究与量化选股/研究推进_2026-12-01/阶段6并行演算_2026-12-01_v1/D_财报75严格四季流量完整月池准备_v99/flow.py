"""D99 scope selection on D96's native prepared-input and execution interfaces."""
import hashlib
import json
from pathlib import Path
from types import ModuleType

H=Path(__file__).resolve().parent
D96=H.parent/'D_财报47余额增长完整月池准备_v96'
D96_SHA='41e1d692fd451a879ae85aa2b212c6d6cde46c58bc0729b7c98cb5558f928ef1'
C102=H.parent/'C_财报47余额增长事前独立预期_v102'
C102_CHECKPOINT_SHA='f0e1de41c5ba63c42f73bf172a1a5e5607dfb4ef88ab8a929ca862e41dc5ce38'
C102_CODE_SHA='1cda676d3e430652179ec7fe8c1d28b16a85b5c3185018a689fef526cb741efc'


def require(value,reason):
    if not value:
        raise ValueError(reason)


def pin(path,body):
    return dict(path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())


def bound(p):
    path=Path(p['path'])
    raw=path.read_bytes()
    require(path.resolve()==path and p==pin(path,raw),'D99_PIN_DRIFT:'+path.name)
    return raw


def module(p,name):
    m=ModuleType(name)
    m.__file__=p['path']
    exec(compile(bound(p),p['path'],'exec'),m.__dict__)
    return m


def setup():
    p=D96/'delivery_manifest.json'
    raw=p.read_bytes()
    d96=pin(p,raw)
    require(d96['sha256']==D96_SHA,'D99_D96_FROZEN_MANIFEST')
    members=json.loads(raw)['members']
    base=module(members['balance.py'],'_d99_d96_loader')
    b=base.setup()
    all_rows=json.loads(bound(b.pins['D89_sources']))['all_162_individual_rows']
    cards=[c for c in all_rows if c['group']=='D_JKP_STRICT4Q_FLOW']
    ids=[c['source_id'] for c in cards]
    fields=sorted({f for c in cards for f in c['effective_numeric_fields']+c['additional_validated_preparation_fields']})
    require(len(ids)==len(set(ids))==75 and set(ids).isdisjoint(b.plan['sources']) and len(fields)==25,
            'D99_EXACT_75_AND_FIELD_UNION')
    require(all(c['style']=='JKP_FLOW' and c['dimensions']==['ARY','ARQ'] and c['strict_four_quarters'] is True
                and c['source_version']=='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be' for c in cards),
            'D99_EXACT_D89_SCOPE')
    b.plan=dict(b.plan,status='D99_PUBLIC_PREPARED_SCOPE_ONLY',sources=ids,operator_cards=cards,
                numeric_fields=fields,expected_keys=194250)
    require(len(b.plan['targets'])*len(ids)==194250 and b.plan['period']=='202012'
            and b.plan['decision_at']=='2021-01-04T21:00:01+00:00'
            and b.plan['prepared_reads']['max_files']==709
            and b.plan['prepared_reads']['full_prepared_file_bytes']==350760923,'D99_FULL_POOL_SCOPE')
    b.pins=dict(b.pins,D96_manifest=d96,D96_adapter=members['balance.py'])
    b.fixture_pin=members['test_public.py']
    return b


def independent_input_interface(plan):
    """Read C102's checkpoint control only. Return references for its future oracle."""
    fields=plan['numeric_fields']
    cp=C102/'CODE_READY.json'
    code=cp.read_bytes()
    code_pin=pin(cp,code)
    require(code_pin['sha256']==C102_CODE_SHA,'D99_C102_CODE_SCOPE_DRIFT')
    sample=json.loads(code)['sample']
    ids=sample['native_ids']
    require(len(set(ids))==len(ids)==18 and sample['period']==plan['period']
            and sample['signal_at']==plan['decision_at']
            and {f'SHARADAR:{i}' for i in ids}<=set(plan['targets']),'D99_C102_SAMPLE_SCOPE')
    p=C102/'actual_prepared/INPUT_CHECKPOINT.json'
    raw=p.read_bytes()
    desc=pin(p,raw)
    require(desc['sha256']==C102_CHECKPOINT_SHA,'D99_C102_CHECKPOINT_DRIFT')
    m=json.loads(raw)
    require(m['origin']=='REAL' and len(set(m['numeric_fields']))==30 and set(fields)<=set(m['numeric_fields'])
            and m['selected_report_rows']==1339 and set(m['selected_state_counts'])=={'PRESERVED_ARY','PRESERVED_ARQ'}
            and m['unique_prepared_objects']==709 and m['encoded_bytes']==350760923,'D99_C102_SCOPE')
    require(Path(m['sample_rows']['path']).parent==p.parent and Path(m['reference']['path']).parent==p.parent,
            'D99_C102_INPUT_PATHS')
    return dict(checkpoint=desc,code_scope=code_pin,rows=m['sample_rows'],reference=m['reference'],
                native_ids=ids,case_count=len(ids),potential_D99_oracle_keys=len(ids)*len(plan['sources']),
                oracle_values_already_available=False,row_count=m['selected_report_rows'],
                dimensions=m['selected_state_counts'],available_fields=m['numeric_fields'],D99_fields=fields,
                planned_oracle_local_input_bytes=m['sample_rows']['bytes']+m['reference']['bytes'],
                use='For the 18 predeclared independent cases, reuse frozen {fact,quality,evidence} NDJSON '
                    'and calendar/notices metadata. Preserve ordinal, exact decimal strings, native quality '
                    'and all visible revisions. Full-pool producer still uses existing D96/D92 provider.',
                current_C102_value_reads=0,current_C102_sample_body_reads=0)
