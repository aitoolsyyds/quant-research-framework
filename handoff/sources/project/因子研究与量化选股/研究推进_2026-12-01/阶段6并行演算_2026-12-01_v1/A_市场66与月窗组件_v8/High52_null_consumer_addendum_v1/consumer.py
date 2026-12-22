"""Scoped High52 boundary addendum; does not edit or rerun frozen real cases."""
import hashlib
import importlib.util
import json
import math
import sys
from datetime import datetime
from pathlib import Path
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent.parent

def parent_config_and_guard():
    ready=json.loads((H/'High52_READY.json').read_text())
    for name,pin in ready['core_files'].items():
        p=H/name
        if p.stat().st_size!=pin['bytes'] or hashlib.sha256(p.read_bytes()).hexdigest()!=pin['sha256']:
            raise ValueError('PARENT_CORE_DRIFT')
    cfg=json.loads((H/'High52_contract.json').read_text())
    root=H.parents[2]
    entry=root/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
    sys.path.insert(0,str(entry))
    spec=importlib.util.spec_from_file_location('h52_null_stage5',entry/'reader.py')
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    reader=mod.Stage5Reader()
    if reader.guard_identity()!=cfg['stage5_identity']:raise ValueError('STAGE5_IDENTITY')
    decision=reader.read_for_use(cfg['source_id'],cfg['source_role'],purpose='stage6_numeric_validation',
        **cfg['stage5_identity'],stage5_approval=cfg['stage5_approval'],binding=cfg['registered_binding'])
    if not decision.allowed:raise ValueError(decision.code)
    return cfg,decision

def consume(rows,target_month,*,registered_null_evidence=None,fixture_only=False):
    # Call the actual scoped Stage5 guard before examining values or changing masks.
    cfg,decision=parent_config_and_guard()
    accepted={}
    if registered_null_evidence is not None:
        pin=json.loads((Path(__file__).parent/'contract.json').read_text())['fixture_null_evidence']
        p=Path(registered_null_evidence)
        if not fixture_only or p.resolve()!=Path(pin['path']).resolve() or hashlib.sha256(p.read_bytes()).hexdigest()!=pin['sha256']:
            raise ValueError('UNREGISTERED_NULL_EVIDENCE')
        evidence=json.loads(p.read_text())
        if evidence['scope']!='ARTIFICIAL_ONLY_NOT_REAL_SOURCE_PROOF':raise ValueError('NULL_PROOF_SCOPE')
        accepted={r['parquet_physical_ordinal']:r for r in evidence['rows']}
    score=datetime.fromisoformat(cfg['score_at']);records=[];bad=[];skipped=[]
    for row in rows:
        if row['source_observation_present'] is not True:
            continue # Grid absence does not manufacture an observed source NULL.
        d=str(row['session_date'])[:10];ordinal=row.get('parquet_physical_ordinal');p=row['close']
        clock=row.get('assumed_available_at');mask=row.get('field_issue_mask');reason=None
        if ordinal is None:reason='MISSING_SOURCE_POINTER'
        elif mask is None:reason='UNKNOWN_QUALITY'
        elif row.get('published_at') is not None or row.get('available_at') is not None:reason='UNEXPECTED_ACTUAL_TIME_CLAIM'
        elif clock is None or clock.tzinfo is None or clock>score:reason='ASSUMED_TIME_UNAVAILABLE'
        elif p is None:
            proof=accepted.get(ordinal)
            if not proof or proof['date']!=d or proof['field']!='close' or proof['value_kind']!='SOURCE_NULL':
                reason='UNKNOWN_NULL_SOURCE_CAUSE'
            elif not fixture_only or row.get('fixture_namespace')!='HIGH52_NULL_BOUNDARY':reason='REAL_NULL_PROOF_NOT_REGISTERED'
            elif int(mask)&(cfg['quality_mask'] & ~8):reason='OTHER_CLOSE_PURPOSE_QUALITY'
            else:skipped.append(ordinal) # Only bit3 may represent the proved source NULL.
        elif not math.isfinite(p) or p<=0:reason='INVALID_P'
        elif int(mask)&cfg['quality_mask']:reason='P_PURPOSE_MASK'
        if reason:bad.append({'date':d,'ordinal':ordinal,'reason':reason})
        records.append({'date':d,'P':p,'source_ordinal':ordinal})
    if bad:return {'status':'INPUT_PURPOSE_HOLD','raw':None,'bad':bad,'stage5_guard':decision.code,'known_null_skipped':skipped}
    spec=importlib.util.spec_from_file_location('h52_frozen_math',H/'high52.py')
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    answer=mod.calculate(records,target_month)
    return {**answer,'stage5_guard':decision.code,'known_null_skipped':skipped,'bad':[]}
