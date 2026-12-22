"""One closed project-purpose contract; original-source holds are not overridden."""
from pathlib import Path
import json,hashlib,importlib.util,sys,math
from datetime import datetime
from dataclasses import asdict
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
C=json.loads((H/'contract.json').read_text())
UNITS='G2_SPLIT_ADJUSTED_OHLCV_FIXED_SNAPSHOT_v1'

def request(version,fields,units,clock,purpose='stage6_numeric_validation'):
    versions={v['name'] for v in C['projects'].values()}
    expected=['volume'] if version==C['projects']['VolumeTrend']['name'] else ['high','low','close','volume']
    if version not in versions:raise ValueError('UNREGISTERED_PROJECT_VERSION')
    if fields!=expected:raise ValueError('FIELD_ROLE_REJECT')
    if units!=UNITS:raise ValueError('UNIT_REJECT')
    if clock!=C['score_at']:raise ValueError('CLOCK_REJECT')
    if purpose!='stage6_numeric_validation':raise ValueError('PURPOSE_REJECT')
    return True

def stage5():
    R=H.parents[3]
    entry=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
    sys.path.insert(0,str(entry));spec=importlib.util.spec_from_file_location('local_component_s5',entry/'reader.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
    rd=m.Stage5Reader();ident=rd.guard_identity()
    ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':'ea8374f88fc918db0b8a2ed8e484c10b118e783f01d66fbfd597cbe9a273ce84'}
    out=[]
    for sid,roles in [('OSAP:2026.10:VolumeTrend',{'vol':'volume'}),('JKP153:bidaskhl_21d',{'high':'high','low':'low','close':'close'}),('JKP-EXT251:rvolhl_21d',{'high':'high','low':'low','close':'close'})]:
        for role,field in roles.items():
            v=rd.read_for_use(sid,role,purpose='stage6_numeric_validation',**ident,binding={'fields':['stocks.'+field]},stage5_approval=ap)
            if not v.allowed:raise ValueError((sid,role,v.code))
            out.append(asdict(v))
    return out

def check_row(r,fields):
    if r['native_security_id'] not in C['fixed_IDs']:return 'UNREGISTERED_ID'
    if not r['source_observation_present']:return 'GRID_NO_SOURCE_OBSERVATION'
    t=r['assumed_available_at'];score=datetime.fromisoformat(C['score_at'])
    if t is None or t.tzinfo is None or t>score:return 'ASSUMED_TIME_UNAVAILABLE'
    if r['published_at'] is not None or r['available_at'] is not None:return 'ACTUAL_TIME_CLAIM_NOT_REGISTERED'
    if r['parquet_physical_ordinal'] is None:return 'MISSING_SOURCE_POINTER'
    for f in fields:
        v=r[f]
        if v is None or not math.isfinite(v):return 'UNKNOWN_OR_NONFINITE_'+f
        if v<0 or f!='volume' and v==0:return 'INVALID_'+f
        if r['field_issue_mask'] is None or int(r['field_issue_mask'])&C['field_masks'][f]:return 'PURPOSE_QUALITY_'+f
    return 'VALID'
