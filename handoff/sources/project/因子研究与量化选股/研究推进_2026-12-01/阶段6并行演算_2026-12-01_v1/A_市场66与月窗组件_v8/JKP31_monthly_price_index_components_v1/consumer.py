"""Registered project input and original per-ID base field-role checks."""
from pathlib import Path
import json,sys,importlib.util
from dataclasses import asdict
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())
def request(sid,version,field,clock,purpose='stage6_numeric_validation'):
    if sid not in {r['source_id']for r in C['source_scope']}:raise ValueError('SOURCE_SCOPE_REJECT')
    if version!=C['version']:raise ValueError('INPUT_PROFILE_VERSION_REJECT')
    if field!='stocks.closeadj':raise ValueError('PRICE_INDEX_BASIS_REJECT')
    if clock!=C['score_at']:raise ValueError('CLOCK_REJECT')
    if purpose!='stage6_numeric_validation':raise ValueError('PURPOSE_REJECT')
    return True

def stage5_guards():
    R=H.parents[3];p=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(p))
    s=importlib.util.spec_from_file_location('JKPmonthlyStage5',p/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);reader=m.Stage5Reader()
    if reader.guard_identity()!=C['stage5_identity']:raise ValueError('STAGE5_IDENTITY_DRIFT')
    out=[]
    for r in C['source_scope']:
        request(r['source_id'],C['version'],C['field'],C['score_at'])
        role='RI' if r['parameters']['kind']=='RET_RI_RATIO' else 'monthly_total_return'
        d=reader.read_for_use(r['source_id'],role,purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=C['stage5_approval'])
        if not d.allowed:raise ValueError((r['source_id'],role,d.code))
        out.append(asdict(d))
    return out
