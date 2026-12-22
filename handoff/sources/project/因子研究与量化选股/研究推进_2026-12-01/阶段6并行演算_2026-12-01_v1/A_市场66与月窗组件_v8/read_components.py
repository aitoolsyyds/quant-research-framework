"""Read-only numerical result projection. Source ID alone never chooses a data version."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent

def _read(pin):
    p=Path(pin['path']);raw=p.read_bytes()
    if len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']:raise ValueError('RESULT_BINDING_DRIFT')
    return json.loads(raw)

def read_components(source_id,*,project_version,input_basis,purpose='stage6_numeric_validation',review_pending=False):
    if purpose not in ['stage6_numeric_validation','stage6_independent_numeric_review']:
        raise ValueError('EFFECTS_AND_OTHER_PURPOSES_NOT_OPEN')
    if type(review_pending)is not bool:raise ValueError('EXPLICIT_REVIEW_FLAG')
    if review_pending and purpose!='stage6_independent_numeric_review':raise ValueError('PENDING_ONLY_FOR_EXPLICIT_REVIEW')
    release=json.loads((H/'component_reader_release_v1.json').read_text())
    if release['version']!='market66-component-reader-release.1':raise ValueError('WRONG_RELEASE')
    catalog=_read(release['catalog'])
    entries=[e for e in catalog['entries']if(e['source_id'],e['project_version'],e['input_basis'])==(source_id,project_version,input_basis)]
    if not entries:raise ValueError('SOURCE_VERSION_INPUT_BASIS_NOT_REGISTERED')
    out=[]
    for e in entries:
        receipt=e['controller_receipt']
        if receipt is None:
            if not review_pending:raise ValueError('CONTROLLER_CASE_ACCEPTANCE_PENDING')
        else:_read(receipt)
        rows=[r for r in _read(e['result_file'])if r['source_id']==source_id]
        if len(rows)!=e['records']:raise ValueError('RESULT_RECORD_COUNT')
        for r in rows:
            actual=r.get('input_project_version')or r.get('project_version')or r.get('execution_version')
            if actual!=project_version:raise ValueError('RESULT_PROJECT_VERSION_DRIFT')
            out.append({'source_id':source_id,'project_version':project_version,'input_basis':input_basis,'case':r,'controller_receipt':receipt,'pending_review':receipt is None,'full_author_source_family_accepted':False,'effects_open':False})
    return out
