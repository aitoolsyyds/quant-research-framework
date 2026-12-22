from pathlib import Path
import json
import api
H=api.H
refs={}
def add(p):
 p=Path(p);ref=api.pin(p);refs[ref['path']]=ref
idx=api.index();old=api.doc(api.V2/'RELEASE.json')
for ref in old['pins']:
 api.checked(ref);refs[ref['path']]=ref
for p in [api.V2/'RELEASE.json',api.V1/'RELEASE.json',api.G/'technical_recursive77_v2_failure_audit_v1/RELEASE.json']:add(p)
for row in idx['scopes']:api.checked(row['source_scope_plan']);refs[row['source_scope_plan']['path']]=row['source_scope_plan']
rec=api.inspection()
for group in rec['groups']:
 for key in ['ready','spool']:api.checked(group[key]);refs[group[key]['path']]=group[key]
for key in ['old_compute_exit','old_compute_launch','source_release','source_selection','plan']:
 api.checked(rec[key]);refs[rec[key]['path']]=rec[key]
for p in H.rglob('*'):
 if p.is_file()and'__pycache__'not in p.parts and p.name not in ['RELEASE.json']and p.suffix in ['.py','.json','.md']:add(p)
(H/'RELEASE.json').write_text(json.dumps(dict(status='FROZEN_CODE_METADATA_ONLY_WAIT_ROOT_ADOPTION_NO_PRODUCTION',pins=list(refs.values()),formal_credit=0,math_changed=False,scope_count=62,days=247,keys=26429),indent=2)+'\n')
print(api.pin(H/'RELEASE.json'))
