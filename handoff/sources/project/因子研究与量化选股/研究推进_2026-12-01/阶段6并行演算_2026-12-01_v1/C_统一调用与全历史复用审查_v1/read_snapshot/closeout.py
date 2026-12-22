"""Metadata/readback closeout only; no feature recomputation."""
from pathlib import Path
from collections import Counter
import json,hashlib,datetime
H=Path(__file__).resolve().parent
r=json.loads((H/'registry.json').read_text());rows=json.loads((H/'real_call_outputs.json').read_text());states={}
for sid,rec in r['records'].items():
 rr=[x for x in rows if x['source_id']==sid];states[sid]=dict(execution_state=rec['execution_state'],rows=len(rr),finite=sum(x['raw_value']is not None for x in rr),states=dict(Counter(x['value_status']for x in rr)),groups=sorted({v['group']for v in rec['routes']}))
(H/'exact533_execution_status.json').write_text(json.dumps(states,ensure_ascii=False,indent=2)+'\n')
(H/'remaining_exact_ids.json').write_text(json.dumps([dict(source_id=s,**v)for s,v in states.items()if v['execution_state']!='EXECUTABLE_TESTED'],ensure_ascii=False,indent=2)+'\n')
plan=[]
for name,pred,reuse in [('C81_existing_math',lambda s,rec:any(q['kind']=='C81_metadata'for q in rec['routes']),'C81 v2.1 exact callable/variant + accepted bounded matrices; preserve historical rank pools'),('A_remaining_TA',lambda s,rec:s.startswith('TALIB::'),'A v3/v4/v5/v6/v7 native and explicitly accepted stable lanes; seed/prefix/output components'),('other_accepted_components',lambda s,rec:not s.startswith('TALIB::')and not any(q['kind']=='C81_metadata'for q in rec['routes']),'D balance/OSAP panels, new V18 exact single-quarter selector and sample SD; named A market kernels')]:
 plan.append(dict(batch=name,source_ids=[s for s,rec in r['records'].items()if rec['execution_state']=='METADATA_ONLY'and pred(s,rec)],reuse=reuse))
(H/'next_batches.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n')
execution=json.loads((H/'execution.json').read_text());execution['current_registry_counts']=r['counts'];execution['current_metadata_coverage']='v41';execution['numerical_execution_coverage_at_run']='v40, same 125 source IDs remain accepted under v41';execution['metadata_update_no_feature_recompute']=True;(H/'execution.json').write_text(json.dumps(execution,ensure_ascii=False,indent=2)+'\n')
files=[]
for f in sorted(H.iterdir()):
 if f.is_file()and f.name!='manifest.json':files.append(dict(path=str(f),bytes=f.stat().st_size,sha256=hashlib.sha256(f.read_bytes()).hexdigest()))
for f in sorted((H/'input_manifests').glob('*.json')):files.append(dict(path=str(f),bytes=f.stat().st_size,sha256=hashlib.sha256(f.read_bytes()).hexdigest()))
p=H/'release107_v1/manifest.json';files.append(dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest()))
manifest=dict(status='PARTIAL_UNIFIED_INTERFACE_READY125_NOT_ALL490',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),counts=r['counts'],files=files,stable_release107=str(H/'release107_v1/manifest.json'),source_definition_acceptance_not_changed=True,remaining='365 accepted metadata-only;43 held. See remaining_exact_ids.json and next_batches.json',current_work='next component-group adaptations remain authorized; no effects or raw source scan')
(H/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n');print(manifest['status'],r['counts'])
