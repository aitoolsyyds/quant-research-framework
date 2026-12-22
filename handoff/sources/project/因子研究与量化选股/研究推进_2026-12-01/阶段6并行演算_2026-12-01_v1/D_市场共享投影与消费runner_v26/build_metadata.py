"""Bound frozen plan plus strictfooter-only refinement; no payload hash/decode."""
import json,hashlib
from pathlib import Path
from footer_only import inspect
P=Path(__file__).resolve().parent;BASE=P.parent;A=BASE/'A_FAM_Beta数学与投影预算_v18';V=BASE/'A_市场历史共享输入_v16'
def pin(f):f=Path(f);return dict(path=str(f),bytes=f.stat().st_size,sha256=hashlib.sha256(f.read_bytes()).hexdigest())
manifest=json.loads((A/'delivery_manifest.json').read_text())
for x in manifest['files']:assert pin(x['path'])==x
plan=json.loads((A/'projection_footer_plan.json').read_text());state=json.loads((V/'production/state.json').read_text());assert state['complete']and len(state['buckets'])==64
parts=[]
for item in plan['parts']:
 ref=state['buckets'][str(item['bucket'])][item['kind']];assert state['buckets'][str(item['bucket'])]['state']=='COMPLETE';assert ref['sha256']==item['existing_checksum']
 x=inspect(item['path'],item['columns']);assert(x['bytes'],x['mtime_ns'],x['rows'])==(item['bytes'],item['mtime_ns'],item['rows'])
 assert [r['rows']for r in x['row_groups']]==[r['rows']for r in item['row_groups']]
 for r,old in zip(x['row_groups'],item['row_groups']):assert sum(c['compressed_bytes']for c in r['chunks'])==old['compressed_bytes']
 parts.append(dict(x,kind=item['kind'],bucket=item['bucket'],existing_checksum=item['existing_checksum'],columns=item['columns']))
maxrows=max(r['rows']for p in parts for r in p['row_groups']);assert maxrows<=65536
nativeclasses=sum(int(b['quality_counts']['native_classes'])for b in state['buckets'].values());assert nativeclasses==16969
summary={'status':'STRICT_FOOTER_ONLY_PREPARATION_NOT_REAL_GATE_PASS','parts':parts,'source_plan':pin(A/'projection_footer_plan.json'),'max_source_RG_rows':maxrows,'namespace_native_classes':nativeclasses,'monthly_unique_date_bound':nativeclasses*31,'source_footer_bytes':sum(x['source_footer_bytes_read']for x in parts),'source_column_page_bytes':0,'source_payload_hashes':0,'rows':{k:sum(x['rows']for x in parts if x['kind']==k)for k in ['monthly','daily']},'RGs':{k:sum(len(x['row_groups'])for x in parts if x['kind']==k)for k in ['monthly','daily']}}
(P/'strict_footer_plan.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
inputs=[pin(A/n)for n in ['delivery_manifest.json','contract.json','math_kernel.py','shared_projection_request.json','projection_footer_plan.json']]+[pin(V/n)for n in ['production/state.json','delivery_manifest.json','contract.json','input_kernel.py']]+[pin(BASE/'A_完整总体与市场余项_v9/source_qcut.py')]
(P/'input_bindings.json').write_text(json.dumps({'status':'PINNED_SMALL_CODE_METADATA_ONLY','files':inputs,'data_checksums_reused_not_rehashed':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in summary.items()if k not in ['parts']},ensure_ascii=False))
