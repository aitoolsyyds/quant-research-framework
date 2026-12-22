from pathlib import Path
import json,gzip,hashlib,collections
HERE=Path(__file__).resolve().parent;root=json.loads((HERE/'FULL_ROOT_ACCEPTANCE.json').read_bytes());versions={};count=0;refs=[]
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
for month in root['records']:
 payload,= [r for r in month['payloads'] if '/compute/' in r['path'] and (r['path'].endswith('.rows.json.gz') or r['path'].endswith('.rows.json') or r['path'].endswith('/rows.typed.json'))]
 p=Path(payload['path']);assert pin(p)==payload;b=p.read_bytes();rows=json.loads(gzip.decompress(b) if p.suffix=='.gz' else b)['rows'];assert len(rows)==month['keys'];refs.append(payload)
 for row in rows:
  fields={k:row[k] for k in ['source_version','base_project_version','context_version','project_version']};assert fields['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5';assert fields['project_version']==fields['base_project_version']+'+'+fields['context_version'];sid=row['source_id'];assert sid in root['states'];assert versions.setdefault(sid,fields)==fields;count+=1
assert count==979354 and len(versions)==2
report=dict(status='FULL979354_HISTORY2_ROWS_SOURCE_AND_PROJECT_VERSIONS_UNCHANGED',keys=count,versions=versions,payloads=refs,full_readback=pin(HERE/'FULL_ROOT_ACCEPTANCE.json'),numerical_recomputation=False,effects=False)
(HERE/'SOURCE_VERSION_READBACK.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(keys=count,versions=versions),ensure_ascii=False))
