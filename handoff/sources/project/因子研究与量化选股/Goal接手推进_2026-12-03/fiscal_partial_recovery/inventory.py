"""Read and hash existing committed buckets; never adopt or write their producer state."""
from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03'
report={};physical=0;files=0
for task in ['fiscal162.201204.201205','fiscal162.201208.201209']:
    out=PIPE/'adapters/runs'/task;months={}
    for month in task.split('.')[1:]:
        commits={};keys=0
        for path in sorted(out.glob('period='+month+'/bucket=*/commit.json')):
            raw=path.read_bytes();c=json.loads(raw);bucket=int(path.parent.name.split('=')[1])
            assert c['bucket']==bucket and c['period']==month and c['origin']=='REAL' and c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED'
            assert sum(c['states'].values())==c['keys'] and bucket not in commits
            for kind,ref in c['files'].items():
                f=Path(ref['path']);assert f==path.parent/(kind+'.parquet') and f.resolve()==f and f.stat().st_size==ref['bytes']
                with f.open('rb') as handle:digest=hashlib.file_digest(handle,'sha256').hexdigest()
                assert digest==ref['sha256'];physical+=ref['bytes'];files+=1
            commits[bucket]=dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest(),keys=c['keys'],canonical_key_sha256=c['key_sha256'])
            keys+=c['keys']
        months[month]=dict(committed=commits,retained_bucket_count=len(commits),retained_keys=keys,missing_buckets=sorted(set(range(64))-set(commits)))
    report[task]=months
result=dict(status='RETAINED_BUCKET_FILE_HASH_INVENTORY_NOT_ADOPTION_OR_NUMERIC_ACCEPTANCE',tasks=report,physical_files_checked=files,physical_bytes_checked=physical,missing_buckets=sum(len(m['missing_buckets']) for t in report.values() for m in t.values()),effects=False,source_outputs_changed=False,next='Use existing fiscal checkpoint calculator and independent checker, with a separately validated old-output adoption bridge; old scopes cannot be treated as new owned checkpoints merely by moving files.')
with (HERE/'INVENTORY.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(dict(files=files,bytes=physical,missing_buckets=result['missing_buckets'],retained={t:{m:(v['retained_bucket_count'],v['retained_keys']) for m,v in d.items()} for t,d in report.items()}),ensure_ascii=False))
