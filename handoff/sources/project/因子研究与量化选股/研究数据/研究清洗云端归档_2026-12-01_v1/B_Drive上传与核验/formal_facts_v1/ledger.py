from pathlib import Path
import json,hashlib,sys,os
from datetime import datetime,timezone
H=Path(__file__).resolve().parent
STATE=H/'state.json'
def now():return datetime.now(timezone.utc).isoformat()
def read(p):return json.loads(Path(p).read_text())
def put(p,x):
 p=Path(p);tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');os.replace(tmp,p)
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 op=sys.argv[1]
 if op=='init':
  if STATE.exists():raise RuntimeError('existing upload state: resume explicitly,notreinitialize')
  A=H.parents[3]/'中控/新中控接手_2026-12-01/事实包批次上传放行_v1.json'
  approval=read(A);assert approval['upload_approved'] is True and approval['package_count']==29
  assert read(H.parent/'batch_descriptions_001/restore_validation.json')['status']=='PASS_FORMAL_FIRST_PACKAGE_CLOUD_BYTE_RESTORE_AND_PARQUET_READ'
  rows=[]
  for pkg in approval['packages']:
   p=Path(pkg['path']);side=p.with_suffix('.json');receipt=read(side)
   assert p.stat().st_size==pkg['bytes'] and p.stat().st_size<=512*1024**2
   assert receipt['package_id']==pkg['package_id'] and receipt['sha256']==pkg['sha256'] and receipt['bytes']==pkg['bytes']
   for source,sha in [(p,pkg['sha256']),(side,digest(side))]:
    rows.append(dict(package_id=pkg['package_id'],name=source.name,local_path=str(source),size=source.stat().st_size,mtime_ns=source.stat().st_mtime_ns,local_sha256=sha,local_hash_evidence='rootaccepted package hash inherited; sidecar directlyhashed',parent_id='1CHxbXD3GWHrGb0NsH16Lb5EvqSRSpHWW',state='READY',file_id=None))
  known=read(H.parent/'batch_descriptions_001/cloud_metadata_readback.json')
  for wrapped in known:
   meta=wrapped['value']['structuredContent']
   row=next(x for x in rows if x['name']==meta['title']);assert row['size']==int(meta['size']);row.update(state='FULL_BYTE_ROUNDTRIP_VERIFIED',file_id=meta['id'],cloud_metadata=meta)
  state=dict(status='RUNNING_ACCEPTED_FACTS_ONLY',approval_path=str(A),approval_sha256=digest(A),account='contact.invalid',items=rows,created_at_utc=now(),formal_package_count=29,formal_package_tar_bytes=approval['bytes'],scope='only29facts tar+json; no quality/contracts/database')
  put(STATE,state);print(json.dumps(dict(ready=sum(x['state']=='READY' for x in rows),already_verified=2)))
 elif op=='next':
  s=read(STATE);print(json.dumps(next((x for x in s['items'] if x['state']=='READY'),None),ensure_ascii=False))
 elif op=='start':
  s=read(STATE);r=next(x for x in s['items'] if x['name']==sys.argv[2]);p=Path(r['local_path']);assert r['state']=='READY'
  assert (p.stat().st_size,p.stat().st_mtime_ns)==(r['size'],r['mtime_ns'])
  r.update(state='UPLOAD_INFLIGHT',attempt_at_utc=now());put(STATE,s);print('intent saved')
 elif op=='uploaded':
  s=read(STATE);r=next(x for x in s['items'] if x['name']==sys.argv[2]);raw=read(sys.argv[3]);meta=raw.get('structuredContent',{})
  if raw.get('isError') or not meta.get('id'):
   r.update(state='UNCERTAIN_EFFECT_CLOUD_LOOKUP_REQUIRED',error_receipt=sys.argv[3])
  else:r.update(state='UPLOAD_RESPONSE_RECEIVED',file_id=meta['id'],upload_receipt=sys.argv[3])
  put(STATE,s);print(r['state'])
 elif op=='verified':
  s=read(STATE);r=next(x for x in s['items'] if x['name']==sys.argv[2]);raw=read(sys.argv[3]);m=raw['structuredContent']
  assert not raw.get('isError') and m['id']==r['file_id'] and m['title']==r['name'] and int(m['size'])==r['size'] and m['parent_ids']==[r['parent_id']]
  assert not any(p.get('type') in ['anyone','domain'] for p in m.get('permissions',[]))
  r.update(state='METADATA_VERIFIED',cloud_metadata=m,metadata_receipt=sys.argv[3],provider_checksum=m.get('md5Checksum') or m.get('sha256Checksum'),checksum_scope='providernotexposed; not fullcloudSHA proof',verified_at_utc=now())
  s['verified_files']=sum(x['state'] in ['METADATA_VERIFIED','FULL_BYTE_ROUNDTRIP_VERIFIED'] for x in s['items']);s['status']='ALL_FACTS_FILES_UPLOADED_METADATA_VERIFIED' if s['verified_files']==58 else 'RUNNING_ACCEPTED_FACTS_ONLY'
  put(STATE,s);print(json.dumps(dict(file=r['name'],state=r['state'],verified=s['verified_files'],total=58)))
 else:raise ValueError(op)
if __name__=='__main__':main()
