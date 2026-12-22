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
  A=H.parents[3]/'中控/新中控接手_2026-12-01/全85包小包上传放行_v2.json'
  approval=read(A);assert approval['status']=='RELEASE_EXISTING_85_PLAN_SMALL_PACKAGES_ONLY' and approval['limit_bytes']==83886080
  previous=read(H.parent/'formal_facts_v1/state.json')
  known={r['name']:r for r in previous['items'] if r['state'] in ['METADATA_VERIFIED','FULL_BYTE_ROUNDTRIP_VERIFIED']}
  rows=[]
  for pkg in approval['approved_packages']:
   p=Path(pkg['path']);side=p.with_suffix('.json');receipt=read(side)
   assert p.stat().st_size==pkg['bytes'] and p.stat().st_size<=approval['limit_bytes']
   assert receipt['package_id']==pkg['package_id'] and receipt['sha256']==pkg['sha256'] and receipt['bytes']==pkg['bytes']
   for source,sha in [(p,pkg['sha256']),(side,digest(side))]:
    r=dict(package_id=pkg['package_id'],name=source.name,local_path=str(source),size=source.stat().st_size,mtime_ns=source.stat().st_mtime_ns,local_sha256=sha,local_hash_evidence='rootaccepted tarhash inherited;sidecar directlyhashed',parent_id=approval['cloud_parent_id'],state='READY',file_id=None)
    if r['name'] in known:
     old=known[r['name']];assert old['local_sha256']==r['local_sha256'] and old['size']==r['size'],'existingname contentconflict'
     r.update(state=old['state'],file_id=old['file_id'],cloud_metadata=old['cloud_metadata'],reused_from='formal_facts_v1/state.json')
    rows.append(r)
  state=dict(status='RUNNING_V2_SMALL_APPROVED_PACKAGES_ONLY',approval_path=str(A),approval_sha256=digest(A),account='contact.invalid',items=rows,created_at_utc=now(),formal_package_count=len(approval['approved_packages']),held_transport_packages=approval['held_for_transport_splitting'],scope='v2 exact <=80MiB tar+json, existingfiles reused; excludesnewDruntime')
  put(STATE,state);print(json.dumps(dict(ready=sum(x['state']=='READY' for x in rows),already_verified=sum(x['state']!='READY' for x in rows))))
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
  p=Path(r['local_path'])
  if (p.stat().st_size,p.stat().st_mtime_ns)!=(r['size'],r['mtime_ns']):r.update(state='LOCAL_STAT_DRIFT_AFTER_UPLOAD_HOLD')
  put(STATE,s);print(r['state'])
 elif op=='verified':
  s=read(STATE);r=next(x for x in s['items'] if x['name']==sys.argv[2]);raw=read(sys.argv[3]);m=raw['structuredContent']
  assert not raw.get('isError') and m['id']==r['file_id'] and m['title']==r['name'] and int(m['size'])==r['size'] and m['parent_ids']==[r['parent_id']]
  assert not any(p.get('type') in ['anyone','domain'] for p in m.get('permissions',[]))
  r.update(state='METADATA_VERIFIED',cloud_metadata=m,metadata_receipt=sys.argv[3],provider_checksum=m.get('md5Checksum') or m.get('sha256Checksum'),checksum_scope='providernotexposed; not fullcloudSHA proof',verified_at_utc=now())
  s['verified_files']=sum(x['state'] in ['METADATA_VERIFIED','FULL_BYTE_ROUNDTRIP_VERIFIED'] for x in s['items']);s['status']='ALL_FACTS_FILES_UPLOADED_METADATA_VERIFIED' if s['verified_files']==len(s['items']) else 'RUNNING_ACCEPTED_FACTS_ONLY'
  put(STATE,s);print(json.dumps(dict(file=r['name'],state=r['state'],verified=s['verified_files'],total=len(s['items']))))
 else:raise ValueError(op)
if __name__=='__main__':main()
