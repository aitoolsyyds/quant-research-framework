from pathlib import Path
import json,hashlib,os,sys
from datetime import datetime,timezone
H=Path(__file__).resolve().parent
STATE=H/'state.json'
def read(p):return json.loads(Path(p).read_text())
def put(p,x):
 p=Path(p);t=p.with_suffix('.tmp');t.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');os.replace(t,p)
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def init():
 assert not STATE.exists()
 ap=H.parents[3]/'中控/新中控接手_2026-12-01/全313传输对象条件上传放行_v1.json'
 a=read(ap);mf=Path(a['manifest_path']);assert sha(mf)==a['manifest_sha256']
 assert read(H/'trial_result.json')['condition_for_all313_upload_satisfied']
 old={x['name']:x for x in read(H.parent/'formal_small85_v2/state.json')['items']}
 cloud=read(H/'cloud_pre_queue.json')['structuredContent']['files']
 assert len(cloud)<100
 names={x['title']:x for x in cloud};assert len(names)==len(cloud)
 rows=[]
 for x in a['objects']:
  p=Path(x['object_path']);r=dict(x,name=x['object_name'],local_path=str(p),size=x['bytes'],local_sha256=x['sha256'])
  rows.append(r)
 for pkg in read(mf)['packages']:
  p=Path(pkg['original_receipt_path']);assert sha(p)==pkg['original_receipt_sha256']
  rows.append(dict(name=p.name,local_path=str(p),size=p.stat().st_size,local_sha256=sha(p),package_id=pkg['package_id'],transport_kind='ORIGINAL_PACKAGE_JSON_RECEIPT'))
 for r in rows:
  p=Path(r['local_path']);assert p.stat().st_size==r['size']<=83886080
  r.update(mtime_ns=p.stat().st_mtime_ns,parent_id=a['parent_id'],state='READY',file_id=None)
  if r['name'] in old:
   o=old[r['name']];assert o['local_sha256']==r['local_sha256'] and o['size']==r['size']
   r.update(state='METADATA_VERIFIED',file_id=o['file_id'],cloud_metadata=o['cloud_metadata'],reused_from='formal_small85_v2')
  elif r['name']=='daily__facts__001.tar.part0001':
   m=read(H/'trial_metadata.json')['structuredContent'];r.update(state='METADATA_VERIFIED',file_id=m['id'],cloud_metadata=m,reused_from='native80MiBtrial')
  if r['name'] in names:assert r['file_id']==names[r['name']]['id'] and int(names[r['name']]['size'])==r['size'],'unknown existing name: hold'
 assert len(rows)==398 and len({r['name'] for r in rows})==398
 put(STATE,dict(status='RUNNING_APPROVED398_OBJECTS',approval_path=str(ap),approval_sha256=sha(ap),manifest_sha256=sha(mf),items=rows,cloud_fullbyte_sha_verified=False))
 print(json.dumps(dict(total=len(rows),ready=sum(r['state']=='READY' for r in rows),reused=sum(r['state']!='READY' for r in rows))))
def main():
 op=sys.argv[1]
 if op=='init':return init()
 if op=='claim':
  if (H/'drain_for_four_workers').exists():
   print('null');return
  s=read(STATE)
  pending=H/'pending_control107.json'
  if pending.exists():
   names={r['name'] for r in s['items']}
   s['items']=[r for r in read(pending) if r['name'] not in names]+s['items']
  priority={'shared__contracts_runtime__001.tar.part0001':0,'shared__contracts_runtime__001.tar.part0002':1,'shared__contracts_runtime__001.json':2}
  r=next(iter(sorted((r for r in s['items'] if r['state']=='READY'),key=lambda r:priority.get(r['name'],3))),None)
  if r:
   p=Path(r['local_path']);assert (p.stat().st_size,p.stat().st_mtime_ns)==(r['size'],r['mtime_ns'])
   r['state']='UPLOAD_INFLIGHT';r['attempt_at_utc']=datetime.now(timezone.utc).isoformat();put(STATE,s)
  print(json.dumps(r,ensure_ascii=False));return
 s=read(STATE);r=next(r for r in s['items'] if r['name']==sys.argv[2]);raw=read(sys.argv[3]);m=raw.get('structuredContent',{})
 if op=='uploaded':
  r.update(state='UPLOAD_RESPONSE_RECEIVED' if not raw.get('isError') and m.get('id') else 'UNCERTAIN_EFFECT_CLOUD_LOOKUP_REQUIRED',file_id=m.get('id'),upload_receipt=sys.argv[3])
 elif op=='verified':
  assert not raw.get('isError') and m['id']==r['file_id'] and m['title']==r['name'] and int(m['size'])==r['size'] and m['parent_ids']==[r['parent_id']]
  assert not any(p.get('type') in ['anyone','domain'] for p in m.get('permissions',[]))
  r.update(state='METADATA_VERIFIED',cloud_metadata=m,metadata_receipt=sys.argv[3],provider_checksum=None,cloud_fullbyte_sha_verified=False)
 else:raise ValueError(op)
 s['verified_files']=sum(x['state']=='METADATA_VERIFIED' for x in s['items'])
 s['status']='ALL398_METADATA_VERIFIED' if s['verified_files']==len(s['items']) else 'RUNNING_APPROVED398_OBJECTS'
 put(STATE,s);print(json.dumps(dict(name=r['name'],state=r['state'],verified=s['verified_files'],total=len(s['items']))))
if __name__=='__main__':main()

