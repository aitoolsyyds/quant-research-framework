"""Download and verify the complete public 2026.10 release. Never executes upstream code."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor,as_completed
from urllib.parse import quote
import requests,hashlib,json,time,datetime,zipfile
ROOT=Path(__file__).resolve().parent
REV='dd1054254c4501776432caa6d7ce5ecd9586f6a9'
CODE='9f053398c4995651d822e90d81526d0644c6f3e5'
HEAD={'User-Agent':'OSAP-personal-research-backup/1.0'}
def get(url):
 r=requests.get(url,headers=HEAD,timeout=90);r.raise_for_status();return r
url=f'https://huggingface.co/api/datasets/OpenSourceAP/CrossSection/tree/{REV}?recursive=true&limit=1000'
items=[]
while url:
 r=get(url);items.extend(r.json());url=r.links.get('next',{}).get('url')
(ROOT/'public_file_inventory.json').write_text(json.dumps(items,indent=2))
files=[x for x in items if x['type']=='file']
def digest(path,git=False):
 h=hashlib.sha1() if git else hashlib.sha256()
 if git:h.update(f'blob {path.stat().st_size}\0'.encode())
 with path.open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()
def download(item):
 rel=item['path'];target=ROOT/'公开数据'/rel;target.parent.mkdir(parents=True,exist_ok=True)
 source=f'https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/{REV}/{quote(rel)}'
 expected=item.get('lfs',{}).get('oid') or item['oid'];git='lfs' not in item
 if not(target.exists() and target.stat().st_size==item['size'] and digest(target,git)==expected):
  part=target.with_name(target.name+'.part')
  for attempt in range(3):
   try:
    offset=part.stat().st_size if part.exists() else 0
    headers=dict(HEAD)
    if offset:headers['Range']=f'bytes={offset}-'
    with requests.get(source,headers=headers,timeout=(30,120),stream=True) as r:
     r.raise_for_status()
     if offset and r.status_code==200:offset=0
     with part.open('ab' if offset else 'wb') as out:
      for b in r.iter_content(4*1024*1024):out.write(b)
    assert part.stat().st_size==item['size'],(rel,part.stat().st_size,item['size'])
    assert digest(part,git)==expected,('checksum',rel)
    part.replace(target);break
   except Exception as e:
    print('RETRY',rel,attempt+1,str(e)[:150],flush=True)
    if attempt==2:raise
    time.sleep(2)
 sha=digest(target)
 print('VERIFIED',rel,item['size'],flush=True)
 return {'path':str(target.relative_to(ROOT)),'bytes':item['size'],'sha256':sha,'source_url':source,'upstream_object_hash':expected,'upstream_hash_type':'git-blob-sha1' if git else 'sha256'}
records=[];errors=[]
with ThreadPoolExecutor(max_workers=4) as pool:
 futs={pool.submit(download,x):x for x in files}
 for fut in as_completed(futs):
  try:records.append(fut.result())
  except Exception as e:errors.append({'path':futs[fut]['path'],'error':repr(e)})
  (ROOT/'download_status.json').write_text(json.dumps({'verified':len(records),'total':len(files),'verified_bytes':sum(x['bytes'] for x in records),'errors':errors},indent=2))
# Public documentation: freeze mutable main README by its own commit.
main=get('https://huggingface.co/api/datasets/OpenSourceAP/CrossSection/revision/main').json()['sha']
extras=[('说明资料/数据集README.md',f'https://huggingface.co/datasets/OpenSourceAP/CrossSection/raw/{main}/README.md'),('公式源码/CrossSection-v2.1.0.zip',f'https://codeload.github.com/OpenSourceAP/CrossSection/zip/{CODE}'),('说明资料/官网数据说明.html','https://www.openassetpricing.com/data/'),('说明资料/官网FAQ.html','https://www.openassetpricing.com/faq/'),('说明资料/因子说明浏览器.html','https://www.openassetpricing.com/SignalDoc-Browser.html'),('说明资料/CC-BY-4.0.txt','https://creativecommons.org/licenses/by/4.0/legalcode.txt')]
for rel,source in extras:
 target=ROOT/rel;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(get(source).content)
 if rel.endswith('.zip'):
  with zipfile.ZipFile(target) as z:assert z.testzip() is None
 records.append({'path':rel,'bytes':target.stat().st_size,'sha256':digest(target),'source_url':source})
manifest={'release':'2026.10','downloaded_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'dataset_commit':REV,'code_version':'v2.1.0','code_commit':CODE,'readme_commit':main,'public_release_expected_files':len(files),'public_release_verified_files':len(records)-len(extras),'public_release_bytes':sum(x['size'] for x in files),'errors':errors,'files':sorted(records,key=lambda x:x['path'])}
(ROOT/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2))
(ROOT/'SHA256SUMS.txt').write_text(''.join(x['sha256']+'  '+x['path']+'\n' for x in manifest['files']))
print('FINAL',json.dumps({k:v for k,v in manifest.items() if k!='files'}),flush=True)
assert not errors,errors
