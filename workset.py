"""Validate the published r5 sidecar against every original path. No extraction or network."""
import collections,gzip,hashlib,json,struct,zipfile
from pathlib import Path
AUDIT_ID='1Z6N7xlmafaCaj5NqsYMeVXBl_ztWqo05'
AUDIT_HASH='bd4315c6a2a20b3c543030247556e8a474eb816fda3f605f54ed6a9fb0d10bf9'
AUDIT_NAME='Globenic-r5-workset-audit.zip'
def check(ok,message):
 if not ok:raise ValueError(message)
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def validate(s):
 audit=s/AUDIT_NAME
 check(sha(audit)==AUDIT_HASH,'audit checksum')
 meta=json.loads((s/'snapshot.json').read_bytes())
 objects={x['path']:x for x in meta['objects'] if x.get('id')}
 with zipfile.ZipFile(audit) as z:
  r=json.loads(z.read('receipt.json'))
  check(r['snapshot']==meta['snapshot'] and r['release_sha256']==sha(s/'Globenic-r5-release.zip'),'wrong workset release')
  check(sha(s/'paths.jsonl.gz')==r['path_inventory_sha256'],'inventory mismatch')
  codes={v:tuple(k.split('|')) for k,v in json.loads(z.read('dictionary.json')).items()}
  mask=gzip.decompress(z.read('sources.u16le.gz'))
  groups=json.loads(z.read('archive-evidence.json'))
  checks=json.loads(z.read('history-final.json'))
  check(not checks['gaps'] and sum(checks['stats'][k] for k in ('join','tar','zip'))==1599,'history coverage')
  for path,(fid,h,n,*_) in groups.items():
   x=objects[path]
   check((fid,h,n)==(x['id'],x['sha256'],x['bytes']),'unbound archive '+path)
  check(len(groups)==543,'archive count')
  check(len(mask)==2*1121955,'mapping length')
 skip=set();counts=collections.Counter();i=0;total=0
 flags={v['path']:v for v in json.loads((s/'review339.json').read_bytes())}
 fingerprint=hashlib.sha256()
 with gzip.open(s/'paths.jsonl.gz','rt') as f:
  for line in f:
   k,p,n,h,*_=json.loads(line)
   if k in ('l','d'):
    counts[k]+=1
    continue
   source,decision=codes[struct.unpack_from('<H',mask,2*i)[0]];i+=1
   check(source in objects or source in ('git','historic-zip','historic-tar','historic-join','withheld'),'missing source '+source)
   h=flags.get(p,{}).get('original',h)
   if decision=='rebuildable':
    check(p.startswith('project/') and '/site-packages/' in p and '/__pycache__/' in p and p.endswith('.pyc') and flags.get(p,{}).get('kind','exact')=='exact','invalid omission')
    skip.add(p)
   else:
    fingerprint.update((p+'\0'+h+'\n').encode());total+=n
   counts[decision]+=1
 check(i==1121955 and len(skip)==42290 and counts['required exact']==1079654 and counts['sanitized or filtered evidence']==10 and counts['withheld fixture']==1 and counts['l']==190400,'workset counts')
 check(total==520177741726 and fingerprint.hexdigest()==r['bytecode']['retained_original_sha256'],'workset fingerprint')
 print('Indexed',i,'paths, exclusions',len(skip),'links',counts['l'],'required exact',counts['required exact'],'sanitized/filtered 10, withheld 1',flush=True)
 return skip
if __name__=='__main__':
 import sys
 validate(Path(sys.argv[1]))
