"""Offline r5 path-to-object audit. Reads only the bound catalog, never restores content."""
from pathlib import Path
import collections,gzip,hashlib,json,struct,zipfile,subprocess,sys
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def rows(s,identity=None):
 if not __debug__:raise RuntimeError('run without -O')
 repo=Path(__file__).resolve().parent
 assert sha(s/'Globenic-r5-release.zip')=='7fe37cf21a507e9fb555dce9fcfd38aab5276b306335d7b326aa64d6a220c592'
 assert sha(s/'Globenic-r5-workset-audit.zip')=='bd4315c6a2a20b3c543030247556e8a474eb816fda3f605f54ed6a9fb0d10bf9'
 with zipfile.ZipFile(s/'Globenic-r5-release.zip') as z:meta=json.loads(z.read('snapshot.json'))
 assert sha(s/'Globenic-control.zip')==meta['index_container']['sha256']
 for p in ('paths.jsonl.gz','review339.json'):
  assert sha(s/p)==next(x['sha256'] for x in meta['objects'] if x['path']==p)
 objects={x['path']:x for x in meta['objects'] if x.get('id')}
 with zipfile.ZipFile(s/'Globenic-r5-workset-audit.zip') as z:
  codes={v:k.split('|') for k,v in json.loads(z.read('dictionary.json')).items()}
  entries=iter(struct.iter_unpack('<H',gzip.decompress(z.read('sources.u16le.gz'))))
 git={}
 for l in (repo/'handoff/docs/source-index.tsv').read_text().splitlines()[1:]:
  p,_,_,_,h,*_=l.split('\t');git.setdefault(h,'handoff/'+p)
 flags={x['path']:x for x in json.loads((s/'review339.json').read_bytes())}
 history={}
 if identity:
  historic=s/'base/historic18.age'
  assert sha(historic)==objects['base/historic18.age']['sha256']
  plan=json.loads(subprocess.check_output(['age','-d','-i',identity,historic]))
  byname={x['original_path']:x['id'] for x in objects.values() if 'original_path' in x}
  for r,v in sorted(plan,key=lambda pair:pair[1][0]=='tar'):
   typ=v[0]
   assert typ in ('join','tar','zip')
   ids=[byname[x] for x in v[1]] if typ=='join' else [byname[v[1]]] if typ=='zip' else history[v[1]][1]
   history[r[3]]=('historic-'+typ,ids)
  assert len(history)==1599 and set(byname.values())=={i for _,ids in history.values() for i in ids}
 with gzip.open(s/'paths.jsonl.gz','rt') as f:
  for line in f:
   k,p,n,h,*_=json.loads(line)
   if k=='d':continue
   if k=='l':
    yield [p,'link',0,h,'index',meta['index_container']['id']];continue
   src,decision=codes[next(entries)[0]]
   x=flags.get(p,{})
   original=x.get('original',h);stored=x.get('stored',h)
   if src=='git':ref=git[stored]
   elif src=='withheld':ref=None
   elif src.startswith('historic-'):
    ref=[objects['base/historic18.age']['id'],stored]
    if identity:
     typ,ids=history[stored];assert typ==src
     ref.append(ids)
   else:ref=objects[src]['id']
   yield [p,decision,n,original,src,ref,stored,x.get('stored_bytes',n)]
 assert next(entries,None) is None
if __name__=='__main__':
 import argparse
 cli=argparse.ArgumentParser(description=__doc__);cli.add_argument('snapshot',type=Path)
 cli.add_argument('--path');cli.add_argument('--identity',type=Path,help='optional protected local age identity for historical source IDs')
 a=cli.parse_args();digest=hashlib.sha256();counts=collections.Counter();found=False
 for row in rows(a.snapshot,a.identity):
  counts[row[1]]+=1
  if row[0]==a.path:print(json.dumps(row,ensure_ascii=False));found=True
  digest.update((json.dumps(row,ensure_ascii=False,separators=(',',':'))+'\n').encode())
 print(json.dumps(dict(counts=counts,sha256=digest.hexdigest(),expanded=bool(a.identity))))
 if a.path and not found:raise SystemExit('path not indexed')
