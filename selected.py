"""Read only required ZIP ranges in the five mixed r5 archives."""
from pathlib import Path
import hashlib,zipfile,struct,subprocess,json,zlib,gzip,collections,concurrent.futures
MIXED={'extra/code%d.zip'%n for n in range(1,5)}|{'extra/reviewed339.zip'}
def require(ok,why):
 if not ok:raise ValueError(why)
def plan(s):
 with zipfile.ZipFile(s/'Globenic-r5-workset-audit.zip') as z:
  d={v:k.split('|') for k,v in json.loads(z.read('dictionary.json')).items()}
  entries=iter(struct.iter_unpack('<H',gzip.decompress(z.read('sources.u16le.gz'))))
 flags={x['path']:x['stored'] for x in json.loads((s/'review339.json').read_bytes())}
 wanted=collections.defaultdict(set);skip=set()
 with gzip.open(s/'paths.jsonl.gz','rt') as f:
  for line in f:
   k,p,n,h,*_=json.loads(line)
   if k in ('l','d'):continue
   src,action=d[next(entries)[0]]
   if src in MIXED:
    if action=='rebuildable':skip.add(flags.get(p,h))
    else:wanted[src].add(flags.get(p,h))
 require(set(wanted)==MIXED and len(skip)==42290 and skip.isdisjoint(set.union(*wanted.values())),'mixed member conflict')
 return wanted
def partial(s,n):
 f=s/(n+'.selected')
 require(f.resolve()==f and not f.is_symlink(),'unsafe sparse file')
 return f
def checked(z,i):
 with z.open(i) as f:require(hashlib.file_digest(f,'sha256').hexdigest()==i.filename,'selected member digest')
def prepare(s,x,folder,rc,remote,wanted,probe=False):
 n=x['path'];size=x['bytes']
 base=[*rc,'--drive-root-folder-id',folder,'--retries','3','--low-level-retries','5']
 def run(*cmd):return subprocess.check_output([*base,*map(str,cmd)],stdin=subprocess.DEVNULL)
 def check():
  m=json.loads(run('lsjson',remote+n,'--stat','--hash','--hash-type','sha256'))
  require((m['ID'],m['Size'],m['Hashes']['sha256'])==(x['id'],size,x['sha256']),'Drive version changed '+n)
 check()
 def read(lo,hi):
  require(0<=lo<hi<=size,'invalid range')
  b=run('cat',remote+n,'--offset',lo,'--count',hi-lo)
  require(len(b)==hi-lo,'short Drive range')
  return b
 p=partial(s,n);p.parent.mkdir(exist_ok=True)
 if not p.exists():
  tail=read(size-22,size)
  require(tail[:4]==b'PK\x05\x06' and tail[-2:]==b'\0\0','unexpected central directory')
  start=struct.unpack_from('<I',tail,16)[0]
  require(0<size-start<40000000,'central directory size')
  data=read(start,size)
  import tempfile
  with tempfile.NamedTemporaryFile(dir=p.parent,delete=False) as out:
   out.seek(start);out.write(data)
  Path(out.name).replace(p)
 with zipfile.ZipFile(p) as z:
  infos=z.infolist();groups=[];seen=set();active=False
  for j,i in enumerate(infos):
   if i.filename not in wanted:active=False;continue
   if not active:groups.append([i.header_offset,None,[]])
   active=True;groups[-1][1]=infos[j+1].header_offset if j+1<len(infos) else z.start_dir
   groups[-1][2].append(i);seen.add(i.filename)
  require(seen==wanted and sum(len(g[2]) for g in groups)==len(wanted),'member binding '+n)
 print(n,'ranges',len(groups),'members',len(seen),'selected bytes',sum(b-a for a,b,_ in groups),'omitted',len(infos)-len(seen),flush=True)
 def fetch(g):
  a,b,rows=g
  def verify():
   with p.open('rb') as fp:
    for i in rows:
     fp.seek(i.header_offset);head=fp.read(30)
     require(head[:4]==b'PK\x03\x04' and i.compress_type==8,'ZIP header')
     fp.seek(sum(struct.unpack_from('<HH',head,26)),1)
     require(hashlib.sha256(zlib.decompress(fp.read(i.compress_size),-15)).hexdigest()==i.filename,'ZIP digest')
  try:verify();return
  except (ValueError,OSError,struct.error,zlib.error):pass
  with p.open('r+b') as fp:fp.seek(a);fp.write(read(a,b))
  verify()
 if probe:
  sample=min(groups,key=lambda g:g[1]-g[0])
  fetch(sample)
  with zipfile.ZipFile(p) as z:
   for i in sample[2]:checked(z,i)
 else:
  with concurrent.futures.ThreadPoolExecutor(3) as pool:
   for start in range(0,len(groups),12):
    block=groups[start:start+12]
    list(pool.map(fetch,block))
    print(n,'range progress',start+len(block),len(groups),flush=True)
 check()
