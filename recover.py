"""Offline personal restore. Python 3.12, Linux. Never executes a restored program."""
import argparse,hashlib,json,os,sqlite3,subprocess,tarfile,zipfile,tempfile,io,gzip,shutil
from pathlib import Path
ap=argparse.ArgumentParser()
ap.add_argument('snapshot',type=Path,help='directory with base/, win*.zip, extra/ and extracted control files')
ap.add_argument('new_directory',type=Path)
ap.add_argument('--key',type=Path,help='existing local age identity, never include in backup')
ap.add_argument('--git',type=Path,help='verified Git checkout with handoff/')
ap.add_argument('--sample',action='store_true',help='only win001.zip')
a=ap.parse_args()
if not __debug__:raise SystemExit('Do not disable validation')
os.umask(0o077)
s=a.snapshot.absolute();dest=a.new_directory.absolute()
if s.resolve()!=s or dest.resolve()!=dest or s in dest.parents:raise SystemExit('use a clean separate directory')
def safe(root,n):
 p=root/n
 if '..' in Path(n).parts or Path(n).is_absolute() or p.resolve()!=p or not p.is_relative_to(root):raise ValueError('unsafe path')
 return p
def sha(p):
 with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
meta=json.loads(safe(s,'snapshot.json').read_text())
files={x['path']:x for x in meta['objects']}
def verify(n):
 p=safe(s,n);x=files[n]
 if not p.is_file() or p.stat().st_size!=x['bytes'] or sha(p)!=x['sha256']:raise ValueError(n)
 return p
flag=dest/'.snapshot'
if dest.exists():
 if flag.is_symlink() or not flag.is_file() or flag.read_text()!=meta['snapshot']:raise ValueError('unrelated destination')
else:
 dest.mkdir();flag.write_text(meta['snapshot'])
def materialize(f,src,h):
 if f.exists():
  if not f.is_file() or sha(f)!=h:raise ValueError('existing content differs: '+str(f))
  return
 with tempfile.NamedTemporaryFile(dir=f.parent,delete=False) as out:
  shutil.copyfileobj(src,out,1048576)
 tmp=Path(out.name)
 try:
  if sha(tmp)!=h:raise ValueError('digest mismatch '+str(f))
  os.link(tmp,f)
 finally:tmp.unlink()

def historical(plan,one=None):
 table={x["original_path"]:x["path"] for x in files.values() if "original_path" in x}
 checked={}
 def source(name):
  if name not in checked:checked[name]=verify(table[name])
  return checked[name]
 used=set();parents=set()
 for r,v in plan:
  if v[0]=="join":used.update(v[1])
  elif v[0]=="zip":used.add(v[1])
  elif v[0]=="tar":parents.add(v[1])
  else:raise ValueError("unknown recipe")
 if used!=set(table) or len(plan)!=1599:raise ValueError("historical catalog mismatch")
 with tempfile.TemporaryDirectory(dir=dest) as td:
  from contextlib import ExitStack
  with ExitStack() as stack:
   archives={};done=set()
   for r,v in sorted(plan,key=lambda row:row[1][0]=="tar"):
    _,kind,size,h,*_=r
    if one and one!=h:continue
    if kind!="file" or h in done or len(h)!=64 or any(c not in "abcdef0123456789" for c in h):raise ValueError("bad recipe")
    path=Path(td)/h
    with path.open("xb") as out:
     if v[0]=="join":
      for name in v[1]:
       with source(name).open("rb") as src:shutil.copyfileobj(src,out,4194304)
     elif v[0]=="zip":
      with zipfile.ZipFile(source(v[1])) as z,z.open(v[2]) as src:
       if src.seek(v[3])!=v[3]:raise ValueError("offset")
       remain=size
       while remain:
        block=src.read(min(4194304,remain))
        if not block:raise ValueError("short member")
        out.write(block);remain-=len(block)
     else:
      if v[1] not in done:raise ValueError("tar dependency")
      if v[1] not in archives:archives[v[1]]=stack.enter_context(tarfile.open(Path(td)/v[1],"r:"))
      arc=archives[v[1]];member=arc.getmember(v[2])
      if not member.isfile() or member.size!=size:raise ValueError("invalid member")
      with arc.extractfile(member) as src:shutil.copyfileobj(src,out,4194304)
    if path.stat().st_size!=size or sha(path)!=h:raise ValueError("historic digest "+h)
    done.add(h)
    if one:
     with path.open("rb") as src:materialize(safe(dest,"historic-sample"),src,h)
    else:
     with path.open("rb") as src:apply(h,src)
    if h not in parents:path.unlink()
   if len(done)!=(1 if one else 1599):raise ValueError("recipe count")
   print("Historical recipes verified",len(done),"source objects",len(checked),flush=True)
def decrypt(p):
 return subprocess.check_output(["age","-d","-i",a.key,p])
if a.sample:
 historical(json.loads(decrypt(verify('base/historic18.age'))),meta["sample"])
 for name,rel in [('project/tools/quant_results_volume.py','project/tools/quant_results_volume.py')]:
  f=safe(dest,name);f.parent.mkdir(parents=True,exist_ok=True)
  with safe(a.git/'handoff/sources',rel).open('rb') as src:materialize(f,src,'6935e8a0388426832f95a46c1cd5f0cb1def8eab706508ea55a845cd45d9e1aa')
 with zipfile.ZipFile(verify('win001.zip')) as z:
  rows=[l.rstrip('\n').split('\t',3) for l in verify('windows.tsv').read_text().splitlines() if l.startswith('win001.zip\t')]
  assert len(rows)==len(z.infolist())
  for _,h,n,p in rows:
   f=safe(dest,p);f.parent.mkdir(parents=True,exist_ok=True)
   with z.open(p) as inp:materialize(f,inp,h)
   assert f.stat().st_size==int(n) and sha(f)==h
  print('verified sample',len(rows));raise SystemExit
if not a.key or not a.git:raise SystemExit('full restore requires existing age identity and Git checkout')
if subprocess.check_output(['git','-C',a.git,'rev-parse','HEAD:handoff'],text=True).strip()!='a4bd7fa313c4eb135270b666647731f98cf7e031':raise ValueError('checkout mismatch')
import runpy
skip=runpy.run_path(str(Path(__file__).with_name('workset.py')))['validate'](s)
selected=runpy.run_path(str(Path(__file__).with_name('selected.py')))
targets=selected['plan'](s)
db=sqlite3.connect(safe(dest,'recovery.sqlite'))
db.execute('drop table if exists wanted')
db.execute('create table wanted(h text,p text unique,mode int,ts int)')
links=[]
recheck={x['path']:x for x in json.loads(verify('review339.json').read_text())}
with gzip.open(verify('paths.jsonl.gz'),'rt') as fp:
 for line in fp:
  k,p,n,h,mode,t,src=json.loads(line)
  if k=='d' and p:safe(dest,p).mkdir(parents=True,exist_ok=True)
  if k=='l':
   if not h:raise ValueError("missing link target "+p)
   if os.path.isabs(h):
    for prefix,local in [('/home/globenic/quant-migration/restore',dest),('/Volumes/量化研究数据',dest/'t7')]:
     if Path(h).is_relative_to(prefix):
      h=os.path.relpath(local/Path(h).relative_to(prefix),(dest/p).parent);break
    if os.path.isabs(h):raise ValueError("unbound absolute link "+p)
   links.append((p,h))
  if p in skip:continue
  if p in recheck:
   x=recheck[p];h=x['stored'];k='f'
   if x['kind']=='filtered-vcs':p=x['evidence_path']
   elif x['kind']!='exact':p='sanitized/'+p
  if k=='f' and h:db.execute('insert into wanted values(?,?,?,?)',(h,p,mode,t))
db.execute('create index by_hash on wanted(h)');db.commit()
def apply(h,fp):
 rows=db.execute('select p,mode,ts from wanted where h=?',(h,)).fetchall()
 if not rows:return
 first=None
 for p,m,t in rows:
  f=safe(dest,p);f.parent.mkdir(parents=True,exist_ok=True)
  if first is None:
   materialize(f,fp,h);first=f
  else:
   with first.open('rb') as inp:materialize(f,inp,h)
  f.chmod(0o600|(m&0o100));os.utime(f,ns=(t,t))
 db.execute('delete from wanted where h=?',(h,))
if len(links)!=190400 or db.execute("select count(*) from wanted").fetchone()[0]!=1079664:raise ValueError('incomplete path catalog')
historical(json.loads(decrypt(verify('base/historic18.age'))))
db.commit()
evidence=safe(dest,'migration-evidence');evidence.mkdir(exist_ok=True)
for number,n in enumerate(files,1):
 if n=='base/historic18.age':continue
 if not (n.startswith(('base/','extra/','win')) and n.endswith(('.zip','.age'))):continue
 print('Restoring',number,'/',len(files),n,flush=True)
 if n in targets:
  p=verify(n) if (s/n).is_file() else selected['partial'](s,n)
  with zipfile.ZipFile(p) as z:
   for h in sorted(targets[n]):
    with z.open(h) as inp:apply(h,inp)
  db.commit()
  continue
 p=verify(n)
 if n.endswith('.tar.zst.age'):
  with subprocess.Popen(['age','-d','-i',a.key,p],stdout=subprocess.PIPE) as dec,subprocess.Popen(['zstd','-dcq'],stdin=dec.stdout,stdout=subprocess.PIPE) as z:
   dec.stdout.close()
   with tarfile.open(fileobj=z.stdout,mode='r|') as archive:
    for m in archive:
     if not m.isfile():raise ValueError(m.name)
     if len(m.name)==64:apply(m.name,archive.extractfile(m))
   while z.stdout.read(1048576):pass
   if z.wait() or dec.wait():raise ValueError(n)
 elif n.endswith('.zip') or n.endswith('.age'):
  obj=p
  if n.endswith('.age'):
   raw=decrypt(p)
   if n.endswith('.zst.age'):
    raw=subprocess.check_output(['zstd','-dcq'],input=raw)
    if hashlib.sha256(raw).hexdigest()!='cb4dd4835b0b79dd704e556600f1846480baf2270952a09df5d4a1bfdc45ee0f':raise ValueError('inventory digest')
   obj=io.BytesIO(raw)
   if not zipfile.is_zipfile(obj):
    if not n.endswith('.zst.age'):json.loads(raw)
    materialize(safe(evidence,p.name+'.jsonl' if n.endswith('.zst.age') else p.name+'.json'),io.BytesIO(raw),hashlib.sha256(raw).hexdigest())
    continue
   obj.seek(0)
  with zipfile.ZipFile(obj) as z:
   for i in z.infolist():
    if i.is_dir():continue
    if len(i.filename)==64 and all(c in 'abcdef0123456789' for c in i.filename):h=i.filename
    else:
     with z.open(i) as f:h=hashlib.file_digest(f,'sha256').hexdigest()
    with z.open(i) as f:apply(h,f)
 db.commit()
g=a.git.absolute()/'handoff'
for l in safe(g,'docs/source-index.tsv').read_text().splitlines()[1:]:
 p,_,_,_,h,*_=l.split('\t')
 with safe(g,p).open('rb') as inp:apply(h,inp)
db.commit()
left=db.execute('select count(*) from wanted').fetchone()[0]
print('unrecovered indexed paths',left)
if left:
 with (dest/'unresolved.jsonl').open('w') as log:
  for row in db.execute('select p,h from wanted'):print(json.dumps(row,ensure_ascii=False),file=log)
if left:raise SystemExit(2)
for n,v in links:
 f=safe(dest,str(Path(n).parent))/Path(n).name
 if os.path.isabs(v) or not Path(os.path.normpath(f.parent/v)).is_relative_to(dest):raise ValueError(n)
 if f.is_symlink():
  if os.readlink(f)!=v:raise ValueError(n)
 else:f.symlink_to(v)
gaps={p:q for p,q,_ in json.loads(verify('evidence/linkcheck.json').read_text())['gaps']}
observed={}
for n,v in links:
 f=dest/n
 if not f.is_symlink() or os.readlink(f)!=v:raise ValueError(n)
 target=f.resolve()
 if not target.is_relative_to(dest):raise ValueError(n)
 if not target.exists():observed[n]=str(target.relative_to(dest))
if observed!=gaps:raise ValueError("unresolved aliases "+str(len(observed)))
print("Relative links",len(links),"negative fixtures",len(gaps),"declared exceptions",meta["omitted"])
safe(dest,'unresolved.jsonl').unlink(missing_ok=True)
db.close()
print('Required paths verified 1079664 including 10 sanitized/filtered; 42290 rebuildable caches excluded; test key withheld',flush=True)
