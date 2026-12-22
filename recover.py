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

if a.sample:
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
db=sqlite3.connect(safe(dest,'recovery.sqlite'))
db.execute('drop table if exists wanted')
db.execute('create table wanted(h text,p text unique,mode int,ts int)')
links=[]
recheck={x['path']:x for x in json.loads(verify('review339.json').read_text())}
with gzip.open(verify('paths.jsonl.gz'),'rt') as fp:
 for line in fp:
  k,p,n,h,mode,t,src=json.loads(line)
  if k=='d' and p:safe(dest,p).mkdir(parents=True,exist_ok=True)
  if k=='l' and src=='relative-link':links.append((p,h))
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
for n in files:
 if not (n.startswith(('base/','extra/','win')) and n.endswith(('.zip','.age'))):continue
 print('Restoring',n,flush=True);p=verify(n)
 if n.endswith('.tar.zst.age'):
  with subprocess.Popen(['age','-d','-i',a.key,p],stdout=subprocess.PIPE) as dec,subprocess.Popen(['zstd','-dcq'],stdin=dec.stdout,stdout=subprocess.PIPE) as z:
   dec.stdout.close()
   with tarfile.open(fileobj=z.stdout,mode='r|') as archive:
    for m in archive:
     if not m.isfile():raise ValueError(m.name)
     if len(m.name)==64:apply(m.name,archive.extractfile(m))
   while z.stdout.read(1048576):pass
   if z.wait() or dec.wait():raise ValueError(n)
 elif n.endswith('.age') and not n.startswith('base/project'):
  subprocess.run(['age','-d','-i',a.key,p],stdout=subprocess.DEVNULL,check=True)
 elif n.endswith('.zip') or n.startswith('base/project') and n.endswith('.zip.age'):
  obj=io.BytesIO(subprocess.check_output(['age','-d','-i',a.key,p])) if n.endswith('.age') else p
  with zipfile.ZipFile(obj) as z:
   for i in z.infolist():
    if i.is_dir():continue
    if len(i.filename)==64 and '/' not in i.filename:h=i.filename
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
for n,v in links:
 f=safe(dest,str(Path(n).parent))/Path(n).name
 if os.path.isabs(v) or not Path(os.path.normpath(f.parent/v)).is_relative_to(dest):raise ValueError(n)
 if f.is_symlink():
  if os.readlink(f)!=v:raise ValueError(n)
 else:f.symlink_to(v)
print('Relative links',len(links),'declared exceptions',meta['omitted'])
if left:raise SystemExit(2)
