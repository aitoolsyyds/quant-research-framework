"""Authenticated offline-first restore. Never imports project modules."""
from pathlib import Path
import argparse,sys,os,shutil,hashlib,json,tempfile,subprocess,zipfile,io,tarfile,platform
from concurrent.futures import ThreadPoolExecutor
def need(ok,msg):
 if not ok:raise RuntimeError(msg)
def run(*args,**kw):return subprocess.run(list(map(str,args)),check=True,**kw)
def get(*args,**kw):return run(*args,stdout=subprocess.PIPE,**kw).stdout
def digest(f):
 with f.open('rb') as fp:return hashlib.file_digest(fp,'sha256').hexdigest()
def log(*a):print(*a,flush=True)
cli=argparse.ArgumentParser()
cli.add_argument('--sample',action='store_true')
cli.add_argument('--target',type=Path,default=Path.home()/'Globenic-personal-20261222-r3')
a=cli.parse_args()
os.umask(0o077)
repo=Path(__file__).resolve().parent
root=a.target.absolute()
need(__debug__ and sys.version_info[:2]==(3,12) and platform.machine()=='x86_64','Run python3.12 without -O on Ubuntu x86_64')
need(root.resolve()==root and not root.is_relative_to(repo),'unsafe restore location')
marker=root/'PAUSED.json'
if root.exists():need(marker.is_file() and not marker.is_symlink() and json.loads(marker.read_text())=={'id':'Globenic-20261222-r3','state':'paused'},'choose a new directory')
else:
 root.mkdir(parents=True,mode=0o700)
 marker.write_text('{"id":"Globenic-20261222-r3","state":"paused"}')
need(get('git','-C',repo,'rev-parse','HEAD:handoff').strip()==b'a4bd7fa313c4eb135270b666647731f98cf7e031','wrong code tree')
need(digest(repo/'handoff/SHA256SUMS')=='b8004b2a6810b9c6f19a42a2a6a64f5cf8648b7a588fcea80afd366f38764ae0','wrong code manifest')
log('1/5 Checking code and installing pinned dependencies')
run(sys.executable,'-I','-B','-S',repo/'handoff/safe_check.py',cwd=repo/'handoff')
run('bash',repo/'dependencies.sh',root)
os.environ['PATH']=str(root/'tools')+':'+os.environ['PATH']
core=root/'core'
if not (core/'installed').exists():
 if core.exists():core.rename(root/('incomplete-'+os.urandom(6).hex()))
 run(sys.executable,'-I','-B','-S',repo/'handoff/install_core.py',core,'--allow-pypi')
 (core/'installed').touch()
run(core/'venv/bin/python','-I','-B','-c','import numpy,pyarrow,duckdb; print(numpy.__version__,pyarrow.__version__,duckdb.__version__)')
log('2/5 Google Drive authentication and pinned snapshot')
win=False
rc=['rclone'];remote='GlobenicRecovery:'
if shutil.which('wslpath') and shutil.which('cmd.exe'):
 user=get('cmd.exe','/d','/c','echo %USERPROFILE%',cwd='/mnt/c').decode().strip() if shutil.which('cmd.exe') else ''
 if user:
  home=Path(get('wslpath','-u',user).decode().strip())
  conf=home/'AppData/Roaming/rclone/quant-migration.conf'
  exe=home/'.codex/tools/quant-personal-transfer/rclone-v1.76.1-windows-amd64/rclone.exe'
  if exe.is_file() and conf.is_file():
   win=True;rc=[str(exe),'--config',get('wslpath','-w',conf).decode().strip()];remote='qdrive:'
if not win and remote not in get(*rc,'listremotes').decode().splitlines():
 log('Sign in to Drive as the invited personal account. Use the login link printed by rclone on this machine.')
 run(*rc,'config','create',remote[:-1],'drive','scope','drive.readonly','config_auth_no_browser','true','--no-output')
s=root/'snapshot';s.mkdir(exist_ok=True)
def download(fid,p,h=None):
 need(p.resolve()==p,'unsafe path')
 if h and p.is_file() and digest(p)==h:return
 p.parent.mkdir(parents=True,exist_ok=True)
 temp=p.with_name(p.name+'.download')
 need(not temp.is_symlink(),'unsafe temp path')
 path=get('wslpath','-w',temp).decode().strip() if win else str(temp)
 run(*rc,'backend','copyid',remote,fid,path,'--local-no-preallocate','--multi-thread-streams','0','--retries','3','--checksum',stdin=subprocess.DEVNULL)
 need(temp.is_file() and (not h or digest(temp)==h),'cloud digest mismatch '+p.name)
 temp.replace(p)
control=s/'Globenic-control.zip'
download('18C0wPC9GBCQBIf9TEYNOjkMWoVFhr0re',control,'c8049db8a3681ed28725ca0168b6f6c5a9f1458d5b71cf70a141ab08ea584153')
overlay=s/'Globenic-r2.zip'
download('148OIL6r_IOV52l8JVlS4JIY3zBwmsuuk',overlay,'2e1969468d76a510eea408b387eb4a7e42409d54535757b344e71d99eff41eec')
original=s/'Globenic-r3-manifest.zip'
download('184MGOw_GGN39ETsLeOGlWucftdfAFy8D',original,'0419b756ae9e98346adf0dfd1d9f5d6afbf857f340b9c842799e89c423abc921')
goal=s/'Globenic-00-r3.zip'
download('1lDJuYJmI2UW_UjKVq2XYNV0jtog4dMXD',goal,'7e0ece65188b9f1ab4f3965f71779b75cdb75091d129633e9a09ed3b8bcf5eff')
for archive in [control,overlay,original,goal]:
 with zipfile.ZipFile(archive) as z:
  for item in z.infolist():
   if item.filename=='snapshot.json' and archive!=original:continue
   f=s/item.filename
   need(f.resolve()==f and f.is_relative_to(s) and '..' not in f.parts,'invalid control path')
   f.parent.mkdir(parents=True,exist_ok=True)
   with z.open(item) as src, f.open('wb') as dst:shutil.copyfileobj(src,dst)
meta=json.loads((s/'snapshot.json').read_text())
need(meta['snapshot']=='Globenic-20261222-r3','mismatched overlay')
with zipfile.ZipFile(goal) as z:
 for member in z.namelist():
  b=z.read(member)
  meta['objects']=[x for x in meta['objects'] if x['path']!=member]
  meta['objects'].append(dict(path=member,bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
(s/'snapshot.json').write_text(json.dumps(meta,ensure_ascii=False,indent=2))
for x in meta['objects']:
 if 'id' not in x:need(digest(s/x['path'])==x['sha256'],'control file mismatch '+x['path'])
need(meta['commit']=='1f984dc40f13e55c681307ac01f2dfec9c76b6d9','wrong base')
items=[x for x in meta['objects'] if 'id' in x]
base=[x for x in items if x['path'].startswith('base/')]
need(len(items)==589 and len(base)==560 and len({x['id'] for x in items})==589,'unexpected catalog size or duplicate IDs')
need(all(x.get('source')=='original' and x['content_version']=='sha256:'+x['sha256'] for x in base),'original binding missing')
if a.sample:
 items=[x for x in items if x['path'] in ['win001.zip','base/delta68.tar.zst.age','base/derived11/00001-901f255b900aba95.tar.zst.age','base/origin10/00120-e76ab5d5a47025e3.tar.zst.age','base/remaining14/00142-b27a0eeccb3dfbed.tar.zst.age']]
 need(len(items)==5,'sample catalog mismatch')
else:
 used=sum(x['bytes'] for x in items if (s/x['path']).is_file())
 if not (root/'restored').exists():need(shutil.disk_usage(root).free+used>650000000000,'full recovery needs ~650 GB free including download cache')
log('3/5 Downloading',len(items),'objects. Existing matching hashes are reused.')
def fetch(x):
 download(x['id'],s/x['path'],x['sha256'])
 log('SHA256 OK',x['path'],x['id'])
with ThreadPoolExecutor(4) as pool:list(pool.map(fetch,items))
log('4/5 Independent recovery identity and encrypted archive')
with tempfile.TemporaryDirectory(dir='/dev/shm') as directory:
 key=Path(directory)/'identity'
 download(meta['identity']['id'],key)
 key.chmod(0o600)
 need(hashlib.sha256(get('age-keygen','-y',key)).hexdigest()==meta['identity']['public_sha256'],'wrong recovery identity')
 buf=get('age','-d','-i',key,s/'base/delta68.tar.zst.age')
 data=run('zstd','-dcq',input=buf,stdout=subprocess.PIPE).stdout
 with tarfile.open(fileobj=io.BytesIO(data)) as tar:
  rows=json.load(tar.extractfile('index.json'))
  need(len(rows)==44,'unexpected sample size')
  for p,k,n,h,*rest in rows:
   b=tar.extractfile(h).read()
   need(len(b)==n and hashlib.sha256(b).hexdigest()==h,'encrypted sample mismatch')
 log('44 encrypted entries verified')
 if a.sample:
  for x in items:
   if not x['path'].startswith('base/') or x['path']=='base/delta68.tar.zst.age':continue
   buf=get('age','-d','-i',key,s/x['path'])
   data=run('zstd','-dcq',input=buf,stdout=subprocess.PIPE).stdout
   with tarfile.open(fileobj=io.BytesIO(data)) as tar:
    rows=json.load(tar.extractfile('index.json'))
    need(rows,'empty original')
    for entry in rows:
     h=entry[3]
     member=tar.extractfile(h)
     need(hashlib.file_digest(member,'sha256').hexdigest()==h,'original sample hash mismatch')
    log('Original sample verified',x['path'],len(rows))

 dest=root/('preview' if a.sample else 'restored')
 run(sys.executable,'-I','-B',repo/'recover.py',s,dest,'--git',repo,'--key',key,*(['--sample'] if a.sample else []))
log('5/5 Preparing relocated checkpoint and paused paths')
state=root/'checkpoint';state.mkdir(exist_ok=True)
paths={'project':dest/'project','results':dest/'t7/计算结果','evidence':s/'checkpoints','python':core/'venv/bin/python'}
for p in (s/'checkpoints').iterdir():
 if p.suffix in ('.txt','.md','.json'):
  t=p.read_text().replace('/home/LOCAL_USER/quant-migration/restore',str(dest)).replace('/home/globenic/quant-migration/restore',str(dest)).replace('/Volumes/量化研究数据/计算结果',str(paths['results']))
  (state/p.name).write_text(t)
(root/'local-paths.json').write_text(json.dumps({k:str(v) for k,v in paths.items()},ensure_ascii=False,indent=2))
(root/'NEXT.md').write_text('PAUSED. Read checkpoint/00-progress.md, 00 requirements and checklist, 01/02/03 Goal and progress. No automation or business startup. See snapshot/omissions.tsv and snapshot/review339.json. Use local-paths.json.\n')
log('PAUSED',state,'sample' if a.sample else 'full attempt','declared omissions',meta['omitted'],s/'omissions.tsv')
