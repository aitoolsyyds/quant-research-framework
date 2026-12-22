"""Authenticated offline-first restore. Never imports project modules."""
from pathlib import Path
import runpy,fcntl,threading,argparse,sys,os,shutil,hashlib,json,tempfile,subprocess,zipfile,io,tarfile,platform
from concurrent.futures import ThreadPoolExecutor
def need(ok,msg):
 if not ok:raise RuntimeError(msg)
def run(*args,**kw):return subprocess.run(list(map(str,args)),check=True,**kw)
def get(*args,**kw):return run(*args,stdout=subprocess.PIPE,**kw).stdout
def digest(f):
 with f.open('rb') as fp:return hashlib.file_digest(fp,'sha256').hexdigest()
def log(*a):print(*a,flush=True)
cli=argparse.ArgumentParser()
cli.add_argument('--existing-owner-login',action='store_true',help='explicit same-machine owner validation only')
cli.add_argument('--sample',action='store_true')
cli.add_argument('--target',type=Path,default=Path.home()/'Globenic-personal-20261222-r5')
a=cli.parse_args()
os.umask(0o077)
repo=Path(__file__).resolve().parent
root=a.target.absolute()
need(__debug__ and sys.version_info[:2]==(3,12) and platform.machine()=='x86_64','Run python3.12 without -O on Ubuntu x86_64')
need(root.resolve()==root and not root.is_relative_to(repo),'unsafe restore location')
marker=root/'PAUSED.json'
if root.exists():need(marker.is_file() and not marker.is_symlink() and json.loads(marker.read_text())=={'id':'Globenic-20261222-r5','state':'paused'},'choose a new directory')
else:
 root.mkdir(parents=True,mode=0o700)
 marker.write_text('{"id":"Globenic-20261222-r5","state":"paused"}')
lock=os.open(root/'.restore.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
except BlockingIOError:raise SystemExit('Another restore holds this target. Wait before retrying.')
work=runpy.run_path(str(repo/'workset.py'))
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
if a.existing_owner_login and shutil.which('wslpath') and shutil.which('cmd.exe'):
 user=get('cmd.exe','/d','/c','echo %USERPROFILE%',cwd='/mnt/c').decode().strip() if shutil.which('cmd.exe') else ''
 if user:
  home=Path(get('wslpath','-u',user).decode().strip())
  conf=home/'AppData/Roaming/rclone/quant-migration.conf'
  exe=home/'.codex/tools/quant-personal-transfer/rclone-v1.76.1-windows-amd64/rclone.exe'
  if exe.is_file() and conf.is_file():
   win=True;rc=[str(exe),'--config',get('wslpath','-w',conf).decode().strip()];remote='qdrive:'
if a.existing_owner_login:need(win,'Requested owner profile unavailable')
if not win:
 auth=Path.home()/'.config/GlobenicRestore'
 auth.mkdir(parents=True,exist_ok=True,mode=0o700)
 need(auth.resolve()==auth and not (auth/'readonly.conf').is_symlink(),'unsafe OAuth configuration')
 rc+=['--config',str(auth/'readonly.conf')]
 log('Independent Drive login. Use the invited identity only. No credentials from Windows are imported.')
if not win and remote not in get(*rc,'listremotes').decode().splitlines():
 log('Sign in to Drive as the invited personal account. Use the login link printed by rclone on this machine.')
 try:
  with tempfile.TemporaryDirectory(dir=auth) as td:
   fresh=Path(td)/'readonly.conf'
   run(*rc[:-1],str(fresh),'config','create',remote[:-1],'drive','scope','drive.readonly','config_auth_no_browser','true','--no-output')
   need(fresh.is_file() and fresh.stat().st_size>0,'missing native OAuth configuration')
   fresh.chmod(0o600)
   os.link(fresh,auth/'readonly.conf')
 except subprocess.CalledProcessError:
  raise SystemExit('Native Drive OAuth failed. For Google 403 rate_limit_exceeded stop and wait for public client quota or use a locally authorized installed client. No account fallback. Never send tokens.')
s=root/'snapshot';need(s.resolve()==s,'unsafe cache');s.mkdir(exist_ok=True)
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
if not win:
 # Always confirm the independently authenticated identity has access, even with a warm cache.
 with tempfile.TemporaryDirectory(dir=root) as td:
  download(work['AUDIT_ID'],Path(td)/'probe',work['AUDIT_HASH'])
  if not (s/work['AUDIT_NAME']).exists():(Path(td)/'probe').replace(s/work['AUDIT_NAME'])
release=s/'Globenic-r5-release.zip'
download('1C9dYItbISwFf4B5wQYUun9eTO1jyTufW',release,'7fe37cf21a507e9fb555dce9fcfd38aab5276b306335d7b326aa64d6a220c592')
with zipfile.ZipFile(release) as z:meta=json.loads(z.read('snapshot.json'))
need(meta['snapshot']=='Globenic-20261222-r5' and meta['commit']=='1f984dc40f13e55c681307ac01f2dfec9c76b6d9','wrong release')
index=s/'Globenic-control.zip';ref=meta['index_container']
download(ref['id'],index,ref['sha256'])
with zipfile.ZipFile(index) as old,zipfile.ZipFile(release) as z:
 for x in meta['objects']:
  if x.get('id'):continue
  f=s/x['path']
  need(f.resolve()==f and f.is_relative_to(s) and '..' not in f.parts,'bad control path')
  f.parent.mkdir(parents=True,exist_ok=True)
  b=(old if x['container']=='index' else z).read(x['path'])
  need(hashlib.sha256(b).hexdigest()==x['sha256'],'bad control content')
  f.write_bytes(b)
 need(not (s/'snapshot.json').is_symlink(),'unsafe manifest')
 (s/'snapshot.json').write_bytes(z.read('snapshot.json'))
download(work['AUDIT_ID'],s/work['AUDIT_NAME'],work['AUDIT_HASH'])
work['validate'](s)
items=[x for x in meta['objects'] if x.get('id')]
need(len(items)==len({x['id'] for x in items})==1264 and all(x['owner']=='aitoolsyyds@gmail.com' and x['content_version']=='sha256:'+x['sha256'] for x in items),'unbound catalog')
if a.sample:
 items=[x for x in items if x['path'] in ['history/'+meta['sample'],'base/historic18.age','win001.zip','base/delta68.tar.zst.age','base/derived11/00001-901f255b900aba95.tar.zst.age','base/origin10/00120-e76ab5d5a47025e3.tar.zst.age','base/remaining14/00142-b27a0eeccb3dfbed.tar.zst.age']]
 need(len(items)==7,'sample catalog mismatch')
else:
 used=sum(x['bytes'] for x in items if (s/x['path']).is_file())
 if not (root/'restored').exists():need(shutil.disk_usage(root).free+used>800000000000,'full recovery needs ~800 GB free including download cache')
if not a.sample:
 with tempfile.TemporaryDirectory(dir='/dev/shm') as pre:
  probe=Path(pre)/'identity'
  download(meta['identity']['id'],probe)
  need(hashlib.sha256(get('age-keygen','-y',probe)).hexdigest()==meta['identity']['public_sha256'],'wrong recovery identity')
selected=runpy.run_path(str(repo/'selected.py'))
targets={} if a.sample else selected['plan'](s)
log('3/5 Downloading',len(items),'objects. Existing matching hashes are reused.')
progress=threading.Lock()
finished=0
def fetch(x):
 global finished
 n=x['path']
 if n in targets and not (s/n).exists():
  selected['prepare'](s,x,meta['folder'],rc,remote,targets[n])
 else:download(x['id'],s/n,x['sha256'])
 with progress:
  finished+=1
  log('SHA256 members OK' if n in targets else 'SHA256 OK',n,str(finished)+'/'+str(len(unique)),x['id'])
unique={};aliases=[]
for x in items:
 other=unique.setdefault(x['sha256'],x)
 if x is not other:aliases.append((other,x))
with ThreadPoolExecutor(4) as pool:
 for start in range(0,len(unique),16):
  block=list(unique.values())[start:start+16]
  for x in block:
   if x['path'] in targets:fetch(x)
  list(pool.map(fetch,[x for x in block if x['path'] not in targets]))
for src,dst in aliases:
 q=s/dst['path'];need(q.resolve()==q,'unsafe alias');q.parent.mkdir(exist_ok=True,parents=True)
 if not q.exists():os.link(s/src['path'],q)
 need(digest(q)==dst['sha256'],'alias mismatch')
with tempfile.TemporaryDirectory(dir='/dev/shm') as directory:
 key=Path(directory)/'identity'
 download(meta['identity']['id'],key)
 key.chmod(0o600)
 need(hashlib.sha256(get('age-keygen','-y',key)).hexdigest()==meta['identity']['public_sha256'],'wrong recovery identity')
 log('4/5 Independent recovery identity and encrypted archive')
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
   if not x['path'].endswith('.tar.zst.age') or x['path']=='base/delta68.tar.zst.age':continue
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
state=root/'checkpoint';need(state.resolve()==state,'unsafe checkpoint');state.mkdir(exist_ok=True)
paths={'project':dest/'project','results':dest/'t7/计算结果','evidence':s/'checkpoints','python':core/'venv/bin/python'}
for p in (s/'checkpoints').iterdir():
 if p.suffix in ('.txt','.md','.json'):
  t=p.read_text().replace('/home/LOCAL_USER/quant-migration/restore',str(dest)).replace('/home/globenic/quant-migration/restore',str(dest)).replace('/Volumes/量化研究数据/计算结果',str(paths['results']))
  need(not (state/p.name).is_symlink(),'unsafe checkpoint file')
  (state/p.name).write_text(t)
for name in ('NEXT.md','local-paths.json','RECOVERY.json'):
 need(not (root/name).is_symlink(),'unsafe checkpoint output')
(root/'RECOVERY.json').write_text(json.dumps(dict(snapshot=meta['snapshot'],workset=work['AUDIT_HASH'],mode='sample' if a.sample else 'full',business='paused',checkout=get('git','-C',repo,'rev-parse','HEAD').decode().strip()),indent=2))
need(not (state/'CURRENT.md').is_symlink(),'unsafe checkpoint status')
(state/'CURRENT.md').write_bytes((repo/'HANDOFF_STATUS.md').read_bytes())
(root/'local-paths.json').write_text(json.dumps({k:str(v) for k,v in paths.items()},ensure_ascii=False,indent=2))
(root/'NEXT.md').write_text('PAUSED. Read checkpoint/CURRENT.md, checkpoint/00-progress.md, 00 requirements and checklist, 01/02/03 Goal and progress. No automation or business startup. See snapshot/omissions.tsv and snapshot/review339.json. Use local-paths.json.\n')
run(sys.executable,'-I','-B',repo/'resolve_paused.py',root)
log('PAUSED',state,'sample' if a.sample else 'full attempt','declared omissions',meta['omitted'],s/'omissions.tsv')
