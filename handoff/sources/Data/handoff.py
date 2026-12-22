"""Local data handoff. Immutable versions, explicit external pins, no scheduled jobs."""
from pathlib import Path
import os, csv, json, fcntl, uuid, hashlib, contextlib, tempfile, shutil, subprocess
from datetime import datetime, timezone

ROOT=Path('/home/LOCAL_USER/quant-migration/restore/t7/计算结果')
MVP=ROOT/'Windows-MVP'
DATA=MVP/'Data'
PROJECT=ROOT.parents[1]/'project'
DEVICE=['fefbdbea-37d0-453b-802c-692151099980','ext4']
def require(ok, why):
    if not ok:
        raise ValueError(why)
def sha(data):
    return hashlib.sha256(data).hexdigest()
def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()
def encode(value):
    return (json.dumps(value,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':'))+'\n').encode()
def utc():
    return datetime.now(timezone.utc).isoformat()
def check_path(p,root):
    require(p.is_absolute() and p.is_relative_to(root) and p.resolve()==p and not p.is_symlink(),'unsafe path: '+str(p))
    require((p if p.exists() else p.parent).stat().st_dev==ROOT.stat().st_dev,'outside recovery device')
    return p
def storage():
    require(Path(__file__).resolve().parent==DATA,'wrong program location')
    check_path(DATA,ROOT)
    require(subprocess.check_output(['findmnt','-no','UUID,FSTYPE','-T',DATA],text=True).split()==DEVICE,'wrong volume')
    require(shutil.disk_usage(DATA).free>4*2**30 and os.access(DATA,os.W_OK),'storage not writable or full')
    os.umask(0o077)
    tempfile.tempdir=str(DATA)
@contextlib.contextmanager
def locked(directory,exclusive,blocking=True):
    fd=os.open(check_path(directory,ROOT),os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        fcntl.flock(fd,(fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)|(0 if blocking else fcntl.LOCK_NB))
        yield
    finally:
        os.close(fd)
def sync(folder):
    fd=os.open(folder,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try: os.fsync(fd)
    finally: os.close(fd)
def put(p,body,replace=False):
    check_path(p,DATA)
    tmp=p.parent/('.02-'+uuid.uuid4().hex+'.part')
    try:
        with tmp.open('xb') as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        require(tmp.read_bytes()==body,'partial write')
        if replace: os.replace(tmp,p)
        else: os.link(tmp,p)
        sync(p.parent)
        require(p.read_bytes()==body,'readback mismatch')
    finally:
        tmp.unlink(missing_ok=True)
class Sources:
    def __init__(self):
        self.pins={}
    def pin(self,p,expected):
        root=PROJECT if p.is_relative_to(PROJECT) else ROOT
        key=('project/' if root==PROJECT else 'results/')+str(p.relative_to(root))
        check_path(p,root)
        require(len(expected)==64 and p.is_file() and self.pins.get(key,expected)==expected,'input key: '+key)
        if key not in self.pins:
            require(digest(p)==expected,'source changed: '+key)
            self.pins[key]=expected
        return p
    def read(self,p,expected):
        return json.loads(self.pin(p,expected).read_bytes())
    def code(self,name):
        path=DATA/name
        self.pin(path,digest(path))
def verify_sources(pins):
    src=Sources()
    for key,h in pins.items():
        prefix,name=key.split('/',1)
        require(prefix in ['project','results'],'scope')
        src.pin((PROJECT if prefix=='project' else ROOT)/name,h)
    require(src.pins==pins,'source identity')
def check_current(base=DATA,expected=None,deep=True):
    path=check_path(base/'current.json',DATA)
    raw=path.read_bytes()
    pointer=json.loads(raw)
    require(raw==encode(pointer) and set(pointer)=={'batch_id','manifest','sha256','status'},'pointer shape')
    require(pointer['status']=='diagnostic_only' and (expected is None or pointer['sha256']==expected),'unpublished or withdrawn')
    bid=pointer['batch_id']
    require(pointer['manifest']=='releases/'+bid+'/manifest.json','manifest path')
    p=check_path(base/pointer['manifest'],base)
    data=p.read_bytes()
    require(sha(data)==pointer['sha256'],'manifest mismatch')
    m=json.loads(data)
    require(m['batch_id']==bid and m['status']==pointer['status'] and m['withdrawn_at'] is None,'wrong release')
    require(m['allowed_uses']==['historical_clock','coverage_diagnostics'] and not any(m['permissions'].values()),'scope escalation')
    require(m['permissions']==dict(rank=False,current=False,orders=False,historical_picks=False,automated_schedule=False),'usage scope')
    for name,h in m['files'].items():
        require(Path(name).name==name and digest(check_path(p.parent/name,p.parent))==h,'payload mismatch: '+name)
    if deep: verify_sources(m['sources'])
    require(raw==path.read_bytes(),'pointer changed')
    return m
def publish(base,src,payload,summary,fail=None):
    storage()
    check_path(base,DATA)
    require(base==DATA or base.parent.name=='isolated','test location')
    filepins={name:sha(data) for name,data in payload.items()}
    core=dict(schema='mvp-data/1',files=filepins,sources=src.pins,lines=summary,
              status='diagnostic_only',allowed_uses=['historical_clock','coverage_diagnostics'],
              permissions=dict(rank=False,current=False,orders=False,historical_picks=False,automated_schedule=False),
              quality='C',market='XNAS',historical_eligibility='unverified',current=False,real_data=True,
              current_as_of=None,signal_available_at=None,withdrawn_at=None,source_scope='development 2015-2020')
    fingerprint=sha(encode(core))
    with locked(MVP,True):
        cur=base/'current.json'
        prev=None
        if cur.exists():
            prev=json.loads(cur.read_bytes())
            prior=check_current(base,deep=False)
            if prior['fingerprint']==fingerprint:
                require(all(prior[k]==v for k,v in core.items()),'conflicting reuse')
                verify_sources(src.pins)
                return prev,'reused'
        key=sha(encode([fingerprint,prev]))[:24]
        bid='dev02-'+key
        releases=check_path(base/'releases',base)
        releases.mkdir(exist_ok=True)
        final=check_path(releases/bid,releases)
        if not final.exists():
            stage=releases/('.02-'+uuid.uuid4().hex+'.part')
            stage.mkdir()
            try:
                for name,body in payload.items():
                    require(name==Path(name).name,'payload traversal')
                    put(stage/name,body)
                if fail: fail('staged')
                m=dict(core,batch_id=bid,fingerprint=fingerprint,published_at=utc(),supersedes=prev)
                put(stage/'manifest.json',encode(m))
                sync(stage)
                stage.rename(final)
                sync(releases)
            finally:
                if stage.is_dir():
                    for p in stage.iterdir():
                        if p.is_file() and not p.is_symlink(): p.unlink()
                    stage.rmdir()
        manifest=check_path(final/'manifest.json',final)
        actual=json.loads(manifest.read_bytes())
        require(all(actual[k]==v for k,v in core.items()) and actual['batch_id']==bid and actual['fingerprint']==fingerprint and actual['supersedes']==prev,'existing version mismatch')
        for name,h in filepins.items():
            require(digest(check_path(final/name,final))==h,'file readback')
        if fail: fail('before_commit')
        verify_sources(src.pins)
        pointer=dict(batch_id=bid,manifest=str(manifest.relative_to(base)),sha256=digest(manifest),status='diagnostic_only')
        put(cur,encode(pointer),replace=True)
        check_current(base,pointer['sha256'],deep=False)
        return pointer,'published'
