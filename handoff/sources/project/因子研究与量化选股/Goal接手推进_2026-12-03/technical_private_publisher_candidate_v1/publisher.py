"""Private original-codec writer. No scheduler/CAS service/global codec mutation.
Only fresh producer-owned targets; published source payloads are never written.
"""
from dataclasses import dataclass,asdict
from pathlib import Path
from hashlib import sha256
import ast,copy,errno,json,os,stat,uuid

VERSION='TECH_PARQUET_NEW_PUBLICATION_PRIVATE_WRITER_CANDIDATE_V1'
CONTROL_CAP=16<<20

def need(ok,why):
    if not ok:raise ValueError(why)
def wire(value):return(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
def fingerprint(schema):return sha256(schema.serialize().to_pybytes()).hexdigest()
@dataclass(frozen=True)
class Pin:
    path:str
    bytes:int
    sha256:str
    @classmethod
    def parse(cls,ref):
        need(set(ref)=={'path','bytes','sha256'}and type(ref['bytes'])is int and ref['bytes']>=0,'EXACT_PIN_FIELDS')
        p=Path(ref['path']);need(p.is_absolute()and str(p.resolve())==str(p),'CANONICAL_PIN_PATH')
        need(type(ref['sha256'])is str and len(ref['sha256'])==64 and all(x in '0123456789abcdef'for x in ref['sha256']),'SHA256_PIN')
        return cls(str(p),ref['bytes'],ref['sha256'])
    def ref(self):return asdict(self)
def pin(path):
    path=Path(path);h=sha256();n=0
    with path.open('rb')as f:
        for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
    return Pin.parse(dict(path=str(path),bytes=n,sha256=h.hexdigest()))
def control(ref):
    need(ref.bytes<=CONTROL_CAP,'CONTROL_BYTE_CAP')
    fd=os.open(ref.path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    try:
        need(stat.S_ISREG(os.fstat(fd).st_mode),'REGULAR_CONTROL_FILE');data=b''
        while len(data)<=CONTROL_CAP:
            part=os.read(fd,min(1<<20,CONTROL_CAP+1-len(data)))
            if not part:break
            data+=part
        need(len(data)==ref.bytes and sha256(data).hexdigest()==ref.sha256,'CONTROL_PIN_DRIFT');return json.loads(data)
    finally:os.close(fd)
def profile(codec,level):
    need(type(level)is int and level in[9,15],'EXPLICIT_ZSTD9_OR15')
    return dict(version=VERSION,codec_version=codec.VERSION,publisher_source_sha256=pin(Path(__file__).resolve()).sha256,codec_source_sha256=pin(Path(codec.__file__).resolve()).sha256,pyarrow_version=codec.pa.__version__,encoding=dict(compression='zstd',compression_level=level,use_dictionary=True,write_statistics=True,row_group_size=32768))
def create_policy(codec,path,level=9):
    path=Path(path);data=wire(profile(codec,level))
    with path.open('xb')as f:f.write(data);f.flush();os.fsync(f.fileno())
    return pin(path).ref()
@dataclass(frozen=True)
class Blob:
    kind:str
    schema_sha256:str
    profile_sha256:str
    payload:Pin
    commit:Pin
    ready:Pin
    policy:Pin

def blob_from_published(codec,kind,payload_ref,commit_ref,ready_ref,policy_ref):
    """Caller supplies its bounded, accepted, immutable publication manifest."""
    payload,commit,ready,policy=map(Pin.parse,[payload_ref,commit_ref,ready_ref,policy_ref])
    c,r,p=control(commit),control(ready),control(policy)
    need(commit.ref()in r['blocks'],'SOURCE_READY_DOES_NOT_BIND_COMMIT')
    need((c['window']if kind=='window'else c['tables'].get(kind))==payload.ref(),'SOURCE_TYPED_COMMIT_BINDING')
    need(c.get('publication_storage_profile')==policy.ref(),'EXPLICIT_SOURCE_ENCODING_POLICY_REQUIRED')
    need(payload.bytes<=(16<<20 if kind=='window'else 128<<20),'SOURCE_FILE_BYTE_CAP')
    fd,_=open_regular(payload.path,16<<20 if kind=='window'else 128<<20)
    try:verify_fd(fd,payload.bytes,payload.sha256)
    finally:os.close(fd)
    f=codec.pq.ParquetFile(payload.path,pre_buffer=False)
    try:schema=fingerprint(f.schema_arrow)
    finally:f.close()
    return Blob(kind,schema,sha256(wire(p)).hexdigest(),payload,commit,ready,policy)

def open_regular(path,maximum):
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0)|getattr(os,'O_NONBLOCK',0));s=os.fstat(fd)
    if not(stat.S_ISREG(s.st_mode)and s.st_size<=maximum):os.close(fd);raise ValueError('REGULAR_FILE_AND_BYTE_CAP')
    return fd,s
def verify_fd(fd,size,digest):
    os.lseek(fd,0,0);h=sha256();n=0
    while True:
        part=os.read(fd,1<<20)
        if not part:break
        h.update(part);n+=len(part)
    need(n==size and h.hexdigest()==digest,'FILE_BYTES_SHA_MISMATCH')

def equal_fds(left,right,size,digest):
    """Explicit complete byte equality, not only equality of claimed hashes."""
    os.lseek(left,0,0);os.lseek(right,0,0);h=sha256();n=0
    while True:
        a=os.read(left,1<<20);b=os.read(right,1<<20)
        need(a==b,'FULL_BYTES_MISMATCH')
        if not a:break
        h.update(a);n+=len(a)
    need(n==size and h.hexdigest()==digest,'COMPLETE_BYTES_SHA_MISMATCH')

def original_writer(codec,level):
    source=Path(codec.__file__).read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='write_parquet');old=ast.get_source_segment(source,node)
    a="compression='zstd',use_dictionary=True";b="compression='zstd',compression_level=PRIVATE_LEVEL,use_dictionary=True";need(old.count(a)==1,'EXACT_ORIGINAL_COMPRESSION_SITE');new=old.replace(a,b);need(new.replace(b,a)==old,'NO_OTHER_WRITER_EDIT')
    ns=codec.write_parquet.__globals__|dict(PRIVATE_LEVEL=level);exec(compile(new,str(codec.__file__)+':private_compression_keyword_only','exec'),ns)
    return ns['write_parquet']

class PublisherCodec:
    MAX_BLOBS=256
    def __init__(self,codec,*,root,policy_ref,level=9,blobs=()):
        self._original=codec;self.root=Path(root).resolve();need(self.root.is_dir(),'OWNED_EXISTING_OUTPUT_ROOT');self.level=level;self.policy=Pin.parse(policy_ref);self._profile=profile(codec,level);need(control(self.policy)==self._profile,'EXACT_PRIVATE_ENCODING_POLICY');self._profile_sha=sha256(wire(self._profile)).hexdigest();self._write=original_writer(codec,level);self._events=[]
        blobs=tuple(blobs);need(len(blobs)<=self.MAX_BLOBS and all(type(x)is Blob for x in blobs),'BOUNDED_FROZEN_BLOB_CATALOG');self._blobs=blobs
    def __getattr__(self,name):return getattr(self._original,name)
    @property
    def events(self):return tuple(copy.deepcopy(self._events))
    def _link(self,source,target):os.link(source,target,follow_symlinks=False)
    def _kind(self,path,table):
        if path.name.startswith('.coordinates_')or path.name in['coordinate_window.parquet','window.parquet']:kind='window'
        else:kind=path.stem;need(path.name==kind+'.parquet','TYPED_PARQUET_FILENAME')
        schemas=self._original.SCHEMAS|dict(evidence_refs=self._original.SCHEMAS['evidence'],path_refs=self._original.SCHEMAS['evidence'],shared=self._original.pa.schema([('id',self._original.pa.string()),('kind',self._original.pa.string()),('wire',self._original.pa.binary())]))
        need(kind in schemas and table.schema.equals(schemas[kind],check_metadata=True),'EXACT_TYPED_TABLE_SCHEMA')
        return kind
    def _candidate(self,blob,kind,schema,ref):
        return(blob.kind,blob.schema_sha256,blob.profile_sha256,blob.payload.bytes,blob.payload.sha256)==(kind,schema,self._profile_sha,ref.bytes,ref.sha256)
    def _validate_blob(self,blob):
        c,r,p=control(blob.commit),control(blob.ready),control(blob.policy)
        need(blob.commit.ref()in r['blocks'],'SOURCE_READY_COMMIT_DRIFT');need((c['window']if blob.kind=='window'else c['tables'].get(blob.kind))==blob.payload.ref(),'SOURCE_TYPE_BINDING_DRIFT');need(c.get('publication_storage_profile')==blob.policy.ref()and p==self._profile,'SOURCE_POLICY_DRIFT')
    def _failure(self,path,stage,exc):
        folder=self.root/'publisher_failures';folder.mkdir(exist_ok=True);record=dict(status='FRESH_PUBLICATION_FAILED_PRESERVE_NO_COMMIT',target=str(path),staged=str(stage)if stage else None,error_type=type(exc).__name__,error=str(exc),policy=self.policy.ref(),existing_files_replaced=False)
        with(folder/(uuid.uuid4().hex+'.json')).open('x')as f:json.dump(record,f,indent=2);f.flush();os.fsync(f.fileno())
    def write_parquet(self,path,table):
        path=Path(path);stage=None;left=None;right=None;published=False;shared=False;fallback=None
        try:
            need(path.is_absolute()and path.parent.resolve()==path.parent and path.is_relative_to(self.root),'CANONICAL_OWNED_FRESH_TARGET');need(not os.path.lexists(path),'OLD_TARGET_EXISTS_REFUSE');kind=self._kind(path,table);schema=fingerprint(table.schema);maximum=16<<20 if kind=='window'else 128<<20
            stage=path.parent/('.'+path.name+'.publisher_pending_'+uuid.uuid4().hex);ref=Pin.parse(self._write(stage,table));need(ref.bytes<=maximum,'ENCODED_TABLE_BYTE_CAP');left,st=open_regular(stage,maximum);verify_fd(left,ref.bytes,ref.sha256)
            candidates=sorted((b for b in self._blobs if self._candidate(b,kind,schema,ref)),key=lambda b:b.payload.path)
            if candidates:
                blob=candidates[0];self._validate_blob(blob);right,source=open_regular(blob.payload.path,maximum);need(source.st_size==ref.bytes,'SOURCE_STAT_DRIFT');equal_fds(left,right,ref.bytes,ref.sha256)
                try:self._link(blob.payload.path,path);published=True;shared=True
                except OSError as exc:
                    if exc.errno not in[errno.EXDEV,errno.ENOSYS,errno.EOPNOTSUPP]:raise
                    fallback=errno.errorcode.get(exc.errno,str(exc.errno));os.close(right);right=None
                if shared:
                    target=path.lstat();need((target.st_dev,target.st_ino)==(source.st_dev,source.st_ino)and stat.S_ISREG(target.st_mode),'LINK_SOURCE_IDENTITY_CHANGED')
            if not published:
                self._link(stage,path);published=True;target=path.lstat();need((target.st_dev,target.st_ino)==(st.st_dev,st.st_ino)and stat.S_ISREG(target.st_mode),'STAGED_LINK_IDENTITY_CHANGED')
            if right is not None:os.close(right);right=None
            right,target=open_regular(path,maximum);equal_fds(left,right,ref.bytes,ref.sha256);actual=self._original.identity(path);need(actual==dict(path=str(path),bytes=ref.bytes,sha256=ref.sha256),'ORIGINAL_IDENTITY_RETURN_EXACT')
            # Namespace/native/window interpretation stays at the caller COMMIT; only bytes shared.
            stage.unlink();self._events.append(dict(target=actual,kind=kind,schema_sha256=schema,policy=self.policy.ref(),shared=shared,source=candidates[0].payload.ref()if shared else None,fallback=fallback,atomic_fresh_create=True))
            return actual
        except Exception as exc:
            try:self._failure(path,stage,exc)
            except OSError as log_error:exc.add_note('FAILURE_RECEIPT_UNAVAILABLE:'+repr(log_error))
            raise
        finally:
            if left is not None:os.close(left)
            if right is not None:os.close(right)
