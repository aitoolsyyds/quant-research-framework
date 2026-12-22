"""Scope-owned private writer; frozen copied anchors, no global CAS or pilot."""
from pathlib import Path
import importlib.util,sys,os,json,stat,fcntl,uuid,shutil
V1=Path(__file__).resolve().parent.parent/'technical_private_publisher_candidate_v1'
s=importlib.util.spec_from_file_location('_publisher_v1_frozen',V1/'publisher.py');p=importlib.util.module_from_spec(s);sys.modules[s.name]=p;s.loader.exec_module(p)
KINDS=frozenset(['facts','contract','clock','path_refs','evidence_refs','envelope','shared'])
def save(path,obj):
    with Path(path).open('xb')as f:f.write(p.wire(obj));f.flush();os.fsync(f.fileno())
    return p.pin(Path(path)).ref()
def identity(path):
    s=Path(path).lstat();p.need(stat.S_ISREG(s.st_mode)or stat.S_ISDIR(s.st_mode),'REGULAR_OR_DIRECTORY');return dict(dev=s.st_dev,ino=s.st_ino,mode=stat.S_IMODE(s.st_mode))
def create_owner(root,plan_ref,writer):
    root=Path(root);p.need(root.is_absolute()and root==root.resolve()and type(writer)is str and bool(writer),'EXACT_ROOT_WRITER');plan=p.control(p.Pin.parse(plan_ref));p.need(set(plan)=={'scope','output_root','writer','publication_token'}and plan['output_root']==str(root)and plan['writer']==writer and plan['publication_token'],'EXACT_SCOPE_PLAN');root.mkdir();(root/'output').mkdir();save(root/'OWNER.json',dict(plan=plan_ref,scope=plan['scope'],writer=writer,publication_token=plan['publication_token'],root_identity=identity(root),output_identity=identity(root/'output')));return p.pin(root/'OWNER.json').ref()
def seal(path):os.chmod(path,0o444);return dict(pin=p.pin(path).ref(),identity=identity(path))
def freeze_copies(codec,folder,commit_ref,window,validator):
    """Copy only; caller must original-readback validate copied seven tables before sealing."""
    folder=Path(folder);folder.mkdir();old=p.control(p.Pin.parse(commit_ref));p.need(set(old['tables'])==KINDS,'EXACT7_NO_WINDOW_SHARING');refs={}
    for kind,ref in old['tables'].items():
        r=p.Pin.parse(ref);p.need(p.pin(Path(r.path))==r,'SOURCE_PIN');target=folder/(kind+'.parquet')
        with open(r.path,'rb')as src,target.open('xb')as dst:shutil.copyfileobj(src,dst,1<<20);dst.flush();os.fsync(dst.fileno())
        p.need(p.pin(target).sha256==r.sha256 and target.stat().st_ino!=Path(r.path).stat().st_ino,'NEW_COPY_NOT_HARDLINK');refs[kind]=p.pin(target).ref()
    policy=folder/'POLICY.json';save(policy,p.control(p.Pin.parse(old['publication_storage_profile'])));new=old|dict(tables=refs,publication_storage_profile=p.pin(policy).ref());validator(new,folder,window)
    cr=save(folder/'COMMIT.json',new);rr=save(folder/'READY.json',dict(blocks=[cr],origin='ORIGINAL_READER_VALIDATED_NEW_COPY_NOT_FACTOR_PRODUCTION'));blobs=[p.blob_from_published(codec,k,v,cr,rr,p.pin(policy).ref())for k,v in refs.items()];records=[seal(Path(r['path']))for r in list(refs.values())+[cr,rr,p.pin(policy).ref()]];manifest=save(folder/'CATALOGUE.json',dict(records=records,blobs=[dict(kind=b.kind,payload=b.payload.ref())for b in blobs],shared_window=False));os.chmod(folder/'CATALOGUE.json',0o444);return dict(manifest=manifest,identity=identity(folder/'CATALOGUE.json'),blobs=blobs)
class OwnedCodec(p.PublisherCodec):
    def __init__(self,codec,*,owner_ref,plan_ref,writer,catalogue,policy_ref,level=9):
        self.owner=p.Pin.parse(owner_ref);o=p.control(self.owner);plan=p.control(p.Pin.parse(plan_ref));self.owned=Path(self.owner.path).parent;p.need(o['plan']==plan_ref and o['writer']==writer==plan['writer']and o['scope']==plan['scope']and o['publication_token']==plan['publication_token']and plan['output_root']==str(self.owned),'OWNER_PLAN_WRITER_BINDING');p.need(identity(self.owned)==o['root_identity']and identity(self.owned/'output')==o['output_identity'],'EXACT_DIRECTORY_IDENTITY');self._owner_identity=o;self.cat=catalogue;self._check_catalogue();self.lease=os.open(self.owned/'WRITER.lock',os.O_CREAT|os.O_RDWR,0o600)
        try:fcntl.flock(self.lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BaseException:os.close(self.lease);raise
        try:super().__init__(codec,root=self.owned/'output',policy_ref=policy_ref,level=level,blobs=catalogue['blobs'])
        except BaseException:self.close();raise
    def _check_catalogue(self):
        p.need(identity(Path(self.cat['manifest']['path']))==self.cat['identity']and self.cat['identity']['mode']==0o444,'READONLY_CATALOGUE_IDENTITY');c=p.control(p.Pin.parse(self.cat['manifest']))
        for r in c['records']:
            p.need(identity(Path(r['pin']['path']))==r['identity']and r['identity']['mode']==0o444 and p.pin(Path(r['pin']['path'])).ref()==r['pin'],'READONLY_ANCHOR_IDENTITY_BYTES')
        p.need(not c['shared_window']and all(b.kind in KINDS for b in self.cat['blobs']),'SEVEN_TYPES_ONLY_NO_WINDOW')
    def write_parquet(self,path,table):
        p.need(self.lease is not None,'CLOSED_WRITER');p.need(p.control(self.owner)==self._owner_identity,'OWNER_RECORD_DRIFT');p.need(identity(self.owned)==self._owner_identity['root_identity']and identity(self.root)==self._owner_identity['output_identity'],'DIRECTORY_IDENTITY_DRIFT');self._check_catalogue();kind=self._kind(Path(path),table);
        if kind=='window':
            # Window stays independent; no catalogue or hardlink-to-anchor path.
            fresh=p.PublisherCodec(self._original,root=self.root,policy_ref=self.policy.ref(),level=self.level,blobs=());ref=fresh.write_parquet(path,table);p.need(not any(e['shared']for e in fresh.events),'WINDOW_NEVER_SHARED')
        else:ref=super().write_parquet(path,table)
        os.chmod(path,0o444);return ref
    def close(self):
        if getattr(self,'lease',None)is not None:fcntl.flock(self.lease,fcntl.LOCK_UN);os.close(self.lease);self.lease=None
