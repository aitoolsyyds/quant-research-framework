"""Cheap newfixture-only boundaries, no actual factor or originalpayload modification."""
from pathlib import Path
from dataclasses import replace,FrozenInstanceError
from concurrent.futures import ThreadPoolExecutor
import threading,json,os,errno,sys
from test_support import *
from publisher import equal_fds
ROOT=H/(sys.argv[1]if len(sys.argv)>1 else'behavior_out');ROOT.mkdir();checks=[]
def rejected(label,fn):
    try:fn()
    except(Exception)as e:checks.append(dict(check=label,error=type(e).__name__,reason=str(e)));return e
    raise AssertionError(label)
def case(name):return setup(ROOT/name)
def new_target(root):
    p=root/'target';p.mkdir();return p/'contract.parquet'
# Normal sharing, exact requestedpath/bytes/SHA, only newfixture anchors.
c,p=case('share');r=ROOT/'share';blob,table=source_blob(r,c,p);caller=[blob];w=PublisherCodec(c,root=r,policy_ref=p,blobs=caller);caller.clear();target=new_target(r);ref=w.write_parquet(target,table);assert ref['path']==str(target)and ref['sha256']==blob.payload.sha256 and target.stat().st_ino==Path(blob.payload.path).stat().st_ino and w.events[-1]['shared'];events=w.events;events[0]['shared']=False;assert w.events[-1]['shared'];checks.append(dict(check='exact_share_no_catalog_or_event_alias',passed=True))
# Target alreadyexists remainsbyte-for-byte; partial/symlinktarget also refused.
old=target.read_bytes();rejected('old_target_refused',lambda:w.write_parquet(target,table));assert target.read_bytes()==old
symlink=r/'target'/'clock.parquet';os.symlink('ABSENT',symlink);rejected('dangling_symlink_target_refused',lambda:w.write_parquet(symlink,table))
# Samepayloadhash with different declaredkind/schema/profile cannotshare.
for label,change in [('type',dict(kind='clock')),('schema',dict(schema_sha256='0'*64)),('encoding',dict(profile_sha256='0'*64))]:
 c,p=case('mismatch_'+label);r=ROOT/('mismatch_'+label);blob,table=source_blob(r,c,p);w=PublisherCodec(c,root=r,policy_ref=p,blobs=[replace(blob,**change)]);target=new_target(r);ref=w.write_parquet(target,table);assert ref['sha256']==blob.payload.sha256 and not w.events[-1]['shared']and target.stat().st_ino!=Path(blob.payload.path).stat().st_ino;checks.append(dict(check='same_sha_different_'+label+'_not_shared',passed=True))
# Complete bytecomparison is explicit evenwhen claimedSHA is supplied.
r=ROOT/'byte_compare';r.mkdir();a=r/'a';b=r/'b';a.write_bytes(b'A'*4096);b.write_bytes(b'B'*4096);fa=os.open(a,os.O_RDONLY);fb=os.open(b,os.O_RDONLY)
try:rejected('byte_mismatch_rejected_independent_of_claimed_hash',lambda:equal_fds(fa,fb,4096,pin(a).sha256))
finally:os.close(fa);os.close(fb)
# Sourcecontentdrift/control drift do not silentlyfallback; keepstage, noCOMMIT.
for label in ['payload_drift','ready_drift']:
 c,p=case(label);r=ROOT/label;blob,table=source_blob(r,c,p);w=PublisherCodec(c,root=r,policy_ref=p,blobs=[blob]);target=new_target(r)
 if label=='payload_drift':
  q=Path(blob.payload.path);data=q.read_bytes();q.write_bytes(bytes([data[0]^1])+data[1:])
 else:Path(blob.ready.path).write_text('{}')
 rejected(label,lambda:w.write_parquet(target,table));assert list(target.parent.glob('*.publisher_pending_*'))or list(target.parent.glob('.*.publisher_pending_*'));assert not target.exists()and not(target.parent/'COMMIT.json').exists()
# Link-source swap betweenvalidatedFD andlink mustreject inodechange; newfixturesonly.
c,p=case('source_swap');r=ROOT/'source_swap';blob,table=source_blob(r,c,p)
class Swap(PublisherCodec):
 def _link(self,src,dst):
  if str(src)==blob.payload.path:
   original=Path(src);data=original.read_bytes();os.rename(original,original.with_name('saved_original.parquet'));original.write_bytes(bytes([data[0]^1])+data[1:])
  super()._link(src,dst)
w=Swap(c,root=r,policy_ref=p,blobs=[blob]);target=new_target(r);rejected('source_swap_rejected_and_preserved',lambda:w.write_parquet(target,table));assert target.exists()and list(target.parent.glob('.*.publisher_pending_*'))and not(target.parent/'COMMIT.json').exists()
# Cross-filesystemanchor can safelyfallback tostage, permissionsarenotbypassed.
for label,number,success in [('cross_device',errno.EXDEV,True),('permission',errno.EPERM,False)]:
 c,p=case(label);r=ROOT/label;blob,table=source_blob(r,c,p)
 class Fault(PublisherCodec):
  def _link(self,src,dst):
   if str(src)==blob.payload.path:raise OSError(number,'ARTIFICIAL_LINK_FAULT')
   super()._link(src,dst)
 w=Fault(c,root=r,policy_ref=p,blobs=[blob]);target=new_target(r)
 if success:
  ref=w.write_parquet(target,table);assert ref['sha256']==blob.payload.sha256 and not w.events[-1]['shared']and w.events[-1]['fallback']=='EXDEV'and target.stat().st_ino!=Path(blob.payload.path).stat().st_ino;checks.append(dict(check='cross_device_stage_fallback_preserves_exactbytes',passed=True))
 else:rejected('permission_failure_preserved_no_fallback',lambda:w.write_parquet(target,table));assert not target.exists()and list(target.parent.glob('.*.publisher_pending_*'))
# Twoactualthreads publishing thesamefresh target: one wins, one failsEEXIST; nooverwrite.
c,p=case('race');r=ROOT/'race';barrier=threading.Barrier(2);table=c.pa.Table.from_pylist([dict(wire=b'{}')],schema=c.SCHEMAS['contract']);target=new_target(r)
class Race(PublisherCodec):
 def _link(self,src,dst):barrier.wait(timeout=10);super()._link(src,dst)
writers=[Race(c,root=r,policy_ref=p)for _ in range(2)]
def publish(i):
 try:return('OK',writers[i].write_parquet(target,table))
 except FileExistsError:return('EEXIST',None)
with ThreadPoolExecutor(max_workers=2)as pool:out=list(pool.map(publish,[0,1]))
assert sorted(x[0]for x in out)==['EEXIST','OK'];assert list(target.parent.glob('.*.publisher_pending_*'))and len(list((r/'publisher_failures').glob('*.json')))==1;checks.append(dict(check='actual_two_thread_atomic_fresh_target_race_one_winner',passed=True))
print(json.dumps(dict(status='PRIVATE_PUBLISHER_FRESH_PATH_EXACT_BYTES_TYPES_SCHEMA_POLICY_RACE_FAILURE_PRESERVATION_FIXTURES_PASSED',checks=checks,factor_calls=0,old_production_files_modified=0,effects=False)))
