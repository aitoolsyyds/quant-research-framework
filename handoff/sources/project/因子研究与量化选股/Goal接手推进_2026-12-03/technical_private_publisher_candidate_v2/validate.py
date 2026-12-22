from guard import *
from concurrent.futures import ThreadPoolExecutor
import threading,resource
H=Path(__file__).resolve().parent;sys.path.insert(0,str(V1));from test_support import codec
G=H.parent;sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
c=codec();out=H/'actual_fixture';out.mkdir();source=json.loads((V1/'FUNCTIONAL_RESULT.json').read_text())['cases'][0];cr=source['outputs'][0];old=p.control(p.Pin.parse(cr));w=c.Window(c.table_from_pin(old['window'],'window',16<<20));reads=[]
def verify(commit,folder,window):
    keys,_=compact.read_committed(c,commit,folder,WireBook(c),window,absorb=True);p.need(len(keys)==old['keys'],'FULL_ORIGINAL_READBACK');reads.append(len(keys))
cat=freeze_copies(c,out/'catalogue',cr,w,verify)
root=out/'scope_root';plan=save(out/'PLAN.json',dict(scope=dict(bucket=0,year=2010,native=999999,block=0,kind='ARTIFICIAL_SCOPE_OWNERSHIP_FIXTURE_NOT_FACTOR_PILOT'),output_root=str(root),writer='native-fixture-one',publication_token=uuid.uuid4().hex));owner=create_owner(root,plan,'native-fixture-one');policy=cat['blobs'][0].policy.ref();checks=[]
def reject(name,fn):
    try:fn()
    except(Exception)as e:checks.append(dict(check=name,error=type(e).__name__,reason=str(e)));return
    raise AssertionError('DID_NOT_REJECT:'+name)
reject('wrong_writer',lambda:OwnedCodec(c,owner_ref=owner,plan_ref=plan,writer='other',catalogue=cat,policy_ref=policy))
a=OwnedCodec(c,owner_ref=owner,plan_ref=plan,writer='native-fixture-one',catalogue=cat,policy_ref=policy)
reject('second_writer_lease',lambda:OwnedCodec(c,owner_ref=owner,plan_ref=plan,writer='native-fixture-one',catalogue=cat,policy_ref=policy))
refs={}
for kind,ref in old['tables'].items():
    table=c.table_from_pin(ref,kind,128<<20)if kind in c.SCHEMAS else c.pq.read_table(ref['path'],use_threads=False)
    refs[kind]=a.write_parquet(a.root/(kind+'.parquet'),table)
new=old|dict(tables=refs,publication_storage_profile=policy);verify(new,a.root,w);save(a.root/'COMMIT.json',new);verify(json.loads((a.root/'COMMIT.json').read_text()),a.root,w)
p.need(all(e['shared']for e in a.events),'SEVEN_ACTUAL_SHARED');target=Path(refs['facts']['path']);reject('readonly_target_inplace',lambda:target.open('r+b'));reject('readonly_anchor_inplace',lambda:Path(cat['blobs'][0].payload.path).open('r+b'));reject('existing_target_refusal',lambda:a.write_parquet(target,c.pq.read_table(target,use_threads=False)))
# Exact root inode cannot be replaced then silently adopted.
oldroot=a.root;oldroot.rename(root/'preserved_output');oldroot.mkdir();reject('directory_replacement',lambda:a.write_parquet(oldroot/'facts.parquet',c.pq.read_table(target.with_name('facts.parquet')if target.exists()else root/'preserved_output/facts.parquet',use_threads=False)));oldroot.rmdir();(root/'preserved_output').rename(oldroot)
# Fresh target contention within the one admitted writer remains atomic.
table=c.pq.read_table(refs['facts']['path'],use_threads=False);barrier=threading.Barrier(2)
def race(_):
    barrier.wait()
    try:a.write_parquet(a.root/'race/facts.parquet',table);return 'OK'
    except FileExistsError:return 'EXISTS'
(a.root/'race').mkdir()
with ThreadPoolExecutor(2)as pool:race_result=sorted(pool.map(race,range(2)))
p.need(race_result==['EXISTS','OK'],'ATOMIC_RACE_ONE_WINNER');a.close()
# New process-equivalent lease reopening reads committed bytes, never overwrites.
b=OwnedCodec(c,owner_ref=owner,plan_ref=plan,writer='native-fixture-one',catalogue=cat,policy_ref=policy);verify(json.loads((b.root/'COMMIT.json').read_text()),b.root,w);reject('resume_existing_no_overwrite',lambda:b.write_parquet(Path(refs['facts']['path']),table));b.close()
result=dict(status='COPIED_READONLY_CATALOGUE_SCOPE_OWNER_LEASE_AND_RECOVERY_FIXTURES_PASSED',checks=checks,race=race_result,readback_keys=reads,old_source_commit=cr,old_commit_unchanged=p.pin(Path(cr['path'])).ref()==cr,catalogue=cat['manifest'],recorded_modes_inodes=p.control(p.Pin.parse(cat['manifest']))['records'],old_files_chmod_or_linked=False,factor_calls=0,pilot_started=False,peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss);save(H/'RESULT.json',result);print(json.dumps({k:result[k]for k in ['status','readback_keys','peak_rss','factor_calls','pilot_started']}))
