"""Strict archive-byte verifier + exact-member extraction receipt for D.
No receipt is created from existing files/hardlinks or mere presence of objects.
"""
from pathlib import Path,PurePosixPath
from decimal import Decimal
import json,hashlib,os,tarfile,tempfile,shutil,datetime,argparse,uuid
ACCEPTED_TRANSPORT_SHA='31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb'
BLOCK=4*1024**2

def sha_file(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  while b:=f.read(BLOCK):h.update(b)
 return h.hexdigest()
def read_pin(path,expected):
 b=Path(path).read_bytes()
 if hashlib.sha256(b).hexdigest()!=expected:raise ValueError('metadata SHA mismatch')
 return json.loads(b)
def relative_name(value):
 p=PurePosixPath(value)
 if not isinstance(value,str) or not value or p.is_absolute() or '..'in p.parts or str(p)!=value or '\\'in value:raise ValueError('unsafe/noncanonical member path')
 return value

def safe_target(root,rel):
 rel=relative_name(rel);target=root/rel
 # Reject symlinks in the output namespace; never import existing source links.
 cur=root
 if cur.is_symlink():raise ValueError('symlink project root')
 for part in PurePosixPath(rel).parts:
  cur=cur/part
  if cur.is_symlink():raise ValueError('symlink output ancestor')
 if not target.resolve().is_relative_to(root.resolve()):raise ValueError('path escapes project root')
 return target

def reconstruct(spec,objects_dir,out):
 chunks=spec.get('chunks')
 if chunks is None:
  o=spec['objects'][0];chunks=[{'index':1,'offset':0,'name':o['name'],'bytes':o['bytes'],'sha256':o['sha256']}]
 names=set();offset=0
 for i,c in enumerate(chunks,1):
  if c['index']!=i or c['offset']!=offset or c['name']in names or Path(c['name']).name!=c['name']:raise ValueError('chunk order/offset/duplicate name')
  p=objects_dir/c['name']
  if not p.is_file() or p.is_symlink() or p.stat().st_size!=c['bytes']:raise ValueError('missing/chunk size mismatch')
  names.add(c['name']);offset+=c['bytes']
 if offset!=spec['original_bytes']:raise ValueError('incomplete archive byte span')
 whole=hashlib.sha256()
 with out.open('xb') as w:
  for c in chunks:
   h=hashlib.sha256();n=0
   with (objects_dir/c['name']).open('rb') as f:
    while b:=f.read(BLOCK):h.update(b);whole.update(b);n+=len(b);w.write(b)
   if n!=c['bytes'] or h.hexdigest()!=c['sha256']:raise ValueError('chunk SHA/size mismatch')
  w.flush();os.fsync(w.fileno())
 if whole.hexdigest()!=spec['original_sha256']:raise ValueError('original tar SHA mismatch')
 return whole.hexdigest()

def verify_extract(*,manifest_path,manifest_sha,package_id,original_receipt,receipt_sha,objects_dir,project_root,output_receipt,work_dir):
 if manifest_sha!=ACCEPTED_TRANSPORT_SHA:raise ValueError('not the controller-accepted transport version')
 m=read_pin(manifest_path,manifest_sha);matches=[x for x in m['packages'] if x['package_id']==package_id]
 if len(matches)!=1:raise ValueError('unknown/duplicate package ID')
 p=matches[0]
 if receipt_sha!=p['original_receipt_sha256']:raise ValueError('original receipt pin not accepted by transport')
 r=read_pin(original_receipt,receipt_sha)
 if r['package_id']!=package_id or r['sha256']!=p['original_sha256'] or r['bytes']!=p['original_bytes'] or r['closure_sha256']!=p['closure_sha256']:raise ValueError('original package receipt binding mismatch')
 root=Path(project_root).absolute();out=Path(output_receipt)
 if root.is_symlink() or out.exists():raise ValueError('symlink root or existing receipt forbidden')
 root.mkdir(parents=True,exist_ok=True);root=root.resolve();expected={}
 for e in r['members']:
  rel=relative_name(e['restore_relative_path'])
  if rel in expected:raise ValueError('duplicate member in accepted original receipt')
  if type(e.get('mtime_ns'))is not int:raise ValueError('exact integer mtime_ns required')
  if len(e.get('sha256',''))!=64 or type(e.get('bytes'))is not int or e['bytes']<0:raise ValueError('invalid member digest/size')
  target=safe_target(root,rel)
  if target.exists():raise ValueError('existing output/hardlink is not verified extraction')
  expected[rel]=e
 work=Path(work_dir);work.mkdir(parents=True,exist_ok=True);attempt=Path(tempfile.mkdtemp(prefix=package_id+'_',dir=work));archive=attempt/'reassembled.tar';staging=attempt/'members';staging.mkdir();verified=[]
 # On any failure attempt is preserved, but no VERIFIED_EXTRACTION receipt issued.
 package_sha=reconstruct(p,Path(objects_dir),archive)
 with tarfile.open(archive,'r:') as tf:
  headers=tf.getmembers();names=[]
  for h in headers:
   rel=relative_name(h.name)
   if not h.isfile() or rel not in expected or rel in names:raise ValueError('unsafe/unknown/duplicate tar member')
   e=expected[rel]
   if h.size!=e['bytes']:raise ValueError('member size differs from accepted receipt')
   ns=Decimal(h.pax_headers.get('mtime',str(h.mtime)))*Decimal(10**9)
   if ns!=Decimal(e['mtime_ns']):raise ValueError('tar mtime differs from accepted exact nsmtime')
   names.append(rel)
  if set(names)!=set(expected) or len(names)!=len(expected):raise ValueError('tar member set incomplete')
  for h in headers:
   e=expected[h.name];dest=safe_target(staging,h.name);dest.parent.mkdir(parents=True,exist_ok=True);hasher=hashlib.sha256();n=0
   with tf.extractfile(h) as f,dest.open('xb') as w:
    while b:=f.read(BLOCK):hasher.update(b);n+=len(b);w.write(b)
    w.flush();os.fsync(w.fileno())
   if n!=e['bytes'] or hasher.hexdigest()!=e['sha256']:raise ValueError('member stream SHA/size mismatch')
   os.utime(dest,ns=(e['mtime_ns'],e['mtime_ns']),follow_symlinks=False);st=dest.stat()
   if st.st_mtime_ns!=e['mtime_ns'] or st.st_nlink!=1:raise ValueError('exact nsmtime restore or independent file failed')
   verified.append({'relative':h.name,'bytes':n,'sha256':hasher.hexdigest(),'mtime_ns':st.st_mtime_ns,'member_verified':True,'mtime_ns_verified':True,'package_id':package_id,'package_sha256':package_sha,'package_sha256_verified':True,'original_receipt_sha256':receipt_sha,'new_independent_file':True})
 # All members verified in staging before any receipt. Reject pre-existing target races.
 for e in verified:
  target=safe_target(root,e['relative'])
  if target.exists():raise ValueError('output conflict before commit')
 for e in verified:
  target=safe_target(root,e['relative']);target.parent.mkdir(parents=True,exist_ok=True)
  # Hardlink staging->target only as atomic no-overwrite promotion, then unlink staging.
  # Final st_nlink must equal1; no original source inode is ever linked/imported.
  stage=staging/e['relative'];os.link(stage,target,follow_symlinks=False);stage.unlink();st=target.stat()
  if(st.st_size,st.st_mtime_ns,st.st_nlink)!=(e['bytes'],e['mtime_ns'],1):raise ValueError('promoted file stat/mtime changed')
 receipt={'schema_version':'D-compatible-verified-extraction.2','status':'VERIFIED_EXTRACTION','project_root':str(root),'files':verified,'transport_manifest_sha256':manifest_sha,'verified_package_ids':[package_id],'verified_package_sha256':package_sha,'original_receipt_sha256':receipt_sha,'coverage':{'status':'PARTIAL_PACKAGE_SET','verified_package_count':1,'required_transport_package_count':len(m['packages']),'not_whole_D_dependency_acceptance':True},'actual_cloud_origin_verified':False,'provenance_scope':'ACTUAL_ARCHIVE_OBJECT_BYTES_AND_MEMBER_EXTRACTION_ONLY; no cloud download origin claim','no_existing_source_files_certified':True,'attempt':str(attempt),'created_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
 out.parent.mkdir(parents=True,exist_ok=True)
 with out.open('x') as f:json.dump(receipt,f,ensure_ascii=False,indent=2);f.write('\n')
 return receipt

def aggregate(receipt_pins,project_root,output_receipt):
 root=Path(project_root).resolve();files=[];seen=set();packages=set();package_hashes={};pins=[]
 for path,digest in receipt_pins:
  r=read_pin(path,digest)
  if r.get('status')!='VERIFIED_EXTRACTION' or r.get('transport_manifest_sha256')!=ACCEPTED_TRANSPORT_SHA or Path(r['project_root']).resolve()!=root:raise ValueError('unbound receipt/version/root')
  pins.append({'path':str(Path(path).resolve()),'sha256':digest})
  for e in r['files']:
   rel=relative_name(e['relative'])
   if rel in seen:raise ValueError('duplicate/conflicting receipt member')
   if not(e.get('member_verified')is True and e.get('package_sha256_verified')is True and e.get('mtime_ns_verified')is True and e.get('new_independent_file')is True):raise ValueError('not a v2 actual extraction')
   p=safe_target(root,rel);st=p.stat()
   if(st.st_size,st.st_mtime_ns,st.st_nlink)!=(e['bytes'],e['mtime_ns'],1) or sha_file(p)!=e['sha256']:raise ValueError('aggregated output changed/hardlinked')
   pkg=e['package_id']
   if pkg in package_hashes and package_hashes[pkg]!=e['package_sha256']:raise ValueError('package hash conflict')
   package_hashes[pkg]=e['package_sha256'];seen.add(rel);packages.add(pkg);files.append(e)
 result={'schema_version':'D-compatible-verified-extraction.2','status':'VERIFIED_EXTRACTION','project_root':str(root),'files':files,'transport_manifest_sha256':ACCEPTED_TRANSPORT_SHA,'verified_package_ids':sorted(packages),'coverage':{'status':'PARTIAL_UNTIL_D_FULL_DEPENDENCIES_PASS','verified_package_count':len(packages),'not_whole_D_dependency_acceptance':True},'input_receipt_pins':pins,'actual_cloud_origin_verified':False,'aggregation_reverified_output_bytes_and_mtime':True}
 with Path(output_receipt).open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 return result

def main():
 ap=argparse.ArgumentParser();sub=ap.add_subparsers(dest='action',required=True);p=sub.add_parser('extract')
 for a in ['transport-manifest','transport-manifest-sha256','package-id','original-receipt','original-receipt-sha256','objects-dir','project-root','output-receipt','work-dir']:p.add_argument('--'+a,required=True)
 p=sub.add_parser('aggregate');p.add_argument('--receipt',action='append',nargs=2,metavar=('PATH','SHA256'),required=True);p.add_argument('--project-root',required=True);p.add_argument('--output-receipt',required=True)
 a=ap.parse_args()
 if a.action=='extract':r=verify_extract(manifest_path=a.transport_manifest,manifest_sha=a.transport_manifest_sha256,package_id=a.package_id,original_receipt=a.original_receipt,receipt_sha=a.original_receipt_sha256,objects_dir=a.objects_dir,project_root=a.project_root,output_receipt=a.output_receipt,work_dir=a.work_dir)
 else:r=aggregate(a.receipt,a.project_root,a.output_receipt)
 print(json.dumps({'status':r['status'],'files':len(r['files']),'coverage':r['coverage'],'actual_cloud_origin_verified':False},ensure_ascii=False))
if __name__=='__main__':main()
