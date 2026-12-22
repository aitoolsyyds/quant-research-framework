"""Path migration only. Reuse frozen readers; never convert/copy large fact bodies.

local-proof stages hardlinks; extracted mode uses the caller's extracted project root.
All original archive JSON/code/DB bytes remain untouched. Derived runtime JSON is
separately recorded. The rebuilt DB keeps the original pinned scope and SQL guards.
"""
import argparse,hashlib,json,os,shutil,sys
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
def read(p):return json.loads(Path(p).read_text())
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(p,x):Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def canon(x):return hashlib.sha256(json.dumps(x,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
def qi(x):return '"'+x.replace('"','""')+'"'
def paths(x,old,new,hashes):
 if isinstance(x,str):return hashes.get(x,x.replace(old,new))
 if isinstance(x,list):return [paths(v,old,new,hashes)for v in x]
 if isinstance(x,dict):return {k:paths(v,old,new,hashes)for k,v in x.items()}
 return x
def update_sizes(x,sizes):
 if isinstance(x,list):return [update_sizes(v,sizes)for v in x]
 if not isinstance(x,dict):return x
 z={k:update_sizes(v,sizes)for k,v in x.items()}
 if isinstance(z.get('path'),str) and z['path'] in sizes and 'bytes'in z:z['bytes']=sizes[z['path']]
 return z

def migrate_metadata(runtime,files,old):
 """Rebind metadata DAG, including canonical spec/config hashes. Fail on cycles.

 Original bytes are immutable in extracted source. No authenticity is claimed for
 derived hashes: the ledger links every migrated file back to the original hash.
 """
 original={};hashes={};sizes={};newroot=str(runtime)
 for f in files:
  rp=runtime/f['relative'];sizes[str(rp)]=rp.stat().st_size
  if rp.suffix=='.json':
   raw=rp.read_bytes()
   try:obj=json.loads(raw)
   except (ValueError,UnicodeError):continue
   original[str(rp)]=(raw,obj)
   hashes[hashlib.sha256(raw).hexdigest()]=hashlib.sha256(raw).hexdigest()
 encoded={}
 for iteration in range(80):
  nxt={};next_hashes=dict(hashes);next_sizes=dict(sizes)
  for name,(raw,obj)in original.items():
   value=update_sizes(paths(obj,old,newroot,hashes),sizes)
   data=raw if value==obj else (json.dumps(value,ensure_ascii=False,indent=2)+'\n').encode();nxt[name]=data
   next_hashes[hashlib.sha256(raw).hexdigest()]=hashlib.sha256(data).hexdigest()
   next_hashes[canon(obj)]=canon(value)
   # G1 config contains table-specific canonical spec hashes.
   if Path(name).name=='config.json' and isinstance(obj,dict):
    for k,v in obj.items():
     if isinstance(v,dict):next_hashes[canon(v)]=canon(value[k])
   next_sizes[name]=len(data)
  if nxt==encoded:break
  encoded=nxt;hashes=next_hashes;sizes=next_sizes
 else:raise RuntimeError('metadata dependency hashes did not converge; no runnable release')
 ledger=[]
 for name,data in encoded.items():
  rp=Path(name);raw=original[name][0]
  # Hardlinked source files must NEVER be written through a link.
  oldstat=rp.stat();rp.unlink();rp.write_bytes(data);os.utime(rp,ns=(oldstat.st_atime_ns,oldstat.st_mtime_ns))
  ledger.append({'relative':str(rp.relative_to(runtime)),'original_sha256':hashlib.sha256(raw).hexdigest(),'runtime_sha256':hashlib.sha256(data).hexdigest(),'bytes':len(data),'changed':raw!=data})
 return {'iterations':iteration+1,'files':ledger,'policy':'DERIVED_PATH_MIGRATION_NOT_NEW_SOURCE_OR_CLEANING_VERSION'}

def inventory(a,d):
 allfiles={}
 for f in a['files']+a['external_original_sources']:
  allfiles[f['source_path']]={'source':f['source_path'],'relative':f['restore_relative_path'],'bytes':f['bytes'],'mtime_ns':f.get('mtime_ns'),'sha256':f.get('sha256')}
 for f in d['files']:
  allfiles.setdefault(f['source_path'],{'source':f['source_path'],'relative':f['project_relative_path'],'bytes':f['bytes'],'mtime_ns':f['mtime_ns'],'sha256':f.get('sha256')})
 for f in read(P/'small_input_bindings.json')['files']:
  if f['source_path']in allfiles:
   current=allfiles[f['source_path']]
   if current['bytes']!=f['bytes']:raise RuntimeError('supplement size mismatch')
   if current.get('sha256')and current['sha256']!=f['sha256']:raise RuntimeError('supplement conflicts with accepted hash')
   current['sha256']=f['sha256']
 return sorted(allfiles.values(),key=lambda x:x['relative'])

def verify_input_set(files,source_root,local,receipt=None):
 """Hash small inputs BEFORE deriving metadata. Large cloud members need a pinned
 verifier receipt produced while extracting checksum-verified archive packages.
 This consumes no GB payload hashes in this program. Local proof is explicitly
 NOT a cloud corruption check.
 """
 if not local:
  if receipt is None or receipt.get('status')!='VERIFIED_EXTRACTION':raise RuntimeError('verified extraction receipt required')
  if Path(receipt['project_root']).resolve()!=source_root.resolve():raise RuntimeError('extraction root mismatch')
  member={x['relative']:x for x in receipt['files']}
 else:member={}
 count=0
 for f in files:
  rel=Path(f['relative'])
  if rel.is_absolute() or '..'in rel.parts:raise ValueError('unsafe archive relative path')
  src=Path(f['source'])if local else source_root/rel
  if not src.is_file()or src.stat().st_size!=f['bytes']:raise RuntimeError('missing or size changed: '+str(src))
  if src.suffix!='.parquet' or f['bytes']<=1024**2:
   if not f.get('sha256'):raise RuntimeError('small input lacks signed SHA256: '+str(src))
   if digest(src)!=f['sha256']:raise RuntimeError('input SHA256 mismatch BEFORE migration: '+str(src))
   count+=1
  elif not local:
   m=member.get(f['relative'],{})
   if not (m.get('member_verified')is True and m.get('package_sha256_verified')is True and m.get('bytes')==f['bytes'] and isinstance(m.get('sha256'),str) and len(m['sha256'])==64 and (not f.get('sha256')or m['sha256']==f['sha256']) and isinstance(m.get('package_sha256'),str) and len(m['package_sha256'])==64):raise RuntimeError('large member lacks matching verified package/member binding: '+str(src))
  if f.get('mtime_ns')is not None and src.stat().st_mtime_ns!=f['mtime_ns']:raise RuntimeError('source nsmtime not restored: '+str(src))
 return {'small_input_hashes_checked':count,'large_inputs':'LOCAL_PREACCEPTED_STATS_ONLY_NOT_CLOUD_CHECK'if local else'PINNED_EXTRACTION_RECEIPT_PACKAGE_AND_MEMBER_CHECKS'}

def stage(files,runtime,source_root,old,local,receipt=None):
 checks=verify_input_set(files,source_root,local,receipt)
 for f in files:
  rel=Path(f['relative'])
  if rel.is_absolute() or '..' in rel.parts:raise ValueError('unsafe archive relative path')
  dest=runtime/rel;src=Path(f['source'])if local else source_root/f['relative']
  if not src.is_file()or src.stat().st_size!=f['bytes']:raise RuntimeError('missing or size changed: '+str(src))
  dest.parent.mkdir(parents=True,exist_ok=True)
  if src.suffix not in {'.parquet','.duckdb'}:
   shutil.copy2(src,dest)
  else:
   # Local namespace proof: no GB copies. Extracted mode may also hardlink on
   # same filesystem; caller retains extracted immutable archive independently.
   os.link(src,dest)
  if f['mtime_ns']is not None and src.suffix not in {'.parquet','.duckdb'}:os.utime(dest,ns=(f['mtime_ns'],f['mtime_ns']))
 return checks

def rebuild(runtime,out,blueprint):
 import duckdb
 old=read(P/'dependency_manifest.json')['original_project_root'];new=str(runtime)
 with duckdb.connect(str(out))as c:
  c.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='1GB'")
  for schema in sorted({x['schema']for x in blueprint['tables']+blueprint['views']}):c.execute('CREATE SCHEMA IF NOT EXISTS '+qi(schema))
  for t in blueprint['tables']:
   name=qi(t['schema'])+'.'+qi(t['name']);c.execute('CREATE TABLE '+name+'('+','.join(qi(n)+' '+typ for n,typ in t['columns'])+')')
   rows=paths(t['rows'],old,new,{})
   if rows:c.executemany('INSERT INTO '+name+' VALUES ('+','.join('?'for _ in t['columns'])+')',rows)
  pending=blueprint['views'][:]
  while pending:
   failed=[];errors=[]
   for v in pending:
    try:c.execute(v['sql'].replace(old,new))
    except Exception as e:failed.append(v);errors.append(str(e))
   if len(failed)==len(pending):raise RuntimeError('unresolved frozen views: '+str(errors))
   pending=failed
  c.execute('CREATE SCHEMA restore')
  c.execute('CREATE TABLE restore.provenance(original_root VARCHAR,runtime_root VARCHAR,source_db_sha256 VARCHAR,scope VARCHAR)')
  c.execute('INSERT INTO restore.provenance VALUES (?,?,?,?)',[old,new,blueprint['source_db_sha256'],'LEGACY_PINNED_SCOPE_NOT_CURRENT14_TYPED_SQL'])
 return duckdb.__version__

def main():
 ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--a-manifest',type=Path,required=True);ap.add_argument('--output',type=Path,required=True);ap.add_argument('--extracted-project',type=Path);ap.add_argument('--local-proof',action='store_true');ap.add_argument('--duckdb-site',type=Path);ap.add_argument('--verified-extraction-receipt',type=Path);ap.add_argument('--receipt-sha256');ap.add_argument('--a-manifest-sha256');args=ap.parse_args()
 if args.duckdb_site:sys.path.append(str(args.duckdb_site.resolve()))
 if args.local_proof==bool(args.extracted_project):raise ValueError('exactly one of --local-proof or --extracted-project required')
 if not args.local_proof and (not args.verified_extraction_receipt or not args.receipt_sha256 or not args.a_manifest_sha256):raise RuntimeError('cloud extraction requires externally approved manifest/receipt SHA256 pins')
 if args.a_manifest_sha256 and digest(args.a_manifest)!=args.a_manifest_sha256:raise RuntimeError('A manifest hash mismatch')
 receipt=None
 if args.verified_extraction_receipt:
  if digest(args.verified_extraction_receipt)!=args.receipt_sha256:raise RuntimeError('extraction receipt hash mismatch')
  receipt=read(args.verified_extraction_receipt)
 out=args.output.resolve()
 if out.exists():raise FileExistsError('never reuse a restore attempt: '+str(out))
 out.mkdir(parents=True);dump(out/'state.json',{'status':'RESTORE_STARTED'})
 d=read(P/'dependency_manifest.json');a=read(args.a_manifest);files=inventory(a,d);runtime=out/'project';runtime.mkdir()
 try:
  input_checks=stage(files,runtime,args.extracted_project,d['original_project_root'],args.local_proof,receipt)
  # Preserve original DB separately; rebuilding never opens it for writes.
  oldrel=str(Path(d['legacy_db']['path']).relative_to(d['original_project_root']));shutil.copy2(runtime/oldrel,out/'original_research.duckdb')
  migration=migrate_metadata(runtime,files,d['original_project_root']);dump(out/'migration_ledger.json',migration)
  version=rebuild(runtime,out/'research.duckdb',read(P/'db_blueprint.json'))
  dump(out/'restore_receipt.json',{'status':'RESTORED_PENDING_QUERY_PROOF','mode':'LOCAL_HARDLINK_NAMESPACE_PROOF'if args.local_proof else 'FROM_EXTRACTED_PROJECT','files':len(files),'input_checks':input_checks,'extraction_receipt_sha256':args.receipt_sha256,'duckdb':version,'project_root':str(runtime),'database':str(out/'research.duckdb'),'original_database_sha256':digest(out/'original_research.duckdb'),'rebuilt_database_sha256':digest(out/'research.duckdb'),'A_manifest_sha256':digest(args.a_manifest),'D_dependency_sha256':digest(P/'dependency_manifest.json'),'no_factor_computation':True,'large_fact_hashes':0,'fact_staging':'HARDLINK_NO_BODY_COPY_IN_CURRENT_SCRIPT'})
  dump(out/'state.json',{'status':'RESTORED_PENDING_QUERY_PROOF'})
 except Exception as e:
  dump(out/'state.json',{'status':'FAILED_RETAINED','error':str(e)});raise
if __name__=='__main__':main()
