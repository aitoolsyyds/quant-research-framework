"""C independent fixed control metadata closure; no data archive bodies."""
from pathlib import Path
from collections import Counter
import json,hashlib,sys,ast,datetime
H=Path(__file__).resolve().parent;BASE=H.parent.parent;A=BASE/'A_有效数据归档';D=BASE/'D_数据库恢复准备';P=A/'recovery_control_v1';ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
load=lambda p:json.loads(Path(p).read_text())
proposal_path=P/'proposed_control_manifest.json';bind=sha(proposal_path);proposal=load(proposal_path);files={x['source_path']:x for x in proposal['files']};checks=[]
def check(name,ok,detail):checks.append({'check':name,'status':'PASS'if ok else'ISSUES','detail':detail})
check('107_unique',len(files)==len(proposal['files'])==107,len(files))
errs=[];hashed=0
for path,e in files.items():
 p=Path(path);b=p.read_bytes();hashed+=len(b)
 if (len(b),p.stat().st_mtime_ns,hashlib.sha256(b).hexdigest())!=(e['bytes'],e['mtime_ns'],e['sha256']):errs.append(path)
 rel=Path(e['restore_relative_path'])
 if rel.is_absolute()or'..'in rel.parts or ROOT/rel!=p or p.is_symlink()or p.suffix in {'.tar','.parquet','.duckdb','.zip','.pyc'}:errs.append('unsafe/payload '+path)
check('all107_source_stats_SHA_safe_metadata',not errs,{'errors':errs,'bytes_hashed':hashed})
check('declared_total_bytes',sum(f['bytes']for f in files.values())==proposal['total_member_bytes']==hashed,hashed)
check('small_package_estimate',proposal['estimated_tar_bytes_upper']<=80*1024**2,proposal['estimated_tar_bytes_upper'])
vm=load(A/'verifier/manifest.json');verifier=A/'verifier/restore_transport_v2.py';verifier_sha='8c138071fa46c2e43ec410a39e3ed72e6d8b43e815f52283aa455223e3919d2b'
needed={str(A/'verifier'/n)for n in vm['files']}|{str(A/'verifier/manifest.json')}
check('reviewed_verifier7files',needed.issubset(files)and sha(verifier)==proposal['verifier_code_sha256']==verifier_sha,{'members':len(needed),'sha256':sha(verifier)})
t=A/'transport_chunks_v1/transport_manifest.json';transport=load(t);tm={p['package_id']:p for p in transport['packages']};pins=load(P/'cli_pins_85.json');pinids=[p['package_id']for p in pins['packages']]
check('85_unique_CLI_pins',len(pinids)==len(set(pinids))==85 and set(pinids)==set(tm),len(pinids))
err=[]
for pin in pins['packages']:
 p=tm[pin['package_id']]
 pairs={'transport_manifest_sha256':sha(t),'original_receipt_sha256':p['original_receipt_sha256'],'original_tar_sha256':p['original_sha256'],'closure_sha256':p['closure_sha256']}
 for k,v in pairs.items():
  if pin[k]!=v:err.append((pin['package_id'],k))
 expected_paths={'verifier_project_relative':verifier,'transport_manifest_project_relative':t,'original_receipt_project_relative':Path(p['original_receipt_path'])}
 for k,v in expected_paths.items():
  path=ROOT/pin[k]
  if Path(pin[k]).is_absolute()or'..'in Path(pin[k]).parts or path!=v or str(path)not in files:err.append((pin['package_id'],k))
 rp=Path(p['original_receipt_path']);r=load(rp)
 if sha(rp)!=p['original_receipt_sha256']or(r['package_id'],r['sha256'],r['bytes'],r['closure_sha256'])!=(p['package_id'],p['original_sha256'],p['original_bytes'],p['closure_sha256']):err.append((pin['package_id'],'receiptdata'))
check('all85_exact_hashes_receipts_relative_paths',not err,err)
check('base_v2_closure_hashes',pins['D_migration_pins']['A_closure_manifest_sha256']==sha(A/'closure_manifest_v2.json') and all(p['closure_sha256']in {sha(A/'closure_manifest.json'),sha(A/'closure_manifest_v2.json')}for p in tm.values()),pins['D_migration_pins'])
refs=load(P/'external_archive_references.json');closure=load(A/'closure_manifest_v2.json');check('external2packages_id_size_sha_preserved',refs['original_raw_and_string_packages']==closure['external_cloud_packages'],refs['original_raw_and_string_packages'])
clean=next(p for p in refs['original_raw_and_string_packages']if '_clean.zip'in p['name']);ext=closure['external_original_sources'];check('all14_string_sources_external_cleanZIP',len(ext)==14 and all(p['Drive_package']==clean['name']and len(p['sha256'])==64 for p in ext),{'source_count':len(ext),'cleanZIP':clean})
runtime=load(A/'D_restore_runtime_v1/runtime_delivery.json');rr=refs['D_runtime_supplement'];check('D_runtime_version_exact',rr['sha256']==runtime['sha256']and rr['bytes']==runtime['bytes']and str(ROOT/rr['receipt_project_relative'])in files,rr)
imports=set()
for node in ast.walk(ast.parse(verifier.read_text())):
 if isinstance(node,ast.Import):imports.update(a.name.split('.')[0]for a in node.names)
 elif isinstance(node,ast.ImportFrom)and node.module:imports.add(node.module.split('.')[0])
env=load(P/'environment_notes.json');check('stdlib_and_D_environment',imports.issubset(sys.stdlib_module_names)and sorted(imports)==env['verifier_imports']and env['D_environment_separate']==load(D/'environment.json'),{'imports':sorted(imports),'D_environment':env['D_environment_separate']})
check('no_missing_static_control_refs',all(str(A/n)in files for n in ['closure_manifest.json','closure_manifest_v2.json','package_plan.json','package_plan_v2.json','nonfacts_generation_v1/all85_delivery.json','D_restore_runtime_v1/runtime_delivery.json','D_restore_runtime_v1/D_restore_runtime_v1.json','D_restore_runtime_v1/manifest.json']),True)
check('source_proposal_still_same',sha(proposal_path)==bind,bind)
issues=[c for c in checks if c['status']!='PASS']
r={'status':'PASS_FIXED107_CONTROL_PLAN_FOR_CONTROLLER_PACK_RELEASE'if not issues else'ISSUES','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'proposed_control_manifest_sha256':bind,'verifier_sha256':verifier_sha,'files':107,'member_bytes':hashed,'checks':checks,'issues':issues,'eligible_for_local_pack':'exact107filesonly; include finalfixedproposal/receipt externally as controller decides; finalactualtarrequiresaudit','scope':'Control metadata/code and knownexternaldependencies only; not allcloudrestoration complete.','remaining_use_gates':['Bcloud provenance is separate; verifier receipts deliberately actual_cloud_origin_verifiedFalse','Fixedv2supportsoriginal85only; externalcleanZIP14raw andD_runtime supplement need separately pinned verification/extraction flow','D full4569 gate remains; partial receipt cannotstandinfor all14tabledata','Controlbundle ownSHA must be pinned independently before executing its enclosedscript; no sourcepath fallback','Finalcontroltar not yet built/uploaded at this review'],'source_payload_reads':0}
(H/'control_plan_review.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:r[k]for k in ['status','proposed_control_manifest_sha256','verifier_sha256','files','member_bytes','issues']},ensure_ascii=False,indent=2))
