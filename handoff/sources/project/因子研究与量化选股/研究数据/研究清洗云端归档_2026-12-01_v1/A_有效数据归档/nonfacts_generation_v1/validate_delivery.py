from pathlib import Path
import json,hashlib,collections,tarfile,subprocess,shutil
GEN=Path(__file__).resolve().parent;O=GEN.parent
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(n,d):(GEN/n).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
plan=load(O/'package_plan_v2.json');closure=load(O/'closure_manifest_v2.json');release=load(GEN/'v2_nonfact_pack_release.json');prod=load(GEN/'production_receipts.json');files={x['source_path']:x for x in closure['files']};base_sha=sha(O/'closure_manifest.json');v2_sha=sha(O/'closure_manifest_v2.json');checks=[]
def ck(n,c):checks.append({'name':n,'pass':bool(c)});assert c,n
ck('controller C release fixed version',release['reviewed_v2_closure_sha256']==v2_sha and release['reviewed_v2_plan_sha256']==sha(O/'package_plan_v2.json'))
ck('56 actual nonfacts exactly eligible',len(prod['packages'])==56 and {x['package_id'] for x in prod['packages']}=={x['package_id'] for x in release['eligible_for_local_pack']})
seen=[];packages=[];historical=[];acquired={}
for p in plan['packages']:
 rp=O/'packages'/(p['package_id']+'.json');r=load(rp);path=Path(r['path']);st=path.stat();binding=v2_sha if p['package_id'].startswith('v2_') else base_sha
 ck(p['package_id']+' closure/member/stat',r['closure_sha256']==binding and r['bytes']==st.st_size and r['bytes']<=512*1024**2 and [x['source_path'] for x in r['members']]==p['members'])
 with tarfile.open(path,'r:') as tf:
  members=[(m.name,m.size) for m in tf]
 ck(p['package_id']+' actual safe tar headers',members==[(files[k]['restore_relative_path'],files[k]['bytes']) for k in p['members']] and all(not Path(n).is_absolute() and '..' not in Path(n).parts for n,size in members))
 for m in r['members']:
  f=files[m['source_path']];s=Path(m['source_path']).stat();assert (s.st_size,s.st_mtime_ns)==(f['bytes'],f['mtime_ns'])
  assert f['sha256'] is None or m['sha256']==f['sha256']
  if 'HISTORICAL_VALIDATION_ONLY'in f['roles']:historical.append(m['source_path']);assert p['role']=='historical_validation'
  acquired[m['source_path']]={'sha256':m['sha256'],'bytes':m['bytes'],'evidence_receipt':str(rp),'original_checksum_basis':f['checksum_basis']}
 seen.extend(p['members']);packages.append({'package_id':p['package_id'],'path':str(path),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':r['sha256'],'receipt_path':str(rp),'receipt_sha256':sha(rp),'table':p['table'],'role':p['role'],'closure_sha256':binding,'upload_state':'A_HAS_NOT_UPLOADED','historical_validation_only':p['role']=='historical_validation'})
ck('4555 files exactly once no duplication',collections.Counter(seen)==collections.Counter(files.keys()) and len(seen)==4555)
ck('historical15 validation-only',len(historical)==15 and {x for x in historical}=={x['source_path'] for x in closure['files'] if 'HISTORICAL_VALIDATION_ONLY'in x['roles']})
ck('14 canonical rows remain204844137',closure['rows']==204844137 and closure['row_increment']==0 and closure['tables']==14 and closure['source_fields']==303)
ck('base81 v24 separate correct binding',sum(x['closure_sha256']==base_sha for x in packages)==81 and sum(x['closure_sha256']==v2_sha for x in packages)==4)
ck('no facts repackage',prod['facts_repack']==0 and sum(x['role']=='facts' for x in packages)==29)
# Prior delivered bytes remain unchanged; no historic metadata rewritten by continuation.
prior=load(O/'delivery_manifest.json')
ck('prior first-batch metadata immutable',all((O/k).stat().st_size==v['bytes'] and sha(O/k)==v['sha256'] for k,v in prior['metadata_files'].items()))
state=load(GEN/'run_state.json');ps=subprocess.run(['ps','-p',str(state['pid']),'-o','pid=,args='],capture_output=True)
ck('real process terminal',state['status']=='COMPLETE' and state['exit']==0 and not ps.stdout.strip())
dump('packed_source_checksums.json',acquired)
delivery={'version':'current14-all85-local-package-delivery.2','status':'LOCAL_PACKAGES_COMPLETE_PENDING_CONTROLLER_C_UPLOAD_RELEASE','packages':packages,'package_count':85,'source_files':4555,'source_bytes':sum(x['bytes'] for x in closure['files']),'archive_bytes':sum(x['bytes'] for x in packages),'new_nonfacts':prod['new'],'reused_nonfacts':prod['reused'],'facts_repack':0,'historical_validation_only_files':15,'active_quality':'G6-ALL-TABLES-COMPLETE-ZERO-SAFE-20261201','base_closure_sha256':base_sha,'v2_closure_sha256':v2_sha,'source_checksums_acquired':str(GEN/'packed_source_checksums.json'),'cloud_writes_by_A':0,'D_final_runtime_and_proof':'WAIT_SEPARATE_FROZEN_PACKAGE','whole_restore_acceptance':False,'disk_free_bytes':shutil.disk_usage(O).free,'last_pid':state['pid'],'actual_process_exit':0,'last_session':89136,'archive_scope_only':True,'facts_or_labels_computed':0}
dump('all85_delivery.json',delivery);dump('validation.json',{'status':'PASS_LOCAL_ARCHIVE_BINDINGS_AND_HEADER_COVERAGE_ONLY','checks':checks,'check_count':len(checks),'whole_archive_rehash':False,'payload_checksums':'computed during initial successful writer stream; not independently rehashed by this check','factor_runs':0,'current_source_stats_match':True})
print(json.dumps({k:delivery[k] for k in ['status','package_count','source_files','source_bytes','archive_bytes','new_nonfacts','reused_nonfacts','historical_validation_only_files','last_pid']},ensure_ascii=False));print('PASS checks',len(checks))
