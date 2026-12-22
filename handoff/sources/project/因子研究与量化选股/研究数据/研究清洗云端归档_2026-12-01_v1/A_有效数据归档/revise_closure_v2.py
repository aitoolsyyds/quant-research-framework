from pathlib import Path
import json,hashlib,collections,shutil
O=Path(__file__).resolve().parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');S=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收';D=O.parent/'D_数据库恢复准备';C=O.parent/'C_独立归档复核'
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(n,x):(O/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
base=load(O/'closure_manifest.json');bp=load(O/'package_plan.json');dep=load(D/'dependency_manifest.json');old={e['source_path']:e for e in base['files']};new={};raw=[]
def add(p,roles,ref,table=None,evidence=None):
 p=Path(p).resolve();st=p.stat();assert p.is_relative_to(ROOT)
 if str(p) in old:return
 if st.st_size!=ref['bytes'] or ('mtime_ns'in ref and st.st_mtime_ns!=ref['mtime_ns']):raise RuntimeError('dependency stat drift '+str(p))
 digest=ref.get('sha256')
 if p.suffix not in ['.parquet','.duckdb']:
  actual=sha(p)
  if digest and actual!=digest:raise RuntimeError('metadata checksum drift '+str(p))
  digest=actual
 new[str(p)]={'source_path':str(p),'restore_relative_path':str(p.relative_to(ROOT)),'roles':roles,'tables':[table] if table else [],'rows':None,'field_count':None,'row_count_basis':'historical validator or DB metadata, not additional canonical rows','bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':digest,'checksum_basis':'EXISTING_FROZEN_RECEIPT','checksum_evidence':[evidence],'depends_on':[evidence],'classification':'HISTORICAL_VALIDATION_NOT_ACTIVE' if 'HISTORICAL_VALIDATION_ONLY'in roles else 'DB_RESTORE_SUPPORT_NO_NEW_CANONICAL_ROWS'}
# Exactly15 parent-state validation files, use old committed hashes, never expose as current QC.
for table in ['holdings','holdings_ticker','holdings_investor']:
 root=S/'全局公共清洗多表扩展_v3/production/tables'/table;state=load(root/'state.json');ignored={x['path'] for x in base['excluded_superseded_quality'] if x['table']==table}
 for part in state['committed_parts']:
  for k in ['quality','errors','qc']:
   p=root/part[k]['path']
   if str(p) in ignored:add(p,['HISTORICAL_VALIDATION_ONLY'],part[k],table,str(root/'state.json')+'#'+part['part_id']+'/'+k)
assert sum('HISTORICAL_VALIDATION_ONLY' in x['roles'] for x in new.values())==15
for f in dep['files']:
 p=Path(f['source_path'])
 if 'LEGACY_DB_RAW_ARCHIVE_NOT_TYPED'in f['roles']:
  raw.append({'source_path':str(p),'bytes':f['bytes'],'sha256':f['sha256'],'action':'REUSE_EXTERNAL_EXISTING_DRIVE_CLEAN_ZIP_NO_DUPLICATE_PACK'});continue
 add(p,['D_DATABASE_RESTORE_DEPENDENCY'],f,evidence=str(D/'dependency_manifest.json'))
# Preserve snapshot of the actual first D dependency plan, never write D's directory.
(O/'context/D_dependency_manifest_v1.json').write_bytes((D/'dependency_manifest.json').read_bytes());(O/'context/D_restore_plan_v1.json').write_bytes((D/'restore_plan.json').read_bytes())
allfiles=list(old.values())+list(new.values());revision={**base,'schema_version':'current14-archive-closure.2','status':'V2_DEPENDENCY_CORRECTION_FOR_CONTROLLER_C_REVIEW','base_closure_sha256':sha(O/'closure_manifest.json'),'files':allfiles,'file_count':len(allfiles),'current_bytes':sum(x['bytes'] for x in allfiles),'excluded_superseded_quality':[],'non_effective_legacy_quality':[dict(x,archive_role='HISTORICAL_VALIDATION_ONLY',current_quality=False) for x in base['excluded_superseded_quality']],'dependency_increment_source_paths':list(new),'D_database_dependency_status':{'status':'FIRST_D_DEPENDENCY_INTEGRATED_FINAL_RUNTIME_PACKAGE_PENDING','path':str(D/'dependency_manifest.json'),'snapshot_sha256':sha(O/'context/D_dependency_manifest_v1.json'),'new_db_or_runtime_generated_files':'D still implementing restore proof, add only after frozen handoff'},'D_old_raw_dependencies_not_repacked':raw,'active_quality_unchanged':'G6-ALL-TABLES-COMPLETE-ZERO-SAFE-20261201','row_increment':0,'research_still_paused':True}
plans=[];groups=collections.defaultdict(list)
for e in new.values():groups[((e['tables'] or ['shared'])[0],'historical_validation' if 'HISTORICAL_VALIDATION_ONLY' in e['roles'] else 'DB_restore_support')].append(e)
for (table,role),items in sorted(groups.items()):
 size=sum(((e['bytes']+511)//512)*512+4096 for e in items)+10240;assert size<=480*1024**2
 plans.append({'package_id':f'v2_{table}__{role}__001','table':table,'role':role,'members':[e['source_path'] for e in items],'estimated_tar_bytes_upper':size})
plan={**bp,'schema_version':'current14-package-plan.2','status':'V2_INCREMENT_PENDING_C_D_REVIEW','base_plan_sha256':sha(O/'package_plan.json'),'packages':bp['packages']+plans,'package_count':len(bp['packages'])+len(plans),'new_packages':plans,'source_bytes':revision['current_bytes'],'existing81_members_unchanged':True,'reuse_existing_package_receipts_with_base_closure_sha256':sha(O/'closure_manifest.json'),'no_facts_repack':True,'quality_contract_upload':'WAIT_CONTROLLER_C_D','disk_free_bytes':shutil.disk_usage(O).free}
dump('closure_manifest_v2.json',revision);dump('package_plan_v2.json',plan);dump('dependency_increment_v2.json',{'new_files':list(new.values()),'new_file_count':len(new),'new_bytes':sum(e['bytes'] for e in new.values()),'historical_validation_only_files':15,'new_packages':plans,'D_external_raw':raw,'C_second_review':str(C/'A_second_round_review.json'),'base_immutable':{'closure':sha(O/'closure_manifest.json'),'plan':sha(O/'package_plan.json')},'new_current_rows':0})
print(json.dumps({'files':len(allfiles),'added_files':len(new),'added_MiB':sum(e['bytes'] for e in new.values())/1024**2,'packages':len(plan['packages']),'historical_validation':15,'D_raw_external':len(raw),'facts_repack':0},ensure_ascii=False))
