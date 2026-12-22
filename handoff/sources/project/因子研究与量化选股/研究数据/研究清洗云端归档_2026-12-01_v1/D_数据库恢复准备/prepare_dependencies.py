"""Metadata-only dependency handoff for A. No source table scan/hash or upload."""
import json,hashlib,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;ROOT=P.parents[3]
BOARD=ROOT/'因子研究与量化选股';STAGE=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收'
OLD=STAGE/'本地数据库查询层_v1';CURRENT=STAGE/'A_阶段5统一入口收尾_v1'
def j(p):return json.loads(Path(p).read_text())
def b(p):p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
plan=j(OLD/'registration_plan.json');catalog=j(CURRENT/'catalog.json');m=j(OLD/'manifest.json')
files={}
def add(p,role,sha=None,rows=None,hash_small=False):
 p=Path(p).resolve();s=p.stat()
 if not p.is_relative_to(ROOT):raise ValueError('outsideproject:'+str(p))
 x=files.setdefault(str(p),{'source_path':str(p),'project_relative_path':str(p.relative_to(ROOT)),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'roles':[],'sha256':None,'sha256_basis':'NOT_REHASHED_LARGE_FILE'})
 x['roles'].append(role)
 if rows is not None:x['footer_rows_from_bound_metadata']=rows
 if sha:x['sha256']=sha;x['sha256_basis']='REUSED_EXISTING_ACCEPTED_BINDING'
 if hash_small:
  if s.st_size>48*1024**2:raise ValueError('metadata hash bound')
  x['sha256']=b(p)['sha256'];x['sha256_basis']='CURRENT_SMALL_CODE_METADATA_HASH'
for x in m['outputs']:
 if Path(x['path']).name=='research_initial_development.duckdb':continue
 add(x['path'],'FROZEN_LEGACY_DB_PROGRAM_OR_EVIDENCE',x['sha256'])
add(OLD/'manifest.json','FROZEN_LEGACY_DB_MANIFEST',hash_small=True)
for t,f in plan['raw'].items():
 add(f['path'],'LEGACY_DB_RAW_ARCHIVE_NOT_TYPED',f['source_parquet_sha256_from_existing_audit'],f['rows'])
 add(f['audit']['path'],'RAW_PRIOR_AUDIT',f['audit']['sha256'])
for f in plan['typed_stock']['mapped']+[plan['typed_stock']['quarantine']]:add(f['path'],'LEGACY_TYPED_STOCKS_NO_OVERLAY_APPEND',rows=f['rows'])
for k in ['ordinary_overlay','preseparation']:
 f=plan['candidate_identity'][k];add(f['path'],'CANDIDATE_IDENTITY_NOT_EXTRA_FACTS',rows=f['rows'])
for ref in [plan['native_reference'],plan['dictionary_binding'],plan['typed_stock']['manifest'],plan['candidate_identity']['G2_acceptance'],plan['candidate_identity']['relations'],plan['A']['catalog_binding']]:add(ref['path'],'LEGACY_DB_SMALL_BINDING',ref['sha256'])
prod=Path(plan['A']['production_root'])
for t,e in plan['A']['cleaned'].items():
 add(e['state_binding']['path'],'PINNED_OLD4_STATE',e['state_binding']['sha256'])
 for part in e['committed_refs']:
  for k in ['facts','issues','qc']:add(prod/part[k]['path'],'PINNED_OLD4_'+k.upper(),part[k]['sha256'])
 for k in ['global_key_flags','global_key_qc']:add(prod/e[k]['path'],'PINNED_OLD4_'+k.upper(),e[k]['sha256'])
# Current full data files belong to A's single active whitelist, not a competing second inventory.
for path in CURRENT.glob('*.py'):add(path,'CURRENT_READER_ORIGINAL_CODE',hash_small=True)
for name in ['catalog.json','fields_303.json','guard_binding.json','delivery_manifest.json']:
 if (CURRENT/name).exists():add(CURRENT/name,'CURRENT_ENTRY_METADATA',hash_small=True)
add(catalog['G6_quality_registry']['path'],'CURRENT_ACTIVE_G6_COMPOSED_REGISTRY',catalog['G6_quality_registry']['sha256'])
receipt=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';add(receipt,'CURRENT_STAGE5_CONTROLLER_APPROVAL',hash_small=True)
code_roots=['全局公共清洗实现_v1','全局公共清洗有界扩展_v2','全局公共清洗多表扩展_v3','G6_追加衔接准备_v1','G6_holdings_final_generation_v1','G2_既有行情注册适配_v1','持仓零值粒度质量修复_v1/real_release_v1','持仓零值粒度质量修复_v1']
for folder in code_roots:
 for path in (STAGE/folder).glob('*.py'):add(path,'CURRENT_READER_DEPENDENCY_CODE',hash_small=True)
requests=[]
for t,e in catalog['tables'].items():
 requests.append({'table':t,'accepted_rows':e['rows'],'route':e['route'],'metadata_bindings':e['metadata_bindings'],'quality_directory':e['quality_directory'],'data_whitelist_owner':'A_有效数据归档','include':'committedfacts+effectivequality/errors/QC/globalkeys;also parentstate-validation sidecars evenifinactivequality','exclude':'uncommittedattempts/failedwrites;no globofallattempts','purpose':'latest14normalized restore,not implicitPIT/factorready'})
result={'version':'D.restore-dependencies.1','status':'PLAN_AND_EXPLICIT_DEPENDENCIES_READY_FOR_A','created_at_utc':datetime.now(timezone.utc).isoformat(),'original_project_root':str(ROOT),'legacy_db':b(OLD/'research.duckdb'),'legacy_scope':{'raw_tables':14,'raw_archive_rows':204844137,'typed_stock_rows':45635360,'early_cleaned_tables':list(plan['A']['cleaned']),'Decimal76_SQL_unsupported_columns':19,'all14typedSQL':False},'files':list(files.values()),'current_data_requests_to_A':requests,'current_catalog':b(CURRENT/'catalog.json'),'current_active_G6':catalog['G6_quality_registry'],'data_identity_policy':'projectrelativepath preserved;A deduplicatebysourcepath;retainfile bytes and nsmtime for frozen gates','required_A_handoff':'explicitfile inventory withsource_path/project_relative_path/bytes/mtime_ns/acceptedsha ifavailable;tar/archive checksum manifest and relative extraction layout','restore_plan':'restore_plan.json','no_upload':True}
(P/'dependency_manifest.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
(P/'restore_plan.json').write_text(json.dumps({'status':'DESIGN_PENDING_ACTUAL_RESTORE_PROOF','original_byte_archive':'Keepallfrozenprogram/DB/metadata bytes;singleDBalone insufficient','legacy_DB_rebuild':'Exportactualpersistedviews+smallmetatables,rehydrateviewpathsusingexplicitfilemap;newruntimeDBnotoverwrite original','current14':'UseAactivewhitelistandfrozenStage5Reader Arrowroute;originalcodekept;runtimepathmigrationderivationsmustbelabeledandhashlinked','separate_scopes':['Originalfrozenprogrambytesrestored','LegacyDBpinnedqueriesrestored','Current14Arrowdatareadability+currentG6overlay','NoallfieldsSQLclaim/noPIToruseguardadoptionclaim'],'actual_proof':'Independentrestoreroot,boundedrealprojections,newreadonlyDBreopen;exactDecimalguard+Arrowroute;no factors','software':'DuckDB2.0.1/Python3.12/PyArrow/Pandas/Numpy currentversionspinnedseparately;venvbinariesnotportable','large_IO':'NoCSVZIPscan,GBrehash,fullfactcopyorimportbyD;Asolepayloadpackager','layout':'Aexplicitmanifest authoritative;Dmapsoriginalprojectrelativepathsintorestoreroot;do notguesscompletionofAarchives','uploads':'Ddoesnotuploadorchangepermissions'},ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':result['status'],'explicit_files':len(files),'known_bytes':sum(x['bytes']for x in files.values()),'current_requests':len(requests),'output':str(P/'dependency_manifest.json')},ensure_ascii=False))
if __name__=='__main__':pass
