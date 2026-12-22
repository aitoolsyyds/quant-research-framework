from pathlib import Path
import json,hashlib,collections,shutil,datetime,os
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');R=ROOT/'因子研究与量化选股';S=R/'研究推进_2026-12-01/阶段5顺序数据验收';M=R/'中控/新中控接手_2026-12-01';O=Path(__file__).resolve().parent;A=S/'A_阶段5统一入口收尾_v1';DATA=R/'研究数据/Sharadar全历史_2026-12-01'
FILES={};EXT={};ISSUES=[];INPUTS={}
def hashbytes(b):return hashlib.sha256(b).hexdigest()
def load(p):
 p=Path(p);b=p.read_bytes();INPUTS[str(p)]={'sha256':hashbytes(b),'bytes':len(b)};return json.loads(b)
def dump(n,d):(O/n).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
def add(p,role,table=None,rows=None,fields=None,ref=None,ev=None):
 p=Path(p).resolve();assert p.is_relative_to(ROOT),str(p);st=p.stat();key=str(p)
 if p.is_relative_to(DATA/'clean') and p.suffix=='.parquet':
  EXT[key]={'source_path':key,'restore_relative_path':str(p.relative_to(ROOT)),'role':'ORIGINAL_STRING_PARQUET_ALREADY_ON_DRIVE','table':table,'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':ref.get('sha256') if ref else None,'checksum_evidence':ev,'not_repacked':True};return
 if key in FILES:
  x=FILES[key]
  if table and table not in x['tables']:x['tables'].append(table)
  if role not in x['roles']:x['roles'].append(role)
  if ref and ref.get('sha256'):
   if x['sha256'] and x['sha256']!=ref['sha256']:raise RuntimeError('hash conflict '+key)
   x['sha256']=ref['sha256'];x['checksum_basis']='EXISTING_FROZEN_RECEIPT';x['checksum_evidence'].append(ev)
  return
 expected=ref or {}
 if expected.get('bytes') is not None and expected['bytes']!=st.st_size:raise RuntimeError('size drift '+key)
 if expected.get('mtime_ns') is not None and expected['mtime_ns']!=st.st_mtime_ns:raise RuntimeError('mtime drift '+key)
 prior=expected.get('sha256');basis='EXISTING_FROZEN_RECEIPT' if prior else 'NOT_PREVIOUSLY_HASHED_TO_BE_HASHED_DURING_PACK_STREAM'
 if p.suffix not in ['.parquet','.duckdb','.zip','.gz'] and st.st_size<64*1024**2:
  actual=hashbytes(p.read_bytes())
  if prior and actual!=prior:raise RuntimeError('metadata digest drift '+key)
  prior=actual;basis='EXISTING_FROZEN_RECEIPT_RECHECKED_SMALL_METADATA' if expected.get('sha256') else 'NEW_SMALL_METADATA_HASH'
 FILES[key]={'source_path':key,'restore_relative_path':str(p.relative_to(ROOT)),'roles':[role],'tables':[table] if table else [],'rows':rows,'field_count':fields,'row_count_basis':'committed receipt/descriptor facts count' if rows is not None else 'not asserted for metadata/heterogeneous sidecars','bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':prior,'checksum_basis':basis,'checksum_evidence':[ev] if ev else [],'depends_on':[ev] if ev else [],'classification':'RESTRICTED_VENDOR_DERIVED' if table or p.suffix in ['.parquet','.csv'] else 'PROJECT_CODE_CONTRACT_OR_ACCEPTANCE_METADATA'}
def bound(b,role,table=None,root=None,rows=None,fields=None,ev=None):
 p=Path(b['path']);p=p if p.is_absolute() else Path(root)/p;add(p,role,table,rows,fields,b,ev)
def refs(d,role,ev,table=None):
 if isinstance(d,dict):
  if 'path'in d and isinstance(d['path'],str) and d['path'].startswith(str(ROOT)) and ('sha256'in d or 'bytes'in d):
   p=Path(d['path'])
   if p.is_file():bound(d,role,table,ev=ev)
   return
  for v in d.values():refs(v,role,ev,table)
 elif isinstance(d,list):
  for v in d:refs(v,role,ev,table)
# Scope context is snapshotted, never modify controller status.
(O/'context').mkdir(exist_ok=True)
for f in ['推进状态.json','阶段5总体中控验收_v1.json','Drive最新清洗与数据库归档核查_v1.json','研究暂停与恢复入口_当前.json']:
 p=O/'context'/f
 if not p.exists():p.write_bytes((M/f).read_bytes())
 load(p)
receipt=load(M/'阶段5总体中控验收_v1.json');cat=load(A/'catalog.json');assert receipt['normalized_rows']==cat['source_total_rows']==204844137
add(M/'阶段5总体中控验收_v1.json','stage5_acceptance',ev='explicit current stage5 receipt')
# Current A delivery only; input evidence metadata (not unbounded recursively referenced history).
delivery=load(A/'delivery_manifest.json')
for b in delivery['files']:bound(b,'current_unified_reader_contract',ev=str(A/'delivery_manifest.json'))
ai=load(A/'input_manifest.json')
for b in ai['inputs']:
 if Path(b['path']).suffix in ['.json','.py','.md','.csv']:bound(b,'current_unified_input_evidence',ev=str(A/'input_manifest.json'))
# Generic frozen runtime import closure, chosen explicit modules only (no whole repository).
modules={
 '全局公共清洗实现_v1':['kernel.py','storage.py','schema_config.py'],
 '全局公共清洗有界扩展_v2':['legacy.py','source.py','bounded_kernel.py','bounded_store.py','key_qc.py','public_api.py'],
 '全局公共清洗多表扩展_v3':['common.py','unified_reader.py'],
 'G6_追加衔接准备_v1':['common_next.py','generation_reader.py'],
 '持仓零值粒度质量修复_v1/real_release_v1':['common_repair.py'],
 '持仓零值粒度质量修复_v1':['proposed_resolution.py'],
 'G2_既有行情注册适配_v1':['legacy_stocks.py']}
for directory,names in modules.items():
 for name in names:add(S/directory/name,'runtime_module',ev='explicit Python import dependency')
for p in [S/'全局公共清洗实现_v1/production/config.json',S/'全局公共清洗实现_v1/production/catalog.json',S/'全局公共清洗有界扩展_v2/production/catalog.json',S/'全局公共清洗多表扩展_v3/production/catalog.json']:
 add(p,'reader_root_catalog',ev='runtime table route')
g6path=Path(cat['G6_quality_registry']['path']);bound(cat['G6_quality_registry'],'active_G6_quality_registry',ev=str(A/'catalog.json'));g6=load(g6path)
# G1 + G3/G4/G5 complete committed whitelist; G6 select ACTIVE quality only.
summary=[];historical_ignored=[]
for table,e in cat['tables'].items():
 assert e['status']=='COMPLETE'
 summary.append({'table':table,'rows':e['rows'],'source_fields':e['source_fields'],'quality_version':e['quality_version'],'route':e['route']})
 for b in e['metadata_bindings']:bound(b,'table_route_metadata',table,ev=str(A/'catalog.json'))
 bound(e['controller_receipt'],'table_controller_acceptance',table,ev=str(A/'catalog.json'))
 if table=='stocks':continue
 if table in ['descriptions','tickers','metrics','sp500']:
  root=S/'全局公共清洗实现_v1/production';statepath=root/'tables'/table/'state.json';spec=load(root/'config.json')[table]
 else:
  root=S/'全局公共清洗有界扩展_v2/production' if table=='fundamentals' else S/'全局公共清洗多表扩展_v3/production/tables'/table;statepath=root/'state.json';spec=load(root/'spec.json')
 state=load(statepath);assert state['status']=='COMPLETE' and sum(p['rows'] for p in state['committed_parts'])==e['rows']
 add(spec['source_path'],'external_source_for_raw_resolver',table,ref={'sha256':spec['source_file_id']},ev=str(root/'config.json') if 'config' in str(root) else str(statepath))
 # Exact G6 compositions need live metadata and snapshots, not legacy invalid field quality as current.
 if table in g6['tables']:
  ge=g6['tables'][table]
  for k in ['live_state','live_spec','state_snapshot','spec_snapshot']:bound(ge[k],'active_G6_generation_metadata',table,ev=str(g6path))
  assert len(ge['parts'])==len(state['committed_parts'])
  for part,oldpart in zip(ge['parts'],state['committed_parts']):
   assert part['part_id']==oldpart['part_id']
   for k in ['facts','quality','errors','qc','row_masks']:
    if part.get(k):bound(part[k],'facts' if k=='facts' else 'active_quality_'+k,table,rows=oldpart['rows'] if k=='facts' else None,fields=e['source_fields'] if k=='facts' else None,ev=str(g6path))
   bound(oldpart['keys'],'key_projection',table,root=root,ev=str(statepath))
   if part['quality_origin']=='LEGACY_PREFIX_ZERO_CORRECTION':
    for k in ['quality','errors','qc']:historical_ignored.append({'path':str(root/oldpart[k]['path']),'table':table,'reason':'superseded prefix quality; preserved only historical metadata ref, not active input'})
 else:
  for part in state['committed_parts']:
   for k in ['facts','quality','errors','qc','keys','issues']:
    if k in part:bound(part[k],k,table,root=root,rows=part['rows'] if k=='facts' else None,fields=e['source_fields'] if k=='facts' else None,ev=str(statepath))
 for k in ['global_key_flags','global_key_qc']:
  if k in state:bound(state[k],k,table,root=root,ev=str(statepath))
 # Preserve raw-source assumptions/clock and field contract, not other historical attempts.
 if spec.get('domain_contract') and Path(spec['domain_contract']).is_file():add(spec['domain_contract'],'field_domain_contract',table,ev=str(root/'spec.json'))
# Stocks uses65 typed+quarantine parts, existing identity supplement and source pointer.
descpath=S/'G2_既有行情注册适配_v1/source_descriptor.json';desc=load(descpath);add(descpath,'stocks_descriptor','stocks',ev=str(A/'catalog.json'))
for p in desc['parts']:bound(p,'facts','stocks',rows=p['rows'],fields=10,ev=str(descpath))
refs(desc['bindings'],'stocks_binding_dependency',str(descpath),'stocks')
add(desc['overlay_identity'],'identity_overlay','stocks',ev=str(descpath));add(desc['preunit_candidates'],'preunit_identity_candidates','stocks',ev=str(descpath))
add(desc['source']['source_path'],'external_source_for_raw_resolver','stocks',ref={'sha256':desc['source']['source_file_id']},ev=str(descpath))
storemanifest=Path(desc['bindings']['B_store_manifest']['path']);store=load(storemanifest)
add(store['security_index'],'security_row_index','stocks',ev=str(storemanifest))
for k in ['source_master','calendar']:bound(store[k],'stocks_identity_or_calendar_contract','stocks',ev=str(storemanifest))
# Guard and roles current effective entry.
guard=load(A/'guard_binding.json');refs(guard,'current_use_guard',str(A/'guard_binding.json'))
rb=load(guard['release_bindings']['path']);refs(rb['inputs'],'guard_input_contract',guard['release_bindings']['path'])
# Source chain references original Drive packages rather than repackaging old raw/string layer.
packages=load(DATA/'package_manifest.json');cloud=load(O/'context/Drive最新清洗与数据库归档核查_v1.json');cloud_byname={x['name']:x for x in cloud['verified_old_cloud_archives']}
external_packages=[]
for pkg in packages:
 e=cloud_byname[pkg['name']];assert e['bytes']==pkg['bytes'];external_packages.append({'Drive_file_id':e['id'],'name':pkg['name'],'bytes':pkg['bytes'],'sha256':pkg['sha256'],'checksum_evidence':str(DATA/'package_manifest.json'),'scope':'original ZIP' if '_raw.' in pkg['name'] else 'initial full-field string Parquet; NOT current typed14','not_reuploaded':True})
member_hash={str(DATA/m['path']):m['sha256'] for p in packages for m in p['members'] if m['path'].startswith('clean/')}
for k,v in EXT.items():
 if k in member_hash:
  if v['sha256'] and member_hash[k]!=v['sha256']:raise RuntimeError('source file hash-chain conflict '+k)
  v['sha256']=member_hash[k];v['checksum_evidence']=str(DATA/'package_manifest.json')+'#'+str(Path(k).relative_to(DATA));v['Drive_package']='Sharadar_FullHistory_20261201_clean.zip'
# Metadata/documents from original package are reused as external cloud dependency, source files not recopied.
add(DATA/'package_manifest.json','original_cloud_package_chain',ev='existing archive receipts')
# Integration with D waits for actual dependency manifest; no half-written file treated as accepted.
D=O.parent/'D_数据库恢复准备';d_candidates=[p for p in [D/'dependency_manifest.json',D/'dependencies.json',D/'restore_dependencies.json'] if p.exists()]
now=datetime.datetime.now(datetime.timezone.utc).isoformat();total=sum(x['bytes'] for x in FILES.values());disk=shutil.disk_usage(O)
closure={'schema_version':'current14-archive-closure.1','status':'FIRST_ROUND_CLOSURE_FOR_CONTROLLER_C_REVIEW','created_at_utc':now,'authorization':'archive preparation only; controller latest explicit scoped dispatch overrides paused research for archive only; no factor resume','project_root':str(ROOT),'rows':sum(t['rows'] for t in summary),'tables':14,'source_fields':sum(t['source_fields'] for t in summary),'table_summary':summary,'files':list(FILES.values()),'file_count':len(FILES),'current_bytes':total,'external_original_sources':list(EXT.values()),'external_cloud_packages':external_packages,'excluded_superseded_quality':historical_ignored,'selection':'current table state committed_parts + current G6 active generation + G2descriptor exact65; never directory attempts glob','research_tasks_still_paused':True,'D_database_dependency_status':{'directory':str(D),'actual_manifest_candidates':[str(p) for p in d_candidates],'status':'WAIT_D_FROZEN_DEPENDENCY_MANIFEST'},'no_GB_rehash_for_inventory':True,'issues':ISSUES}
assert closure['rows']==204844137 and closure['source_fields']==303
# Group archives by table/role. Container upper bound480MiB plus tar headers, maxchunk<=512MiB.
limit=480*1024**2;groups=collections.defaultdict(list)
for f in FILES.values():
 table=f['tables'][0] if len(f['tables'])==1 else 'shared'
 role='facts' if 'facts' in f['roles'] else 'quality_keys' if any(x in f['roles'] for x in ['quality','errors','qc','keys','issues','global_key_flags','global_key_qc','key_projection']) or any(x.startswith('active_quality_') for x in f['roles']) else 'contracts_runtime'
 groups[(table,role)].append(f)
plans=[]
for (table,role),files in sorted(groups.items()):
 bucket=[];size=0;part=1
 for f in sorted(files,key=lambda x:x['restore_relative_path']):
  cost=((f['bytes']+511)//512)*512+4096
  if size+cost>limit and bucket:
   plans.append({'package_id':f'{table}__{role}__{part:03d}','table':table,'role':role,'members':bucket,'estimated_tar_bytes_upper':size+10240});part+=1;bucket=[];size=0
  if cost>limit:raise RuntimeError('single member >480MiB requires separate bounded segmentation '+f['source_path'])
  bucket.append(f['source_path']);size+=cost
 if bucket:plans.append({'package_id':f'{table}__{role}__{part:03d}','table':table,'role':role,'members':bucket,'estimated_tar_bytes_upper':size+10240})
plan={'schema_version':'current14-package-plan.1','status':'FIRST_ROUND_PLAN_PENDING_C_REVIEW_BEFORE_BULK_PACK','format':'independent PAX tar, no compression (Parquet already compressed); source mtime_ns restored from manifest','private_payloads':'all data/table-derived metadata restricted vendor material; code-only separate classification; no external model input','member_root':'project-relative paths preserving existing layout','target_package_limit_bytes':512*1024**2,'planned_body_limit_bytes':limit,'packages':plans,'package_count':len(plans),'source_bytes':total,'estimated_package_bytes_upper':sum(p['estimated_tar_bytes_upper'] for p in plans),'disk_free_bytes':disk.free,'reserve_bytes':8*1024**3,'disk_preflight_pass':disk.free>sum(p['estimated_tar_bytes_upper'] for p in plans)+8*1024**3,'D_database_package':'separate D-owned frozen package integrated after actual manifest, no duplicate raw/typed copy','source_checks':'stat current vs frozen receipts at inventory; per-source stat before+after stream, existing SHA verified/new SHA computed during one packing stream','upload_owner':'B only; A no cloud calls/ACL changes'}
dump('closure_manifest.json',closure);dump('package_plan.json',plan);dump('inventory_inputs.json',INPUTS)
print(json.dumps({'files':len(FILES),'GiB':total/1024**3,'packages':len(plans),'free_GiB':disk.free/1024**3,'disk_pass':plan['disk_preflight_pass'],'unhashed_stream_pending':sum(x['sha256'] is None for x in FILES.values()),'current_rows':closure['rows'],'external_source_files':len(EXT),'excluded_old_quality_files':len(historical_ignored),'D_status':closure['D_database_dependency_status']['status']},ensure_ascii=False,indent=2))
