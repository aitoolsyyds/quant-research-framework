"""Independent current-parts and package-plan audit; metadata/stat only, no data body."""
from pathlib import Path
from collections import Counter
import ast, hashlib, json, sys, time

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究')
STAGE = ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收'
HERE = Path(__file__).resolve().parent
A = HERE.parent/'A_有效数据归档'
checks, bindings = [], {}
started = time.monotonic()

def load(path):
    path = Path(path)
    body = path.read_bytes()
    bindings[str(path)] = {'bytes':len(body), 'sha256':hashlib.sha256(body).hexdigest()}
    return json.loads(body)

def check(name, passed, detail):
    checks.append({'check':name, 'status':'PASS' if passed else 'ISSUES', 'detail':detail})

closure = load(A/'closure_manifest_v2.json')
plan = load(A/'package_plan_v2.json')
cat = load(STAGE/'A_阶段5统一入口收尾_v1/catalog.json')
files = {f['source_path']:f for f in closure['files']}
check('unique_file_paths',len(files)==len(closure['files']),len(files))
expected_scope = {t:(e['rows'],e['source_fields'],e['route'],e['quality_version']) for t,e in cat['tables'].items()}
actual_scope = {e['table']:(e['rows'],e['source_fields'],e['route'],e['quality_version']) for e in closure['table_summary']}
check('14_table_scope', actual_scope==expected_scope and sum(v[0] for v in expected_scope.values())==204844137 and sum(v[1] for v in expected_scope.values())==303, actual_scope)
stat_errors=[]; small_hash_errors=[]; small_bytes=0; unresolved_hashes=[]
for p,f in files.items():
    path=Path(p)
    st=path.stat()
    if st.st_size!=f['bytes'] or st.st_mtime_ns!=f['mtime_ns']:
        stat_errors.append(p)
    if path.suffix not in {'.parquet','.duckdb','.zip','.gz'} and st.st_size<16*1024**2:
        b=path.read_bytes();small_bytes+=len(b)
        if hashlib.sha256(b).hexdigest()!=f['sha256']:small_hash_errors.append(p)
    if f['sha256'] is None:unresolved_hashes.append(p)
check('all_file_size_mtime',not stat_errors,stat_errors)
check('small_metadata_digest',not small_hash_errors,{'errors':small_hash_errors,'bytes_hashed':small_bytes,'large_file_body_reads':0})
required={}; expected_parts={}; g6=load(cat['G6_quality_registry']['path'])
def require(bound,root,reason):
    p=Path(bound['path']);p=p if p.is_absolute() else root/p
    p=str(p.resolve());required[p]=reason
    if p in files:
        f=files[p]
        if bound.get('sha256') and f['sha256']!=bound['sha256']:
            check('reference_sha_'+p,False,reason)
        if bound.get('bytes') is not None and f['bytes']!=bound['bytes']:
            check('reference_bytes_'+p,False,reason)
for t,e in cat['tables'].items():
    if t=='stocks':
        desc=load(STAGE/'G2_既有行情注册适配_v1/source_descriptor.json')
        expected_parts[t]=len(desc['parts'])
        check('stocks_source_denominator',len(desc['parts'])==65 and sum(p['rows'] for p in desc['parts'])==e['rows'] and desc['overlay_identity_rows']==1234 and desc['preunit_unresolved_rows']==55,{'parts':len(desc['parts']),'overlay':desc['overlay_identity_rows'],'preunit':desc['preunit_unresolved_rows']})
        for b in desc['parts']:require(b,STAGE,'stocks original64+quarantine facts')
        for k in ['overlay_identity','preunit_candidates']:required[str(Path(desc[k]).resolve())]='identity supplement not appended facts'
        continue
    root = (STAGE/'全局公共清洗实现_v1/production' if t in {'descriptions','tickers','metrics','sp500'} else STAGE/'全局公共清洗有界扩展_v2/production' if t=='fundamentals' else STAGE/'全局公共清洗多表扩展_v3/production/tables'/t)
    sp=root/'tables'/t/'state.json' if t in {'descriptions','tickers','metrics','sp500'} else root/'state.json'
    state=load(sp);parts=state['committed_parts'];expected_parts[t]=len(parts)
    check('committed_rows_'+t,state['status']=='COMPLETE' and sum(p['rows'] for p in parts)==e['rows'],{'parts':len(parts),'rows':sum(p['rows'] for p in parts)})
    for p in parts:
        for k in ['facts','keys','issues']:
            if k in p:require(p[k],root,t+':committed '+k)
        if True:  # G6 calls base.whitelist; parent sidecars are validation dependencies.
            for k in ['quality','errors','qc']:
                if k in p:require(p[k],root,t+':committed '+k)
    for k in ['global_key_flags','global_key_qc']:
        if k in state:require(state[k],root,t+':global '+k)
    if t in g6['tables']:
        ge=g6['tables'][t]
        check('G6_part_ids_'+t,[p['part_id'] for p in parts]==[p['part_id'] for p in ge['parts']],len(parts))
        for k in ['live_state','live_spec','state_snapshot','spec_snapshot']:require(ge[k],root,t+':generation '+k)
        for p in ge['parts']:
            for k in ['facts','quality','errors','qc','row_masks']:
                if p.get(k):require(p[k],root,t+':ACTIVE G6 '+k)
missing=sorted(set(required)-set(files))
check('all_current_facts_keys_quality_QC',not missing,{'expected_unique_files':len(required),'missing':missing,'parts_by_table':expected_parts})
old={e['path'] for e in closure['non_effective_legacy_quality']}
check('superseded_G6_quality_validation_only',len(old)==15 and old.issubset(files) and all(files[p]['roles']==['HISTORICAL_VALIDATION_ONLY'] and files[p]['rows'] is None for p in old),{'historical_validation_files':len(old),'roles':[files[p]['roles'] for p in sorted(old)]})
facts_count=Counter()
facts_rows=Counter()
for f in files.values():
    if 'facts' in f['roles']:
        for t in f['tables']:
            facts_count[t]+=1;facts_rows[t]+=f['rows'] or 0
check('facts_role_no_extra_failed_attempt',dict(facts_count)==expected_parts and dict(facts_rows)=={t:e['rows'] for t,e in cat['tables'].items()},{'parts':dict(facts_count),'rows':dict(facts_rows)})
members=[m for p in plan['packages'] for m in p['members']]
check('package_members_exactly_once',Counter(members)==Counter(files.keys()),{'members':len(members),'packages':len(plan['packages']),'missing':sorted(set(files)-set(members)),'extra':sorted(set(members)-set(files))})
unsafe=[p for p,f in files.items() if Path(f['restore_relative_path']).is_absolute() or '..' in Path(f['restore_relative_path']).parts or (ROOT/f['restore_relative_path']).resolve()!=Path(p)]
check('restore_relative_paths_safe',not unsafe,unsafe)
check('all_package_estimates_bounded',all(p['estimated_tar_bytes_upper']<=512*1024**2 for p in plan['packages']),{'max_estimate':max(p['estimated_tar_bytes_upper'] for p in plan['packages']),'producer_final_tar_size_verification_required':True})
# Look up imports against actual local directories; external Python packages are D's environment contract.
pyfiles=[Path(p) for p in files if p.endswith('.py')]
search_dirs={p.parent for p in pyfiles}
missing_imports=[];external=set()
for path in pyfiles:
    for node in ast.walk(ast.parse(path.read_text())):
        names=[a.name.split('.')[0] for a in node.names] if isinstance(node,ast.Import) else [node.module.split('.')[0]] if isinstance(node,ast.ImportFrom) and node.module else []
        for name in names:
            local=[d/(name+'.py') for d in search_dirs if (d/(name+'.py')).is_file()]
            if local and not any(str(x) in files for x in local):missing_imports.append({'from':str(path),'module':name,'candidates':[str(x) for x in local]})
            if not local and name not in sys.stdlib_module_names:external.add(name)
check('local_static_imports',not missing_imports,missing_imports)
# Keep pending conditions separate from observed failures.
report={'version':'C-independent-inventory-audit.3','status':'PASS_CURRENT_TYPED_WHITELIST_AND_PACKAGE_PLAN_PENDING_D_AND_ACTUAL_PACK','checks':checks,'issues':[c for c in checks if c['status']!='PASS'],'required_current_part_paths':required,'input_bindings':bindings,'hashes_pending_producer_single_pack_stream':unresolved_hashes,'external_python_dependencies':sorted(external),'pending':['D actual database/relocation/recovery manifest and runtime environment','Dynamic metadata path relocation and source mtime_ns; no old-root fallback','Original14 string source Parquets remain required external clean.zip dependency where accessed','Actual tar members/stat/digests and B cloud transport verification','Bounded isolated restored queries including finalG6 prefix correction and Arrow Decimal256'],'pack_decision':{'can_pack_existing_A_packages':len([p for p in plan['packages'] if p['role']=='facts']), 'can_pack_package_ids':[p['package_id'] for p in plan['packages'] if p['role']=='facts'], 'hold_roles':['quality_keys','contracts_runtime'],'scope':'immutable existing A member list only; a pack is not restore acceptance','must_wait_D':'D database/runtime/relocation integration plus any dependencies D adds; no approval of whole restore closure yet'},'large_body_reads':0,'elapsed_seconds':time.monotonic()-started}
if report['issues']:report['status']='ISSUES_INVENTORY_REVIEW'
(HERE/'A_v2_corrected_closure_review.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:report[k] for k in ['status','issues','external_python_dependencies','pack_decision','elapsed_seconds']},ensure_ascii=False,indent=2))
