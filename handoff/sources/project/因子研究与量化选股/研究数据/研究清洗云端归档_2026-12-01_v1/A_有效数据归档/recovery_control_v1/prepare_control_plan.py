from pathlib import Path
import json,hashlib,sys,ast,collections,shutil
H=Path(__file__).resolve().parent;A=H.parent;D=A.parent/'D_数据库恢复准备';ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
entries={}
def add(p,role,why):
 p=Path(p).resolve();assert p.is_file() and p.is_relative_to(ROOT);assert not p.is_symlink();s=p.stat();assert s.st_size<80*1024**2
 if p.suffix in ['.tar','.parquet','.duckdb','.zip'] or 'site-packages'in p.parts or '__pycache__'in p.parts:raise ValueError('payload/binary not permitted in control package')
 entries[str(p)]={'source_path':str(p),'restore_relative_path':str(p.relative_to(ROOT)),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':sha(p),'roles':[role],'why_required':why,'kind':'RECOVERY_CONTROL_METADATA_OR_CODE_NOT_CANONICAL_FACTS'}
# Exact frozen verifier bundle; its manifest identifies all included code/docs/tests.
verifier=A/'verifier';vm=load(verifier/'manifest.json')
for n,b in vm['files'].items():
 p=verifier/n;assert sha(p)==b['sha256'] and p.stat().st_size==b['bytes'];add(p,'V2_VERIFIER_FROZEN_BUNDLE','member verification, exact nsmtime, receipt generation/aggregation and reproducible tests')
add(verifier/'manifest.json','V2_VERIFIER_VERSION_BINDING','bind frozen code and tests; C script hash review needed before final package')
for n,role in [('transport_chunks_v1/transport_manifest.json','PRODUCTION_85_TRANSPORT_MANIFEST'),('closure_manifest.json','BASE_DATA_CLOSURE'),('closure_manifest_v2.json','CURRENT_DATA_CLOSURE'),('package_plan.json','BASE_PACKAGE_PLAN'),('package_plan_v2.json','CURRENT_PACKAGE_PLAN'),('nonfacts_generation_v1/all85_delivery.json','ORIGINAL_85_PACKAGE_AND_RECEIPT_INDEX')]:add(A/n,role,'explicit source/restore paths, per-file/checksum and package/closure version binding')
accepted='31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb';assert sha(A/'transport_chunks_v1/transport_manifest.json')==accepted
all85=load(A/'nonfacts_generation_v1/all85_delivery.json');transport=load(A/'transport_chunks_v1/transport_manifest.json');tm={p['package_id']:p for p in transport['packages']}
for p in all85['packages']:
 rp=Path(p['receipt_path']);assert sha(rp)==p['receipt_sha256']==tm[p['package_id']]['original_receipt_sha256'];add(rp,'ORIGINAL_TAR_MEMBER_RECEIPT','required by v2 CLI: trusted original tar SHA/memberSHA/mtime_ns')
for n in ['D_restore_runtime_v1/runtime_delivery.json','D_restore_runtime_v1/D_restore_runtime_v1.json','D_restore_runtime_v1/manifest.json']:
 add(A/n,'D_RUNTIME_SUPPLEMENT_RECEIPT','separate35member runtime tar and hash; no runtime tar duplication')
for n in ['environment.json','verified_extraction_contract.json']:
 add(D/n,'D_RUNTIME_INTERFACE_OR_ENV_REFERENCE','human prerequisite/interface reference; actual D program supplied by separate runtime tar')
base=load(A/'closure_manifest_v2.json');cloud=base['external_cloud_packages'];runtime=load(A/'D_restore_runtime_v1/runtime_delivery.json')
# Bind all concrete CLI input pins, paths expressed relative to extracted control-project root.
commands=[]
for p in all85['packages']:
 commands.append({'package_id':p['package_id'],'transport_manifest_sha256':accepted,'original_receipt_sha256':p['receipt_sha256'],'original_tar_sha256':p['sha256'],'closure_sha256':p['closure_sha256'],'verifier_project_relative':str((verifier/'restore_transport_v2.py').relative_to(ROOT)),'transport_manifest_project_relative':str((A/'transport_chunks_v1/transport_manifest.json').relative_to(ROOT)),'original_receipt_project_relative':str(Path(p['receipt_path']).relative_to(ROOT)),'required_options':['--objects-dir EXPLICIT_DOWNLOADED_OBJECT_DIR','--project-root NEW_EMPTY_OR_PREVIOUSLY_VERIFIED_PROJECT','--work-dir DEDICATED_SCRATCH','--output-receipt NEW_RECEIPT_PATH'],'data_origin':'verifier emits byte/member validation only, does not invent cloud-origin evidence'})
dump('cli_pins_85.json',{'count':85,'accepted_transport_manifest_sha256':accepted,'packages':commands,'D_migration_pins':{'A_closure_manifest_sha256':sha(A/'closure_manifest_v2.json'),'extraction_receipt_sha256':'computed from actual verifier output, never a made-up or fixture value'},'no_original_path_fallback':True})
dump('external_archive_references.json',{'original_raw_and_string_packages':cloud,'current85_data_packages':'nonfacts_generation_v1/all85_delivery.json; transferred through313objects in production transport_manifest','D_runtime_supplement':{'package_id':runtime['package_id'],'bytes':runtime['bytes'],'sha256':runtime['sha256'],'receipt_project_relative':str((A/'D_restore_runtime_v1/D_restore_runtime_v1.json').relative_to(ROOT))},'these_references_do_not_embed_payloads':True,'restore_order':['verify control bundle SHA from independent B/controller receipt before unpacking','extract control metadata with safe paths','download all313 current-data objects andD runtime tar; originalstring clean ZIP external dependency retained','v2 verify/reassemble/extract current85 packages and aggregate actual receipts','restore external original sources andD runtime with independently pinned hashes; preserveexactmtime/requiredinput receipts','run D full dependency/input gate and isolated queries; no completeness inferred merely from control package']})
std=set()
for node in ast.walk(ast.parse((verifier/'restore_transport_v2.py').read_text())):
 if isinstance(node,ast.Import):std.update(a.name.split('.')[0] for a in node.names)
 elif isinstance(node,ast.ImportFrom) and node.module:std.add(node.module.split('.')[0])
std=sorted(std)
dump('environment_notes.json',{'verifier_python_tested':sys.version,'verifier_dependency_policy':'stdlib only, no pip install/API/venv binary required','verifier_imports':std,'D_environment_separate':load(D/'environment.json'),'no_environment_binary_included':True,'platform_rule':'exact nsmtime check fails closed if filesystem loses nanoseconds; data/canonical Decimal256 stay Arrow per D contracts'})
(H/'RESTORE_CONTROL_README.md').write_text('''# 恢复控制资料包：待C固定清单

本包只含恢复索引、逐成员receipt、版本化验证器和说明，不含85个tar载荷、278片、原string/raw包、数据库二进制、规范Parquet或hardlink树。元数据存在不等于数据下载/提取/恢复已通过。

先从中控/B独立回执取得最终控制tar可信SHA，再校验包本身后安全解包；勿在未核hash前执行包内脚本。本包保持项目相对目录布局。源JSON中的原绝对路径为来源记录，实际CLI用cli_pins_85.json相对路径加显式控制根与objects-dir，不隐式回退原工作区。

verifier/README有单包和聚合命令，cli_pins_85.json给全部85包的确切transport、originalreceipt、原tar和closure hash。受信生产transport manifest SHA31849b09ce7a0f48fd99556d3d79ecfcdbea9d9a30802550760bb74e831505fb；verifier先片SHA、原tarSHA、成员SHA/bytes，再恢复精确mtime_ns并出真实partial receipt。没有实际提取/尚未下载/现存hardlink不可获验证条目，actual_cloud_origin_verified不冒真。

D程序在单独D_restore_runtime_v1.tar，控制包只带其receipt/版本索引及环境/interface引用。14旧string Parquet引用已有clean.zip的Drive fileID与既有SHA，不重复装载或重传。external_archive_references.json列原包和runtime hash、恢复顺序。

仅聚合已真实验证receipt仍不意味着完整：D需全85规范包/外部原string数据/runtime及其输入门槛，Decimal256/质量/unknown时刻隔离照旧。本控制包不计算任何因子/收益，不改变85/4555角色或313对象。

当前清单是供C核script hash与闭包的提案；收到中控明确固定后才本地打最终小包，由B唯一上传。不以清单代替实际打包/云端可恢复验收。
''')
for n in ['cli_pins_85.json','external_archive_references.json','environment_notes.json','RESTORE_CONTROL_README.md']:add(H/n,'CONTROL_RESTORE_ENTRY','new explicit pins/external reference/environment and restoration instructions')
# Source/member inventory doubles as a deterministic no-glob package plan.
proposal={'version':'recovery-control-closure-proposal.1','status':'READY_FOR_C_SCRIPT_HASH_AND_CLOSURE_REVIEW_NOT_PACKED','project_root':str(ROOT),'files':list(entries.values()),'file_count':len(entries),'total_member_bytes':sum(x['bytes'] for x in entries.values()),'max_package_bytes':80*1024**2,'estimated_tar_bytes_upper':sum(((x['bytes']+511)//512)*512+4096 for x in entries.values())+10240,'verifier_code_sha256':sha(verifier/'restore_transport_v2.py'),'verifier_manifest_sha256':sha(verifier/'manifest.json'),'production_transport_manifest_sha256':accepted,'external_payloads_not_included':True,'original85_unchanged':True,'no_recursive_directory_sweep':True,'required_before_final_pack':'C validates exactscript hash andmember closure; controller freezes final plan','runtime_interface_scope':'D-compatible receipt interface, not cloud restore acceptance','cloud_upload_by_A':False}
assert len([x for x in entries.values() if x['roles']==['ORIGINAL_TAR_MEMBER_RECEIPT']])==85;assert proposal['estimated_tar_bytes_upper']<=80*1024**2;dump('proposed_control_manifest.json',proposal)
print(json.dumps({k:proposal[k] for k in ['status','file_count','total_member_bytes','estimated_tar_bytes_upper','verifier_code_sha256','verifier_manifest_sha256']},ensure_ascii=False))
