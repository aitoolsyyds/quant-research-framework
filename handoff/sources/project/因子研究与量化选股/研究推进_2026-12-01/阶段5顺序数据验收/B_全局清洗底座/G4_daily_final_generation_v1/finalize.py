"""Final daily delivery: metadata and exact unresolved output projection only."""
from pathlib import Path
import sys,json,subprocess,shutil
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;S=H.parents[1];V=S/'全局公共清洗多表扩展_v3';sys.path.insert(0,str(V))
from common import atomic_json,read_json,digest
from unified_reader import PublicReader
def save(n,x):atomic_json(H/n,x)
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))
def main():
 result=read_json(H/'verification_result.json');assert result['status']=='PASS_DAILY_COMPLETE_GENERATION_PENDING_CONTROLLER'
 prior=read_json(H/'previous_generation.json');assert all(digest(b['path'])==b['sha256'] for b in prior['immutable_code_and_root'])
 for b in prior['backups']:
  if Path(b['original']).name in ['manifest.json','delivery_manifest.json','daily_generation.json','generation_lineage.json']:assert digest(b['original'])==b['backup']['sha256']
 r=result['tables']['daily'];g=read_json(H/'daily_generation.json');count=r['native_states'].get('UNRESOLVED_TABLE_CONTEXT',0);unresolved=[]
 if count:
  for batch in PublicReader(V/'production').iter_facts('daily',['ticker','date','native_security_id','native_key_state','parquet_physical_ordinal'],filters=[('native_key_state','=','UNRESOLVED_TABLE_CONTEXT')],max_total_rows=count,max_total_bytes=128*1024**2):
   unresolved.extend(batch.to_pylist())
 assert len(unresolved)==count and all(x['native_security_id'] is None for x in unresolved)
 save('unresolved_snapshot_rows.json',dict(status='ALL_ROWS_RETAINED_NATIVE_NULL',rows=unresolved,source_body_reads=0,scope='snapshot table=stocks exact matching only; not historical qualification'))
 a=read_json(S.parents[1]/'中控/新中控接手_2026-12-01/G4_daily_剩余全表运行授权_v1.json')
 streams=g['source_session']['source_RG_streams'];assert len(streams)==246 and set(streams.values())=={1} and g['new_rows']==30114083 and g['prefix_rows']==40067363
 save('source_stream_summary.json',dict(generation=a['generation'],streams=streams,total_streams=246,allowed_RG_min=81,allowed_RG_max=326,prior_RG0_80_reads=0,funds_body_reads=0,other_original_source_reads=0,source_session=g['source_session'],source_RG_rows=g['source_RG_rows'],new_rows=g['new_rows'],full_rows=g['prefix_rows'],oracle_sample_positions=g['metrics']['oracle_value_parse_domain_positions'],output_sample_cells=7380,all_source_field_cells_readback=400673630,full_source_independent_all_cell_oracle_recompute=False))
 root=V/'production/tables/daily';changes=[]
 for n in ['spec.json','state.json','catalog.json']:
  old=next(b['backup'] for b in prior['backups'] if Path(b['original']).name==n);now=bind(root/n)
  changes.append(dict(object=str(root/n),before=old,after=now,changed=old['sha256']!=now['sha256']))
 save('generation_lineage.json',dict(at_utc=datetime.now(timezone.utc).isoformat(),authorization=bind(S.parents[1]/'中控/新中控接手_2026-12-01/G4_daily_剩余全表运行授权_v1.json'),reason='Remaining daily source only, unchanged engine and semantic contract',changes=changes,previous_generation='previous_generation.json and archivedbatch2 manifest/generation',original_shared_manifest='kept as historical RG0 scope; rootregistry unchanged',current_manifest=str(H/'manifest.json'),future_scope_authorized=False))
 issues=[
 dict(id='DAILY-FINAL-STORAGE',status='COMPLETE_TYPED_STORAGE_QA_PENDING_CONTROLLER',affected='40067363rows/10fields',impact='No remainingdailysourceRG. Does not certify14table completion/Stage5overall or arbitrary researchuse'),
 dict(id='DAILY-FINAL-CLOCK',status='UNKNOWN_RETAINED_NULL',affected='all40067363rows',impact='Actualpublished/available/assumedavailableNULL, date andlastupdated notpublication. Completefacts is not PIT. as_of lookup without registered time mapping actually rejected'),
 dict(id='DAILY-FINAL-NATIVE',status='LOCAL_UNRESOLVED_NULL',affected=str(count)+'source rows',evidence='unresolved_snapshot_rows.json',impact='All raw/typed values kept, no guessedaliases/historicaleligibility/company mapping. OthernativeIDs exact snapshot tablecontext only'),
 dict(id='DAILY-FINAL-UNITS',status='SOURCE_SNAPSHOT_DIAGNOSTICS_ONLY',affected='ev/marketcap ratios',impact='Onlyev/marketcap sourceUSDmillions->USD, ratios unchanged. Not preciseclass/companyME or strict vintage. Funds untouched'),
 dict(id='DAILY-FINAL-DOMAIN',status='UNCHANGED_ECONOMIC_POLICY',affected='10bound fields',impact='Existing parse/domain observedcounts verified. Frozen explicitdomainchecks empty, no new economic domainpolicy orfactor experiment'),
 dict(id='DAILY-FINAL-DOC',status='INHERITED_NONBLOCKING_NATIVE_DESCRIPTION',affected='spec.native_rule.runtime_support',impact='Old text predates v3tablecontext implementation; fixedspec unchanged'),
 ]
 save('issues.json',issues)
 processes={}
 for n in ['run_started.json','verification_started.json']:
  pid=read_json(H/n)['pid'];p=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,etime=,command='],capture_output=True,text=True);assert p.returncode==1
  processes[n]=dict(pid=pid,ps_returncode=p.returncode,stdout=p.stdout,active=False)
 save('completion.json',dict(status='DELIVERED_PENDING_CONTROLLER_ACCEPTANCE',build_exit=read_json(H/'exit.json')['code'],build_exec_session=67693,verification_exec_receipt=read_json(H/'verification_exec_receipt.json'),process_checks=processes,no_owned_active_process=True,source_streams=246,free_disk_after_bytes=shutil.disk_usage(root).free,at_utc=datetime.now(timezone.utc).isoformat(),controller_signoff=None,stage5_signoff=None))
 (H/'README.md').write_text(f"""# daily 最后全表清洗代

稳定人工入口：本README、verification_result.json、generation_lineage.json、issues.json、manifest.json。
当前执行者状态：**PASS_DAILY_COMPLETE_GENERATION_PENDING_CONTROLLER**，等待中控独立验收。

## 当前有效范围

本批仅daily RG81–326，共246个源流、30,114,083新增行。现存全表40,067,363行、10源字段、{r['committed_parts']}个parts，物理ordinal0..40,067,362。daily当前COMPLETE为类型清洗/来源事实存储状态，不代表严格PIT、历史资格或阶段5整体通过。

原RG0–80读取0，funds读取0；原53个parts及spec字节保留。上一代state/catalog/spec/旧QC、v3原manifest、第二批manifest和generation资料已在previous_generation备份并绑定。rootcatalog、共享core/v3和其他表没有写入。旧manifest保留历史范围，新代只由本manifest及新childstate说明。

## 已观察的验证

- 原生fixed_contract_hash匹配完整剩余授权JSON；原样传冻结append_scope，沿用ByteSource/configs.lookups/keyQC与公共reader。没有复建框架。
- 每批首、中、末共{g['metrics']['oracle_value_parse_domain_positions']:,}个独立oracle位置比较规范值、parse、domain；落盘后另核7,380格代表值。原源每RG只开一次，无重启。
- 公共COMPLETE接口已逐批完整读回40,067,363行/400,673,630源字段格，核所有物理ordinal、按真实row_group_counts计算的RG/offset及source_ranges覆盖、原字段QC/quality计数、零负数与空值数量。该全表读回不冒充全表逐格独立oracle复算。
- errors sidecar、跨part键QC及实际身份状态见daily_verification.json；记录不删除。{count}行未匹配快照nativeID保留NULL，具体位置见unresolved_snapshot_rows.json。其余nativeID仅表上下文快照匹配，不宣称历史资格。
- 单位和时点合同固定：仅ev/marketcap百万USD转USD，比率原量纲；date/lastupdated保留日期而非发布时间。实际published/available和assumed_available全NULL。无注册时间模型的as_of读取已实际拒绝。

## 命令、资源、退出

实际绝对命令见run_started.json、verification_started.json，脚本为：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/run_batch.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/verify_outputs.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/finalize.py

build/verification退出0，真实session与准确PID检查见completion.json。版本为固定shared-cleaning-multitable-adapter-3.0-pilot及原Arrow exactkernel，环境与代码绑定见environment.json，runner最小改动见runner_change_record.json。初始磁盘可用约93.52GiB；QC按2GiB内存/32GiB有限spill，源缓存256MiB、part64MiB目标/80MiB上限不变。实际缓存、峰值RSS、运行时长和QC磁盘余量见daily_generation.json。RSS为观测值，不是程序强制RSS限制；时长不是性能benchmark。32GiB reader预算是累计流式输出字节上限，单批仍16MiB，不物化全表。不重hash原GB包，不重新下载。

## 状态、限制与停止

2026-12-01 Australia/Melbourne，按中控本次最终daily范围推进。旧代恢复关系完整保留，当前正式项目状态与中控验收由主控维护。限制见issues.json：类型清洗完成不补实际历史发布时间、不猜精确company/classME、不由snapshot身份生成历史资格；没有因子或效果计算，没有外部模型。

本任务已按记录准确PID核实无活跃后台进程，停止等待中控。runner有旧尝试保护，不可盲重跑；若后续QC需要修正，只依据完整committedparts，经明确授权处理，不重启原source生产。funds冻结成果未重读/重写。新manifest绑定本批持久证据和当前白名单，不遍历spill/runtime临时目录。
""")
 # All current production refs already deeply hashed by verifier; stat check only here.
 refs=r['bindings']
 for b in refs:assert Path(b['path']).stat().st_size==b['bytes']
 own=[bind(p) for p in sorted(H.rglob('*')) if p.is_file() and p.name!='manifest.json' and '__pycache__' not in p.parts]
 save('manifest.json',dict(version='G4-daily-final-generation-v1',status='DELIVERED_PENDING_CONTROLLER',at_utc=datetime.now(timezone.utc).isoformat(),files=own,file_count=len(own),committed_white_list=refs,committed_file_count=len(refs),production_hash_evidence='verify_outputs deep hashes; finalizer reuses exact refs with stat checks',source_streams=246,prior_RG0_80_reads=0,funds_reads=0,shared_code_unchanged=True,controller_signoff=None,stage5_signoff=None,self_excluded=True))
 print(json.dumps(dict(status='PASS_FINALIZED',own_files=len(own),committed_files=len(refs),unresolved_rows=count)))
if __name__=='__main__':main()
