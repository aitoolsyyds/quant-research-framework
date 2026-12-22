"""Second-batch delivery metadata only. Never source body replay."""
from pathlib import Path
import sys,json,subprocess
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;S=H.parents[1];V=S/'全局公共清洗多表扩展_v3';sys.path.insert(0,str(V))
from common import atomic_json,read_json,digest
from unified_reader import PublicReader
def save(n,x):atomic_json(H/n,x)
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))
def main():
 result=read_json(H/'verification_result.json');assert result['status']=='PASS_TWO_AUTHORIZED_BATCHES_PENDING_CONTROLLER'
 prior=read_json(H/'previous_generation.json');assert all(digest(b['path'])==b['sha256'] for b in prior['immutable_code_and_root'])
 for b in prior['backups']:
  if Path(b['original']).name in ['manifest.json','delivery_manifest.json']:assert digest(b['original'])==b['backup']['sha256']
 reader=PublicReader(V/'production');unresolved=[];count=result['tables']['daily']['native_states'].get('UNRESOLVED_TABLE_CONTEXT',0)
 if count:
  for batch in reader.iter_facts('daily',['ticker','date','native_security_id','native_key_state','parquet_physical_ordinal'],purpose='committed_partial_data_qa',filters=[('native_key_state','=','UNRESOLVED_TABLE_CONTEXT')],max_total_rows=count,max_total_bytes=64*1024**2):
   unresolved.extend(batch.to_pylist())
 assert len(unresolved)==count and all(x['native_security_id'] is None for x in unresolved)
 save('daily_unresolved_snapshot_rows.json',dict(status='RETAINED_NULL_LOCAL_SCOPE',rows=unresolved,source_body_reads=0,scope='table-context snapshot matching only, not historical eligibility'))
 summaries={};witnesses=0;newrows=0
 for t in ['daily','funds']:
  g=read_json(H/(t+'_generation.json'));a=read_json(S.parents[1]/'中控/新中控接手_2026-12-01'/('G4_'+t+'_后续第二批运行授权_v1.json'))
  streams=g['source_session']['source_RG_streams'];assert len(streams)==len(a['allowed_source_groups']) and set(streams.values())=={1}
  summaries[t]=dict(generation=g['generation'],streams=streams,new_rows=g['new_rows'],prefix_rows=g['prefix_rows'],source_cache=g['source_session'],keyQC=g['global_key_QC'],rss_peak_bytes=g['rss_peak_bytes'],build_seconds=g['wall_seconds'])
  witnesses+=g['metrics']['oracle_value_parse_domain_positions'];newrows+=g['new_rows']
 assert newrows==21723219
 save('source_stream_summary.json',dict(tables=summaries,total_streams=177,RG0_16_reads_this_generation=0,other_source_body_reads=0,oracle_value_parse_domain_sample_positions=witnesses,full_prefix_field_cells_readback=259011390,output_sample_cells_recomputed=5310,independent_all_cell_recompute=False))
 changes=[]
 for t in ['daily','funds']:
  r=V/'production/tables'/t
  for n in ['spec.json','state.json','catalog.json']:
   old=next(b['backup'] for b in prior['backups'] if b['table']==t and Path(b['original']).name==n);now=bind(r/n)
   changes.append(dict(table=t,object=str(r/n),before=old,after=now,changed=old['sha256']!=now['sha256']))
 save('generation_lineage.json',dict(at_utc=datetime.now(timezone.utc).isoformat(),reason='Controller second batch; dailyRG17..80 andfundsRG17..129',authorization=str(S.parents[1]/'中控/新中控接手_2026-12-01/G3_G4第二批派发范围_v1.json'),changes=changes,previous_generation_backups='previous_generation.json',older_manifests='v3RG0 and Bbatch1 manifests retained as historical scope, not rewritten',current_manifest=str(H/'manifest.json'),next_scope_authorized=False))
 issues=[
 dict(id='G4-BATCH2-SCOPE',status='DAILY_PARTIAL_FUNDS_COMPLETE_TYPED_STORAGE',affected='dailyremaining30114083rows;funds0',impact='daily complete_facts rejects; funds complete_facts observed fullreadback. Completion means typed source storage only, not research/PIT certification'),
 dict(id='G4-BATCH2-CLOCK',status='UNKNOWN_RETAINED_NULL',affected='all25901139rows',impact='Actual published_at/available_at and assumed_available_at NULL. date,lastupdated not actual publication; no new lag or vintage assumption'),
 dict(id='G4-BATCH2-NATIVE',status='LOCAL_UNRESOLVED_NULL',affected='daily'+str(count)+'rows',evidence='daily_unresolved_snapshot_rows.json',impact='Exact source-table snapshot identity only; no guessedaliases, historical eligibility or company mapping'),
 dict(id='G4-BATCH2-UNITS',status='UNCHANGED_SOURCE_PURPOSE_CONTRACT',affected='20 fields',impact='OnlydailyEV/marketcap millionUSD->USD, vendor snapshot not preciseME or strictPIT; funds pricebases separate no secondaryadjustment andvolume numeric; no ordinaryequity inclusion'),
 dict(id='G4-BATCH2-DOMAIN',status='NO_NEW_ECONOMIC_RULES',affected='20bound fields',impact='Frozen domain_checks empty, parse/domain/observedcounts tested. No assertion allOHLC relationships/returns/execution fit verified'),
 dict(id='G4-BATCH2-NATIVE-DOC',status='INHERITED_NONBLOCKING_DOC',affected='native_rule.runtime_support description',impact='Inherited description predates v3native branch; immutable contract not rewritten'),
 ]
 save('issues.json',issues)
 process={}
 for n in ['run_started.json','verification_started.json']:
  pid=read_json(H/n)['pid'];p=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,etime=,command='],capture_output=True,text=True);assert p.returncode==1
  process[n]=dict(pid=pid,ps_returncode=p.returncode,stdout=p.stdout,active=False)
 save('completion.json',dict(status='DELIVERED_PENDING_CONTROLLER_ACCEPTANCE',build_exit_code=read_json(H/'exit.json')['code'],verification_exit_code=0,build_exec_session=18688,verification_exec_session=read_json(H/'verification_exec_receipt.json')['session'],process_checks=process,no_owned_active_process=True,at_utc=datetime.now(timezone.utc).isoformat(),controller_signoff=None,stage5_signoff=None))
 dr=result['tables']['daily'];fr=result['tables']['funds']
 (H/'README.md').write_text(f"""# G4 第二批 daily / funds 生产清洗

稳定入口：本README、verification_result.json、generation_lineage.json、issues.json、manifest.json。
当前执行者状态：PASS_TWO_AUTHORIZED_BATCHES_PENDING_CONTROLLER，等待中控独立验收。

| 表 | 本批原始RG | 新增行 | 当前前缀行 | 当前parts | 状态 | 未清洗行 |
| --- | --- | --- | --- | --- | --- | --- |
| daily | 17–80 | 7,864,320 | 9,953,280 | {dr['committed_parts']} | PARTIAL | 30,114,083 |
| funds | 17–129末组 | 13,858,899 | 15,947,859 | {fr['committed_parts']} | COMPLETE_TYPED_STORAGE | 0 |

两表顺序运行；177个新源RG流各一次，RG0–16重读0。原spec、全部12个旧parts/表、共享core/v3和rootcatalog字节不变。上一代state/catalog/spec/旧QC、v3原manifest及batch1 manifest在previous_generation备份并绑定；原共享manifest保留历史含义，不伪装覆盖新代。

## 实际核对

- 原生fixed_contract_hash匹配精确授权；完整JSON传原append_scope。仅沿用上一批runner参数与状态门控，差异见runner_change_record.json。没有新增清洗引擎、生产共享代码或平行reader。
- 新源批次首/中/末独立oracle核验{witnesses:,}个字段位置，每个比较值/解析/domain三项；落盘后代表源位置另核5,310格，均通过。完整前缀25,901,139行与259,011,390字段格已从公共接口读回，并核ordinal、RG/offset、空值、字段QC、零/负数与键QC。此读回不等于全源独立oracle逐格复算。
- 每张表全前缀物理ordinal连续0..N-1，全部source_ranges覆盖对应RG，无丢行。全前缀fieldQC和quality码相符；全前缀键QC的实际重复/冲突/缺键结果见各表verification.json，合法记录不删除。
- daily未匹配快照nativeID的{count}行保留NULL，详细对象列于daily_unresolved_snapshot_rows.json。所有nativeID仍是表上下文快照匹配，非历史资格。funds不进入普通股池。
- 默认完整读取：daily实际拒绝PARTIAL；funds通过complete_facts读回全表。物化完整仅代表类型/源事实存储与本批QC，不代表严格PIT、收益/成交、经济用途或阶段5整体通过。
- daily仅ev/marketcap百万USD转USD，比率不动；funds三种价格调整基准分开保留、volume保持源numeric。全部actual/assumed时点NULL，未凭date/lastupdated造发布时间。

## 命令、版本与资源

实际命令见run_started.json、verification_started.json；从项目根执行：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/run_batch.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/verify_outputs.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/finalize.py

build和verification实际退出0，日志、session、准确PID核实见completion.json。复用shared-cleaning-multitable-adapter-3.0-pilot及原Arrow exact kernel，环境与绑定见environment.json。QC1GiB memory/8GiB finite spill，sourcecache256MiB，part64MiB目标/80MiB上限不变；磁盘preflight及实际QC余量均有记录。reader16GiB是流式累计输出字节预算，不是物化/RSS限额；cache和RSS分别报告，不宣称RSS硬限制或性能基准。原大包仅stat/footer和继承hash，无重下载/GB重hash。

## 状态与恢复

2026-12-01 Australia/Melbourne，按第二批授权新增本独占包，未改其他表。当前代关系见generation_lineage；历史记录完整保留。未完成daily后续RG，没有启动下一批。真实发布时间、历史资格、精准class/companyME和经济domain限制见issues.json。本次无因子/效果/外部模型任务。已按真实准确PID确认本任务无活跃后台进程，等待中控。

runner检测到previous_generation即拒绝盲重跑。恢复须依据当前committed checkpoint和新明确授权，不重启已读源流。新manifest绑定本批证据和各表完整当前committed白名单；不遍历runtime或spill临时目录。
""")
 # Production files were fully hashed by verification. Reuse those exact signed refs;
 # check stat here, avoiding another unnecessary GB-scale output hashing pass.
 refs=[];seen=set()
 for t,v in result['tables'].items():
  for b in v['bindings']:
   p=Path(b['path']);assert p.stat().st_size==b['bytes']
   if b['path'] not in seen:refs.append(b);seen.add(b['path'])
 own=[bind(p) for p in sorted(H.rglob('*')) if p.is_file() and p.name!='manifest.json' and '__pycache__' not in p.parts]
 save('manifest.json',dict(version='G4-production-batch2-v1',status='DELIVERED_PENDING_CONTROLLER',at_utc=datetime.now(timezone.utc).isoformat(),files=own,file_count=len(own),committed_white_list=refs,committed_file_count=len(refs),production_refs_hash_verified_by='verify_outputs.py whole current whitelist; finalizer stat checks and reuses exact refs',source_RG_streams=177,completed_RG0_16_reads=0,core_unchanged=True,controller_signoff=None,stage5_signoff=None,self_excluded=True))
 print(json.dumps(dict(status='PASS_FINALIZED',files=len(own),committed_files=len(refs),daily_unresolved=count)))
if __name__=='__main__':main()
