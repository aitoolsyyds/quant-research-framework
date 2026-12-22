from pathlib import Path
import json,hashlib,csv,datetime,subprocess,pyarrow.parquet as pq,collections
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();r=load(H/'read_result.json');trace=load(H/'retry_actual_io_trace.json');c=load(H/'REAL_input_contract.json');qc=load(H/'quality_counts.json')
obs=pq.read_table(H/'observed_prices_REAL.parquet');masks=dict(collections.Counter(obs['field_issue_mask'].to_pylist()));native=dict(collections.Counter(obs['native_key_state'].to_pylist()));quality={'source_mask_value_counts':masks,'native_state_counts':native,'observed_source_rows':len(obs),'expected_grid_rows':2268,'source_gap_rows':1444,'by_security':qc,'no_IPO_or_listing_cause_inferred':True};(H/'quality_details.json').write_text(json.dumps(quality,ensure_ascii=False,indent=2)+'\n')
cmd=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python',str(H/'read_inputs_fixed_v1.py'),'--budget-authorization',str(R/'中控/新中控接手_2026-12-01/RSI首批真实输入分桶读取预算中控授权_v1.json'),'--workflow-authorization',str(R/'中控/新中控接手_2026-12-01/新顺序Goal执行合同_归档演算并行_v2.json')];ps=subprocess.run(['ps','-p','83569','-o','pid=,args='],capture_output=True);assert not ps.stdout.strip()
execution={'status':'REAL_SOURCE_READ_COMPLETE_EXIT0','command_argv':cmd,'command_as_logged':(H/'run.log').read_text().splitlines()[0],'session_id':18622,'pid':83569,'actual_exit':0,'pid_absent_live_ps':True,'log':str(H/'run.log'),'rows_decoded':trace['actual_decoded_rows'],'source_file_bytes_read':trace['actual_file_bytes_read'],'RSS_peak_observed_bytes':trace['peak_observed_rss_bytes'],'ru_maxrss_bytes':trace['ru_maxrss_bytes'],'arrow_cpu_threads':2,'arrow_io_threads':2,'typed_RG_count':34,'identity_projection_rows':1289,'quarantine_empty_body_opens':0,'rawZIP_or_stringParquet_body_reads':0,'source_run_count_this_scope':1,'source_retries':0,'new_factor_values':0,'labels_IC_effects':0,'postread_work':'own smallpacket validation/UTC timestamp schema/projection only; no source bucket rereads'};(H/'execution.json').write_text(json.dumps(execution,ensure_ascii=False,indent=2)+'\n')
(H/'README.md').write_text('''# A RSI固定三证券真实输入：修复与交付

当前状态：真实输入准备和本地验证通过，等待中控独立输入签收。没有RSI值、评分、标签或效果。全533候选目标不缩减；本批仅接通固定3证券输入路径。

## 消费入口

- `REAL_input_contract.json`：REAL源、固定IDs/日期/字段单位/时钟、truth hash、质量与prefix边界；compute_allowed=false，待root输入回执。
- `RSI_input_grid_REAL_typed_v1.parquet`：2268行（3×756）完整会话truth，保留1444个缺口及nullable来源定位；不是填价。
- `observed_prices_REAL.parquet`：824条真实源观测；`RSI_input_grid_REAL.parquet`为同次读取的原始网格序列化，均保留。
- `C_input_schema_manifest.json` / `C_observed_projection_REAL.parquet`：旧C rsi-real-input.1需要的11列窄projection，仅824条真实观测，映射native_security_id→permaticker、physical ordinal→source_row_id、source snapshot→snapshot_id，日期与价格原值不变。
- `C_schema_handoff.json`：新A目录须由C在新版本明确采用input_root；旧C路径guard仍拒绝，未写旧B/C文件。纯metadata schema在内存仅调整根后通过，不是计算/批准。

## 固定范围及实际覆盖

IDs107345/108317/108939，2018-01-02..2020-12-31，756个既有交易会话/证券，score2021-01-04T21:00Z；202012资格和原升序前三选择不变。

| nativeID | 真实观测 | 源缺口 | 端点连续可用bar |
|---|---:|---:|---:|
|107345|32|724|32|
|108317|36|720|36|
|108939|756|0|756|

前2只仅确认窗口内源观测起点较晚，不据此推断IPO/上市原因，也不换证券。缺口保留NULL价格、NULL来源定位和明确reason；不按有效行压缩，不补0/补前值。776目的质量mask及finite/positive/asof分别保留，实际全部824观测mask0、close质量拒绝0、非有限0。actual published/available仍NULL；calendar_assumed字段只为日历参照，不填进缺失源的assumed时刻。

close为既有固定快照split-adjusted基准，未使用closeadj/closeunadj或二次复权。实际源时间与日历严格比对，assumed available<=score。历史资格/同native类股/venue回推等既有假设保留，不冒称完美PIT。

## prefix/warmup边界

本批2018起点是预先声明的项目prefix，不是自上市以来全历史。连续15bar日期仅输入候选诊断。C旧固定策略INVALIDATE_COMPLETE_SEED_PREFIX_NO_COMPRESSION_NO_RESET保持在窄manifest scope：首2只完整2018 seed前缀不齐，不可因有32/36bar就自动重置seed或改变版本；C按签收策略输出正确的缺失/有效状态。输入元数据不替代RSI/Wilder状态。

## 修复及实际验证

`empty_rg_adapter.py`只局部覆盖_read：确切空list时核part stat然后返回，不构造ParquetFile；非空走冻结parent。原iter_batches的字段/ID/日期/模型/asof/RG检查及purpose mask不改。13项人工负例验证原空RG bug、零body空选择、错误参数拒绝、源stat漂移拒绝和776mask行为。

真实读取session18622/PID83569，exit0；stdout逐RG进度保存在run.log。物理解码2141934行（2140645 typed+1289身份），实际文件字节39960512，RSS峰值120799232，均在2500000行/512MiB/1GiB预算内。只读3个typed桶的34个RG及2个身份列小投影；quarantine[]仅stat，rawZIP/初始stringParquet body0。Arrow线程2/2，未再次读取价body。

`packet_validation.json`14项真实packet检查通过。before/after metadata bindings一致，源桶精确SHA复用已签收归档打包流证据，未重hashGB；每次实际读取前后stat另核。typed版本仅把NULL及clock序列化为timestamp[ns,UTC]，价格/mask/ID/locators不变。C窄projection和UTC类型衍生只读本地小packet。

精确命令、实际退出和资源在execution.json；完整columns/rowgroups/offset/bytes在retry_actual_io_trace.json；源字段/版本/hash在source_preflight.json和input_manifest.json。终端UI由中控负责，本包仅证明真实PTY session与日志，不宣称queued终端已显示。

旧冻结目录只读，当前无本任务活跃进程。本次停在输入验收，C实际math需中控签发相应输入/入口/运行回执。
''')
with (H/'decisions.tsv').open('w',newline='') as f:
 w=csv.writer(f,delimiter='\t');w.writerow(['ts','phase','decision','why','evidence','result']);ts=datetime.datetime.now(datetime.timezone.utc).isoformat();w.writerow([ts,'scope','按新并行合同恢复固定3ID真实输入，其他旧任务不恢复','本轮明确授权','source_preflight.json','scope fixed']);w.writerow([ts,'repair','仅emptyRG零body补丁，保留parent guards','旧失败发生在空quarantine打开','empty_rg_validation.json','13 artificial PASS']);w.writerow([ts,'read','一次真实读取后停止源价body','有限预算内接通C输入','execution.json;run.log','exit0 824observed/2268grid']);w.writerow([ts,'handoff','truth全保留另出C窄projection','兼容入口schema且不删缺口','C_schema_handoff.json','WAIT root/C adoption'])
inputs={}
for b in load(H/'retry_read_bindings_before.json'):inputs[b['path']]=b
for f in [R/'研究推进_2026-12-01/阶段6计算正确性验收/C_RSI真实输入接入_v2/real_entry.py',R/'研究推进_2026-12-01/阶段6计算正确性验收/C_RSI真实输入接入_v2/policy.json']:
 inputs[str(f)]={'path':str(f),'bytes':f.stat().st_size,'sha256':sha(f)}
pre=load(H/'source_preflight.json');(H/'input_manifest.json').write_text(json.dumps({'metadata_and_code_bindings':inputs,'source_parts':pre['source_parts'],'source_hashes':'reused previous archive successful-stream SHA, plus current stat before/after; no fullbucket rehash','source_before_after_equal':True,'source_snapshot':r['source_snapshot'],'code_version':'A-RSI-bounded-realinput-emptyRG.1','time_units':'UTC; typedpacket timestampsns; actualNULL/assumedmodel separate','no_other_source_body_reads':True},ensure_ascii=False,indent=2)+'\n')
# Check all source/code metadata bindings after final packaging without source body IO.
assert all(Path(p).stat().st_size==b['bytes'] and sha(Path(p))==b['sha256'] for p,b in inputs.items())
files={p.name:{'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(H.iterdir()) if p.is_file() and p.name!='delivery_manifest.json'}
manifest={'version':'A-RSI-real-input-delivery.1','status':'REAL_INPUT_READY_PENDING_CONTROLLER_ACCEPTANCE_NO_FACTOR_VALUES','files':files,'file_count':len(files),'packet_contract_sha256':sha(H/'REAL_input_contract.json'),'C_input_manifest_sha256':sha(H/'C_input_schema_manifest.json'),'C_projection_sha256':sha(H/'C_observed_projection_REAL.parquet'),'physical_source_rows':2141934,'logical_observations':824,'grid_rows':2268,'sum_output_file_bytes':sum(v['bytes'] for v in files.values()),'root_acceptance':None,'factor_values':0};(H/'delivery_manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n');assert sum(p.stat().st_size for p in H.iterdir() if p.is_file())<16777216
print(json.dumps({'status':manifest['status'],'manifest_files':len(files),'manifest_sha256':sha(H/'delivery_manifest.json'),'typed_truth_sha256':c['price_packet']['sha256'],'C_schema_manifest_sha256':manifest['C_input_manifest_sha256'],'C_projection_sha256':manifest['C_projection_sha256'],'output_bytes_total':sum(p.stat().st_size for p in H.iterdir() if p.is_file()),'observed_quality_masks':masks,'RSI_values':0},ensure_ascii=False))
