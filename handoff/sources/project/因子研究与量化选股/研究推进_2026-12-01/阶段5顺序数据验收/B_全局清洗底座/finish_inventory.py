"""Validate exhaustive metadata deliverables andwritepersistent humanreview;no cleaning jobs."""
import json,sys,platform,shlex,subprocess,os
from pathlib import Path
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from inventory import OUT,STAGE,ROOT,SOURCE,B,D,C,read,sha,put
s=read(OUT/'inventory_summary.json');f=read(OUT/'field_coverage_303.json');t=read(OUT/'table_coverage_14.json');p=read(OUT/'common_cleaning_protocol.json');plan=read(OUT/'implementation_plan.json');now=pd.Timestamp.now(tz='Australia/Melbourne').isoformat()
assert len(t)==14 and len(f)==303 and len({(r['table'],r['source_field'])for r in f})==303
for table in t:
 rows=[r for r in f if r['table']==table['table']];assert len(rows)==table['fields'] and len({r['normalized_field']for r in rows})==len(rows)
 assert sum(x['fields'] for x in plan['batches'])==303
 assert sum(x['new_source_rows'] for x in plan['batches'])==159208777
assert sum(x['rows'] for x in t)==204844137 and sum(x['parquet_bytes'] for x in t)==4394203930
assert p['source_reference']['csv_logical_ordinal'].startswith('NULL') and p['time_policy']['core_rule'].startswith('actual')
assert all(r['actual_available_at'].startswith('NULL') for r in f)
assert not any(r['uniform_qc_protocol_complete'] for r in f)
assert {r['adjustment_basis']for r in f if r['table']=='stocks' and r['source_field']in['close','closeadj','closeunadj']}=={'SPLIT_ADJUSTED','SPLIT_AND_DISTRIBUTION_ADJUSTED','UNADJUSTED_NOMINAL'}
# Matchrealfootersagainwithoutsource rows orbigdatahash.
for r in t:
 src=Path(r['source_parquet']);footer=pq.ParquetFile(src);assert footer.metadata.num_rows==r['rows'] and src.stat().st_size==r['parquet_bytes'] and src.stat().st_mtime_ns==r['mtime_ns'];assert set(footer.schema_arrow.names)=={x['source_field']for x in f if x['table']==r['table']}
# Some governancefilesmaylegitimatelyupdate whileinventoryruns;retainoriginalbinding andrecordcurrent separately,neverfakesameness.
changes=[]
for path,binding in read(OUT/'input_bindings.json')['small_files'].items():
 current=sha(path)
 if current!=binding['sha256']:changes.append({'path':path,'inventory_sha256':binding['sha256'],'current_sha256':current,'status':'EXTERNAL_CONCURRENT_CHANGE_NOT_WRITTEN_BY_B'})
nonrules=[c for c in changes if not any(k in c['path'] for k in ['AGENTS.md','新流程阶段标准'])];assert not nonrules,nonrules
peer=read(OUT/'peer_contract_adoption.json');peerchanges=[]
for path,x in peer['bindings'].items():
 if sha(path)!=x['sha256']:peerchanges.append({'path':path,'bound_sha256':x['sha256'],'current_sha256':sha(path),'status':'PEER_DRAFT_UPDATED_NOT_SILENTLY_ADOPTED'})
put('governance_and_peer_readback.json',{'status':'PASS_WITH_EXPLICIT_DRAFT_BOUNDARY','governance_drift':changes,'peer_draft_drift':peerchanges,'current_global_AGENTS_sha256':sha(Path('/Users/LOCAL_USER/.codex/AGENTS.md')),'latest_user_formal_records_rule_adopted':True,'records':'persistentownscope artifacts+operations;notrotatingBeaconlogs','peer_adoption':'A42contractsemantics onlywithlatestphysicalordinaloverride;C33awaitingcontractreceipt','no_extra_models_oragents':True})
owner_counts={owner:sum(r['implementation_owner_proposed']==owner for r in f)for owner in ['A','B','C','D']};assert owner_counts=={'A':42,'B':52,'C':33,'D':176}
issues=[{'id':'GLOBAL-BASE-001','status':'OPEN_IMPLEMENTATION_NOT_STARTED','severity':'blocksclaimofglobalcleaningcomplete','object':'13tables159208777rows293sourcefields withoutfullgeneralnormalizedoutput','fact':'all14originalarchives303fieldsphysicalstring;stocksderived10typescompletebutcommonprotocolnotadopted','evidence':['table_coverage_14.json','field_coverage_303.json','inventory_summary.json'],'next':'controllerapprovebatchschemaanddispatchonce-writes;notthisinventoryjob'},
 {'id':'GLOBAL-BASE-002','status':'DESIGN_RESOLVED_PENDING_IMPLEMENTATION','severity':'lineagecorrectness','object':'all14sourcefiles','fact':'oldDISTINCTmayreorder;currentParquetphysicalordinal validsource namespace,csvlogicalordinalunknownNULL','evidence':['common_cleaning_protocol.json','peer_contract_adoption.json'],'next':'noZIPreextract;assignphysicalrefduringoneauthorizedpass;registerlegacyBphysicalref'},
 {'id':'GLOBAL-BASE-003','status':'PURPOSE_BOUNDARY_RETAINED','severity':'blocksstrictpublicationPITonly','object':'actualpublished/availabletimestamps absentfrom303sourcefields','fact':'neverreplaceactualNULLwithnextsessionassumption;legacyB/D availabilityisassumedmodel,holdingsquarterendnotpublicdate','evidence':['common_cleaning_protocol.json'],'next':'storefullfactrowswithunknownactualtime;explicitapprovedmodelseparate;no automaticlag45'},
 {'id':'GLOBAL-BASE-004','status':'OPEN_FINANCIAL_EXTENSION','severity':'fullfieldcoveragegap','object':'fundamentals105numbers;54publicreader,60fullQA,45notfullnumericQA','fact':'noall112columnwide typedsource materialization;on-demandfactsnotfullbase','evidence':['field_coverage_303.json',str(D/'reader_increment_v1/reader_contract.json'),str(D/'coverage_and_status.json')],'next':'reuseDkernel/cardsemantics,one112fieldpass;retainAR/MRwithoutfutureasofselection'},
 {'id':'GLOBAL-BASE-005','status':'LOCAL_ISOLATION_RETAINED','severity':'partialusesonly','object':'55preordinaryseparationrows;missingpublictimes/historicalindustry/unknownunitroles','fact':'typedstoragecancompletewithflags;notpermissionforunsupportedfeature/returnuse','evidence':[str(STAGE/'B_行情资格规模/missing_prices_increment_v1/issues.json'),'common_cleaning_protocol.json'],'next':'field/object/purposeisolation,nozerooridentityguess'},
 {'id':'GLOBAL-BASE-006','status':'PEER_CONTRACT_PENDING_INTEGRATION','severity':'batchdependency','object':'A42/C33contracts','fact':'A42actualcontractread;C33newcontractnotyetbound;latestcontrollerphysicalordinaloverridesAoldCSVrequirement','evidence':['peer_contract_adoption.json'],'next':'controllerhandofffinalC/AhashbeforeG1/G3implementation;inventorynotblocked'},
 {'id':'GLOBAL-BASE-007','status':'PROPOSED_TYPE_PRECISION_CHECK','severity':'localnumericrepresentation','object':'decimal256(76,18)proposednonpricefields','fact':'fixedwidthchoiceisproposal,notfulltokenproof;sourceexceptionmustnotberounded/truncated','evidence':['field_coverage_303.json','implementation_plan.json'],'next':'onepassDecimalroundtrip;unrepresentablecellsNULL+PRECISIONreason+exactrawref;reportcountbeforepurposeacceptance'},
 {'id':'GLOBAL-BASE-008','status':'SCHEMA_ABSENCE_RECORDED','severity':'fieldabsence','object':'insiders.issuername existsdictionarybutnotactual23fieldarchive','fact':'dictionary426=303physicalfields+123supportdefinitions;noinvented304thphysicalcolumn','evidence':['dictionary_support_123.csv','table_coverage_14.json'],'next':'retaindefinitionSCHEMA_ABSENT;normalizeactual23fields;Ccontractmayclarifynotglobalblock'}]
put('issues.json',{'task':'globalbaseinventory','recorded_at':now,'issues':issues,'formal_project_ledger_not_modified':True})
rows='\n'.join(f"| {r['table']} | {r['fields']} | {r['rows']:,} | {'复用全行类型化行情' if r['table']=='stocks' else '仍需全表规范输出'} |"for r in t)
batches='\n'.join(f"| {x['batch']} | {', '.join(x['tables'])} | {x['new_source_rows']:,} | {x['source_bytes_upper_bound']/1e6:.1f} MB |"for x in plan['batches'])
md=f'''# 14表公共清洗底座盘点与实施设计

盘点和设计已完成，公共底座实现尚未启动，不能宣布全局清洗完成。更新时间 {now}。当前范围仅阶段5，待中控核实并派发真正实施。

## 当前真实覆盖

[14表清单]({OUT/'table_coverage_14.json'})来自实际Parquet footer、归档audit和package manifest，合计204,844,137行、303个物理字段、4,394,203,930字节Parquet。14表原归档全部string。归档严格CSV解析、重复检查和0重复删除的记录只证明结构审计，未替代数值、日期和空值规范化。

{rows}

已有股票行情64桶及隔离区确实物化全部45,635,360源行的10字段类型；它们不能被原归档string结论否定。新公共all-row入口注册既有64桶和原1289行quarantine，合计45,635,360条来源事实，不再全扫或复制45m价格。1234行ordinary overlay仅按source_ref补充身份和用途，不追加成新来源行；剩余55行保留原事实和隔离状态。普通股用途视图另选已验overlay绑定，不能拿用途不支持当全局丢行理由。

其余13表、159,208,777行、293源字段尚无完整通用规范输出。这个293包括合法文本字段，不是293个数值列。财报105数值列中已有60列全源QA、54列按需读取能力，尚未物化112字段全表规范事实。行动723,993行已有全行语义/单位/来源ordinal注释，但date及value原列仍为字符串，不能算公共date/null/variant类型协议已完成。daily旧市值checkpoint和489,677个延期键只覆盖选中用途，不是40m估值全表10字段清洗。13F缺PIT不妨碍其全表规范存储。

[303字段逐项清单]({OUT/'field_coverage_303.csv'})逐字段给出原文件、实际类型、原单位、规范字段/目标类型/单位转换、既有代码与物化范围、日期/空值/稳定键/重复QA/质量标记和剩余批次。[JSON版]({OUT/'field_coverage_303.json'})保留完整字段说明和接口路径。426条字典中另外123条是actiontypes、eventcodes、TABLE-DESCRIPTIONS及缺于实际文件的insiders.issuername，已单列[字典支持项]({OUT/'dictionary_support_123.csv'})，不造第304个源字段。

## 公共层边界

[公共协议]({OUT/'common_cleaning_protocol.json'})和[接口草图]({OUT/'reader_schema_sketch.py'})为待实施版本。草图主动抛NotImplementedError，不是已可消费新reader。

原值通过持久冻结输入+source_file_id+parquet_physical_ordinal精确回查；行号为该输入Parquet的rowgroup前缀计数+offset。csv_logical_ordinal保持NULL/NOT_RECONSTRUCTED，旧DISTINCT可能重排，不能把Parquet行号冒充CSV记录号，也不为恢复CSV顺序重解压ZIP。异常原值必须保留精确raw_ref，action/event变体原文还内联保留。不会删除原归档。

文本不用pandas默认NA词表，不全局strip、大小写或Unicode折叠。数字、日期、bool失败均保留源行和具体原因，未知不填0，合法负利润、零值和未来到期日不通用删除。非价格数值拟用decimal256(76,18)，须逐值精确回转，不能为适配类型截断；已有行情float64与质量证据复用。具体精度可表示性尚未全源验证，实施时超界单元保留raw_ref及局部状态。

真实published_at/available_at未知则NULL。模型时点仅写assumed_available_at并带model_id。旧B/D的next-session-close available_at在新公共视图中明确映射为假设列，不改旧冻结包。13F季末不能自动加45日冒充披露；事件生效日和内部人交易日不能冒充公开时刻。全量规范事实存储完成，与可做历史特征或经济收益是不同验收结论。

close、closeadj、closeunadj分别保留拆股调整、含分配调整和名义原始价格基准。raw nominal价格用途明确取closeunadj，通用monthlybar.close不能冒充名义股价，也不从仅一个closeunadj捏造名义OHLC。NYSE或Nasdaq样本过滤、窗口、频率、方向、截尾和标准化属于下游，不决定哪些已购源行能规范存储。

候选键不是删重命令。全表源行、合法重复、修订、行动多腿和内部人申报行均保留；新类型转换造成的键碰撞要标记，不用DISTINCT消除。研究视图先选最新已可用来源再判质量，最新无效不得退旧好值。原始AR/MR版本在基础层都存储，禁止以遥远未来决策clock调用旧D选择器后把结果当原始底座。

## 实施批次与预计读量

[具体批次设计]({OUT/'implementation_plan.json'})为每批列出依赖、复用对象、工作量和验收条件。A42元数据合同已实际读取，C33合同单独负责；B不另造行动或财报语义引擎。[接入记录]({OUT/'peer_contract_adoption.json'})显式处理A草案CSV行号要求与最新物理行号澄清的覆盖关系。当前没有实际接入新数据层。

| 批次 | 表 | 需新处理源行 | 原归档读量上界 |
| --- | --- | ---: | ---: |
{batches}

剩余原归档总量约3.205GB，计划每表一遍。表中读量是原归档压缩字节工作量，不是实测OS I/O，不含读取旧adapter输出/新结果验收。stocks仅注册，不再读45m原始数值。actions优先在已有注释输入上补类型和协议，避免重复解释71类字典；财报复用D原生字段解析、版本和nonreliance机制，扩为105数值列，采用宽表避免按因子展开。

按拟定固定类型计算，新写固定标量未压缩payload约30.19GB，尚不含文本、QC、索引和spill，压缩大小未测。当前约{s["disk_free_bytes_metadata_only"]/1e9:.2f}GB空闲为盘点时元数据观察，不需删档或扩容。真正派发前重核容量，以首个已授权行组作为首个正式提交part估计压缩与临时空间，不为测容量扔掉整遍扫描。

[检查点协议]({OUT/'checkpoint_and_incremental_protocol.json'})按输入rowgroup事务提交，源/代码/schema/policy全绑定，part读回后receipt最后原子提交。恢复仅跳过绑定一致且验证过的已提交行组，失败只重做未提交行组。source_scan_complete不等于data_complete。跨part键检查只读新产物键投影，不第二遍扫原源。后续新快照保留新版本，不能仅用最大date水位忽略历史修订。

## 验收与未完成

本批通过的是14表/303字段真实覆盖盘点和可实施设计验证。[盘点检查]({OUT/'inventory_checks.json'})与[设计检查]({OUT/'design_checks.json'})分别记录证据。正式清洗需证明每表所有源行可定位、字段状态计数可对账、全局键冲突保留、单位和真实/假设时点分开、独立原源行核对及公共reader实际采用。存储可完整保留未知用途，不能用一句限制假装该用途已就绪。

[问题明细]({OUT/'issues.json'})列出全表输出缺口、财报扩展、时点未知、55行ordinary隔离及同行合同接入。尚未启动全量清洗、没有新通用数据层或reader实现、没有扫描/重写数GB包，未做因子、标签、IC、分组、回测或外部模型调用。所有旧B/C/D和控制目录只读，正式阶段状态仍由中控维护。

## 持久记录和复现

本目录的manifest、输入绑定、schema合同、操作与问题记录是持久技术证据，不依赖会轮换的Beacon原始遥测。没有配置Beacon或Hook，不能宣称它们已接入或强制拦截有效；不删除正式记录腾空间。

实际命令从项目根目录运行：

```sh
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'inventory.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'design.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'finish_inventory.py'}'
```

三者只读取metadata、小字典、代码和已有证据，写本独占目录。除426行字段字典外，本批盘点程序没有读取14表数据行。前期还读取过已购tickers的table单列小表统计，未全扫任何大表。本次设计没有赋予后续实际清洗作业新授权，交付后等待中控派发。
'''
(OUT/'REVIEW.md').write_text(md)
put('design_checks.json',{'status':'PASS_EXHAUSTIVE_IMPLEMENTABLE_DESIGN_ONLY','14tables_303unique_fieldmaps':True,'normalizednames_unique_eachtable':True,'all303mapped_to6batches':True,'all14footer_rows_bytes_schema_reread':True,'13table_rowcount159208777_reconciles':True,'separateActualAndAssumedClocks':True,'physicalParquetOrdinalDistinctFromCSV':True,'close_closeadj_closeunadj_distinct':True,'no_table_runtime_implemented':True,'sketch_not_implemented_guard':True,'owner_field_counts':owner_counts,'raw_scans':0,'big_hashes':0})
with (OUT/'operations.jsonl').open('a')as o:o.write(json.dumps({'time':now,'actor':'B-globalbase','record_type':'persistenttechnicaldelivery','scope':'metadata/code/evidenceinventory andconcretedesign','observed':'14tables204844137rows303fields;13tables159208777rowsneedgeneraltypedoutput','decisions':['reuse existingstockshardsandC/Dkernels','physicalParquetrowref,CSVordinalNULL','actualavailabilityNULLseparateassumedmodels','sixbatchesnotstarted'],'authorization':'REDACTED','evidence':['inventory_summary.json','field_coverage_303.json','common_cleaning_protocol.json','implementation_plan.json'],'no_formal_state_update':True},ensure_ascii=False)+'\n')
put('change_log.json',{'time':now,'before':'purpose-specificB/C/Dpackages accepted;no14tablecommoncleaninglayer','after':'exhaustiveinventory andproposal;no source bytes rewritten','latestclarifications_adopted':['persistentrecordsnotrotatingtelemetry','actualvsassumedclock','closeunadjnominalroute','ParquetphysicalvsCSVlogicalordinal'],'status_labels':{'current_effective':'frozenoldpackages only underpreviousscope','proposed':'thiscommonprotocol/types/reader/modules/sixbatches','pending':'controllerreviewandnewimplementationdispatch','not_verified':'globalnormalizeddataandreaderexecution;allsourceprecision/usePIT'}})
print(json.dumps({'status':'PASS_INVENTORY_AND_PROPOSED_DESIGN_ONLY','tables':14,'fields':303,'remaining_rows':159208777,'entry':str(OUT/'REVIEW.md')},ensure_ascii=False))
