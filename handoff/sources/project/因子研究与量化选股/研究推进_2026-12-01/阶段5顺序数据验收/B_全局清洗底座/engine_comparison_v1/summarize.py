"""Summarizeonlyequivalentactualruns;recommendationsarenotproductioncontractedits."""
import json,statistics,sys,os,time,platform,psutil
from pathlib import Path
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from prepare import OUT,put,sha,SOURCE
runs=json.loads((OUT/'formal_runs.json').read_text())['runs'];assert len(runs)==40 and all(r['status']=='PASS'and r['worker_exit_code']==0 for r in runs)
inputmeta=json.loads((OUT/'input_cache_manifest.json').read_text());gold=json.loads((OUT/'golden_manifest.json').read_text());stats=[]
for mode in ['strict76','layered128']:
 for engine in ['python_pandas','arrow_duck_qc','duck_sql_hybrid','polars_stream_hybrid']:
  x=[r for r in runs if r['engine']==engine and r['mode']==mode];assert len(x)==5;times=[r['wall_seconds']for r in x]
  phases={name:statistics.median(sum(d[name]for d in r['datasets'])for r in x)for name in ['load_seconds','convert_qc_pack_seconds','write_seconds','readback_oracle_compare_seconds']}
  stats.append({'mode':mode,'engine':engine,'n':5,'median_seconds':statistics.median(times),'min_seconds':min(times),'max_seconds':max(times),'failure_count':0,'median_peak_RSS_bytes_5ms_sampled':statistics.median(r['rss_sampled_peak_bytes']for r in x),'median_rss_increment_bytes':statistics.median(r['rss_sampled_increment_bytes']for r in x),'median_ru_maxrss_bytes_wholeprocess':statistics.median(r['ru_maxrss_process_lifetime_bytes']for r in x),'median_output_bytes':statistics.median(r['output_bytes']for r in x),'rows_per_run':x[0]['rows'],'median_cpu_seconds':statistics.median(r['cpu_seconds']for r in x),'phase_medians':phases})
put('performance_summary.json',{'status':'PASS_40_EQUIVALENT_INTERLEAVED_MEASUREMENTS','groups':stats,'raw_source_rowgroup_reads_total':4,'cache_conditions':'sameonce-pinnedIPCinput;warmOSpagecache;freshworkerimportsoutsideclock;cachedinputload+actualconvert+write+fulloraclecomparisoninsideclock','not_proved':['coldsourcefulltableperformance','all204mfieldprecisiondistribution','globalproducerimplementationthroughput','submillisecondabsolutepeakmemory'],'no_claim_native_DuckDB_orPolars_supports76':True})
pd.DataFrame([{k:v for k,v in r.items()if k!='phase_medians'}for r in stats]).to_csv(OUT/'performance_summary.csv',index=False)
layout=json.loads((OUT/'layout_results.json').read_text());layoutstats=[]
for mode in ['dense_row_metadata','virtual_sparse']:
 x=[v for v in layout['runs']if v['mode']==mode];values=[v['wall_seconds']for v in x];layoutstats.append({'mode':mode,'n':5,'median_seconds':statistics.median(values),'min_seconds':min(values),'max_seconds':max(values),'output_bytes':x[0]['bytes'],'rows':x[0]['rows'],'scope':'cachednormalizedload+write+readbackreconstruct+fullcompare;notconversionenginebenchmark','RSS_not_independently_comparable':'sameprocessreusesallocator andbothconstructexpectedmetadata;no productionmemoryclaim'})
put('layout_summary.json',{'status':'PASS_VALUE_EQUIVALENT_LAYOUTS','groups':layoutstats,'bytes_saved':layoutstats[0]['output_bytes']-layoutstats[1]['output_bytes'],'fraction_saved':1-layoutstats[1]['output_bytes']/layoutstats[0]['output_bytes'],'time_conclusion':'rangesoverlap;notmeasurablyfaster,virtual/sparsemedianisslowerhere','needs_acceptance':'proposalonly;no productionlayoutedited'})
valid=0;realnumeric=0;wide=0
for ds in inputmeta['datasets']:
 for spec in inputmeta['schemas'][ds['name']]:
  if spec['kind']=='number'and not ds.get('artificial',False):
   st=next(g for g in gold['datasets']if g['name']==ds['name'])['field_stats'][spec['name']];valid+=st['flags'].get('0',0);realnumeric+=ds['rows'];wide+=st['wide_valid_cells']
put('precision_equivalence.json',{'status':'PASS_SHARED_EXACT_GUARDS_AND_WIDE_FALLBACK','real_numeric_cells_checked':realnumeric,'real_valid_numeric_cells':valid,'real_valid_gt38precision_cells':wide,'fixture_wide_valid_cells_preserved':sum(next(g for g in gold['datasets']if g['name']=='artificial_hardcases')['field_stats'][s['name']]['wide_valid_cells']for s in inputmeta['schemas']['artificial_hardcases']if s['kind']=='number'),'reference':'independentPythonDecimalcontext200 withunitpowerbeforequantization;allraw/date/clock/bool/ID/quality/rowscompared','native_naive_casts_disqualified':'DuckDB2.0.1/Polars2.2.0 max38;actualprobes truncateextra18thfractionandunderflow1e-24to0;unmodifiednative76unsupported','hybrid_scope':'commonArrowexact lexical/precision,date/NA/IDguards+native38batchcast+Arrow76widefallback;guardandfallbackcosttimed;notpureSQLorPolarsclaim','layered_schema':'allnumberscanonicalDecimal256comparison;storageprimaryDecimal128 pluswideDecimal256sidecar reconstructedexactly','all_40runs_same_semantic_values_and_schemas':True,'parquet_bytewise_files_may_differ':'samevalues/flags/types/orderverified;encoding/chunklayoutcanchangebytes slightly','all_field_global128_certification':False,'frozencontract_changed':False})
# Persistactualhostloadsampling;do notinterruptotheruserapplications.
procs=list(psutil.process_iter(['pid','name']))
for p in procs:
 try:p.cpu_percent(None)
 except psutil.Error:pass
time.sleep(.2);top=[]
for p in procs:
 try:top.append({'pid':p.pid,'name':p.info['name'],'cpu_percent_200ms':p.cpu_percent(None)})
 except psutil.Error:pass
top=sorted(top,key=lambda p:p['cpu_percent_200ms'],reverse=True)[:10];put('host_load_readback.json',{'cores':os.cpu_count(),'loadavg_now':os.getloadavg(),'top_processes_sampled':top,'other_processes_stopped':False,'formal_loadavg1_range':[min(r['load_start'][0]for r in runs),max(r['load_end'][0]for r in runs)],'formal_CPU_not_exclusive':True,'memory':psutil.virtual_memory()._asdict()})
strict={r['engine']:r for r in stats if r['mode']=='strict76'};ratio=strict['python_pandas']['median_seconds']/strict['arrow_duck_qc']['median_seconds'];small=1-next(r['median_output_bytes']for r in stats if r['mode']=='layered128'and r['engine']=='arrow_duck_qc')/strict['arrow_duck_qc']['median_output_bytes']
put('recommendation.json',{'status':'RECOMMENDATION_ONLY_PENDING_CONTROLLER','primary':'reuseexistingdomaincontractsandadoptsharedArrowvectorprecision/typeguards;PythonexactDecimaloracle/rareexceptions;DuckDBkeyQC/projectiononlyasneeded;no needglobalnewbackendmigration','observed_bounded_speedup_Python_to_Arrow_medians':ratio,'vector_backend_unique_winner':'NO;ArrowandPolarsrangesoverlap;SQLhybridnotfasterhere','Decimal128_recommendation':'allowper-fieldorper-cellguardedfastpathonlywithretainedwidefallbackandexactscalechecks;nomandatoryall38orall76change;thisbenchlayeredstoragehasnoE2Espeedwin','layered_output_fraction_saved':small,'metadata_recommendation':'manifestvirtualconstants+sparseexceptionstate isvalidifrawrefs/defaultmissingprotocolarepreserved;only~1%compressedbytesavedhere,no latencywin;preferforschema/lineagesimplicity,notclaimedlargeperformancegain','fragmentation':'G4G6RGx64 upperbound73536datafiles;boundedmultiRGsegmentsorbyte-targetrotationcanreduceupperbound;tradeoffcheckpointreplayandmemory;not productionimplemented','next':'controller independentlyreview,thenoneboundedfield/batchpilot;do noteditAproductionkernel orfrozenschema automatically','global_implementation_started_by_B':False})
issues=[{'id':'BENCH-NATIVE-PRECISION','status':'NATIVE_ONLY_DISQUALIFIED_HYBRID_PASS','fact':'76unsupportedbySQL/Polars;38directcastsilentlyreducesprecisiononfixtures','evidence':'native_capabilities.json;precision_equivalence.json','action':'exactguardandwidefallbackmandatory;no rawspeedforunsafeversion'}, {'id':'BENCH-SAMPLE-LIMIT','status':'LIMITED_SCOPE','fact':'4rowgroupsreadonce,16384financialrows/122880holdings/74722tickers/426definitions/24artificialcachedrows;notall204m','action':'noallsource38-bitclaimorfulltabletimeextrapolation'}, {'id':'BENCH-DEV-FIXES','status':'FIXED_BEFORE_FORMAL','fact':'loadsamplingNonecomparison failedbeforeanysourceread;DuckDB2usesrelation.to_arrow_table;Arrowintparseleading+exponentneedsstrip+;initialRSSreceiptmax(int)bugfixed','evidence':'runs/smoke_arrow_fixed/receipt.json;initial_hardcase_checks.json;formal_runs.json','formal_failures':0}, {'id':'BENCH-CACHE-LOAD','status':'MEASUREMENT_LIMIT','fact':'warmOSfilesystemcache/sharedmachine;importsoutsideclock;profileoutsideformal;allconversion/write/fullverificationactuallyinside','action':'boundedcachedpipelineonly;notproductionSSDbenchmark'}, {'id':'BENCH-LAYOUT-MEM','status':'NOT_COMPARABLE_PRODUCTION_MEMORY','fact':'layouttrialsruninoneprocessandconstructsamefulloracle;RSScannotprovevirtualmetadataproductionmemorysaving','action':'reportbytesandlatencyonly;mainengineRSSfreshworkerssampled'}, {'id':'BENCH-PIPELINE-OWNER','status':'RESPECTED','fact':'Aownsproductionkernel/G1;Bonlybenchmarkdirectory','action':'recommendationnotautomaticproductionedit'}]
put('issues.json',issues)
labels={'python_pandas':'Python/Pandas精确批处理','arrow_duck_qc':'Arrow向量化＋DuckDB键QC','duck_sql_hybrid':'SQL批转换混合方案','polars_stream_hybrid':'Polars流式混合方案'}
lines='\n'.join(f"| {labels[r['engine']]} | {r['median_seconds']:.3f} | {r['min_seconds']:.3f}–{r['max_seconds']:.3f} | {r['median_peak_RSS_bytes_5ms_sampled']/2**20:.1f} MiB |"for r in stats if r['mode']=='strict76')
phases='\n'.join(f"| {labels[r['engine']]} | {r['phase_medians']['convert_qc_pack_seconds']:.3f} | {r['phase_medians']['write_seconds']:.3f} | {r['phase_medians']['readback_oracle_compare_seconds']:.3f} |"for r in stats if r['mode']=='strict76')
md=f'''# 公共清洗引擎有界实测

在本次缓存小样上，Arrow向量化方案比Python/Pandas精确批处理中位数快约{ratio:.2f}倍。Arrow与Polars混合方案的区间重叠，没有唯一后端赢家。分层Decimal128存储没有端到端速度优势，不建议据此直接改冻结公共合同。版本engine-comparison-v1，待中控独立验收。

## 实际输入、环境和授权

只读取原源4个rowgroup各一次，之后全部方案复用同一份IPC缓存。财报宽表从已读rowgroup确定性抽取16,384行，持仓122,880行，tickers74,722行，descriptions426行，另有明确人工24行边界。共214,436行、1,966,080个真实数值输入单元，其中{valid:,}个按合同有效，样本内没有有效超38位值；这不证明全源38位足够。人工宽值5单元全部保留。见[输入缓存回执]({OUT/'input_cache_manifest.json'})及[精确oracle]({OUT/'golden_manifest.json'})。

运行环境为Python{platform.python_version()}、PyArrow{pa.__version__}、Pandas{pd.__version__}，复用本套餐已有DuckDB2.0.1。Polars原环境未装，按中控追加授权只在本目录runtime安装官方PyPI2.2.0及唯一运行时wheel，无extras、无编译、不改任何既有venv。两个wheel的hash与官方JSON逐项相符，见[依赖回执]({OUT/'dependency_receipt.json'})。[官方Polars2.2.0页面](https://pypi.org/project/polars/2.2.0/)为版本、MIT和Python要求来源。

原盘点设计、A生产kernel与全局catalog未改；无付费原表外发或模型调用。runtime和wheels不参与交付数据目录的大遍历hash，依赖以已核wheelhash绑定。

## 精度先于计时

[本机能力探测]({OUT/'native_capabilities.json'})实际确认DuckDB与Polars原生Decimal最大38位，76位构造失败。直接cast会把19位小数截到18位，把1e-24变0；这些无guard版本不满足合同，不能作为更快赢家。

SQL和Polars正式候选是混合方案，使用同一个Arrow精确语法、单位、精度及元数据guard，再原生批转Decimal128，对有效宽值由Arrow Decimal256保留。guard、fallback、实际SQL执行及Polars `collect(engine='streaming')`均计时。它们不是纯SQL或纯Polars可原生支持76位的证明。日期、NA文本、bool和nativeID的共享契约处理也在计时内。没有map_elements或PythonUDF伪装Polars流式转换。

全部40次正式运行核对所有原字符串、规范值、数据类型、质量码、来源ordinal和行数，和独立Python Decimal200精度oracle相等；含非法数、非有限、单位后超精度、负零、原样NA、合法重复以及naive时区边界。合法重复payload在不同ordinal下保留，没有drop或DISTINCT。Parquet编码字节可略不同，语义和schema逐项相同。

## 端到端结果

每格是同输入5次交错重复，中位数和范围单位秒。计时包含缓存读取、转换与QC、真实Zstd3写出、读回及全部oracle比较；库import和进程启动不在主计时内，启动墙钟另存。1/2线程试跑已执行，正式统一2线程、65536行批次、同rowgroup和压缩设置。每次实际写214,436行、约28.93MB，非lazy计划或空操作。

| 方案 | 中位数秒 | 最小–最大秒 | 5ms采样峰值RSS中位数 |
| --- | ---: | ---: | ---: |
{lines}

[40次原始回执]({OUT/'formal_runs.json'})、[CSV汇总]({OUT/'performance_summary.csv'})及[计时口径]({OUT/'claim_and_protocol.json'})保留全部重复、行数、文件字节、负载和失败。正式失败0/40；开发冒烟失败和原生能力拒绝另记于[问题表]({OUT/'issues.json'})，不混入有效速度统计。

Arrow/Polars区间重叠，应视为无明确速度胜者；SQL混合方案在此样本中没有速度优势。推荐Arrow是因为它已在现有程序中、可直接处理76位、内存和实现复杂度较低，不是跨所有数据规模的最快引擎结论。

## 限制来自哪里

另做了不计入正式结果的cProfile运行，见[profile索引]({OUT/'profiles.json'})。Python路线中约196.6万次数值映射调用，即使做了262144项memo缓存，仍有约57.8万个唯一精确解析；它的转换/QC部分约2.19秒，列式路线约0.72秒，解释约1.47秒实测差值。没有把不同来源版本或浮点近似当优化。

| 方案 | 转换/QC/打包中位数秒 | 写出秒 | 读回核对秒 |
| --- | ---: | ---: | ---: |
{phases}

Arrow剩余约43%时间是写出及核对，改变数值cast不可能消除这一部分。这里包含压缩和内存复制，未做SSD设备饱和测试，不能认定纯磁盘带宽瓶颈。主引擎内存为新进程计时区间每5ms采样RSS，含输入及全量验证缓存；ru_maxrss是全进程另记，不能称精确瞬时峰值或全量生产内存。机器18核且有其他桌面应用负载，未停止别的进程，见[负载记录]({OUT/'host_load_readback.json'})。

## Decimal128与布局试验

分层方案将常用值写Decimal128，宽值另写精确Decimal256 sidecar，读回重构与全76位结果完全相同。Arrow分层中位数1.341秒，范围1.310–1.522秒，较全76位1.278秒略慢；压缩后仅少约{small*100:.2f}%。高位零能被Parquet压缩，不能把内存定长宽度减半直接当作文件减半。建议只保留有guard的按字段/单元快路径候选，不能宣布所有105财报数字都可永久用38位，更不能删掉宽值或换float。

另在相同规范结果缓存上做5次交错的行级常量元数据＋dense质量列，与manifest虚拟常量＋稀疏异常sidecar的写出/读回对比。前者中位数0.522秒、28,962,475字节，后者0.550秒、28,674,613字节，仅约0.99%节省，时间区间重叠。见[布局结果]({OUT/'layout_summary.json'})。该测试不是数值引擎转换计时，且同进程两边都构建完整expected，不能据此宣称生产内存改善。未知真实时点始终NULL，sidecar重建所有缺失状态未改变。

## 文件碎片设计建议

原footer推算G4的RG×64上界29,248文件，G6为44,288，合计73,536。按每表8RG一段上界9,344，32RG一段上界2,560。现有缓存的持仓/财报原键hash64确实触及64桶，但未扫描G4/G6全表桶占用，以上仍是上界，不是假称全源实际文件数。

建议把逻辑检查点和查询服务文件的分段策略分开，采用有内存上限的多RG段或按目标字节轮转，而非每RG每桶单独小文件。段尾原子关闭footer/receipt；失败可重做最多8/32未提交RG，不能把未关闭文件当已完整。宽财报的bucket缓存必须小于窄持仓，不能在内存攒32个宽RG。见[可验证估算]({OUT/'fragmentation_estimate.json'})。本批没有实现这些生产布局改动。

## 结论与复查

优先建议共享Arrow向量化精确guard/类型转换，Python Decimal保留作独立oracle和少量例外，DuckDB用于适当的键QC。Polars已实际运行并非不可用，但此小样没有足以抵消新后端/宽值适配复杂度的速度优势。是否调整Decimal128分层、manifest虚拟元数据或多RG文件段，由中控独立验收后另派小范围实现；A当前小表任务不受本试验阻挡。

可复查脚本为[prepare.py]({OUT/'prepare.py'})、[converters.py]({OUT/'converters.py'})、[bench_worker.py]({OUT/'bench_worker.py'})、[run_comparison.py]({OUT/'run_comparison.py'})和[layout_comparison.py]({OUT/'layout_comparison.py'})。现有cache/正式结果已完成，不要再运行prepare或自动重跑全套。新增验证只能使用缓存。命令和真实childPID在progress及各run回执，正式源码绑定见[harness_freeze.json]({OUT/'harness_freeze.json'})。

这是有界测试与建议，不是全14表清洗完成、生产性能承诺或任何因子有效性结果。
'''
(OUT/'REVIEW.md').write_text(md)
print({'formal_runs':40,'speedup_median_Python_toArrow':ratio,'strictArrow_seconds':strict['arrow_duck_qc']['median_seconds'],'recommendation':'Arrowsharedguard;nofrozencontractchange'})
