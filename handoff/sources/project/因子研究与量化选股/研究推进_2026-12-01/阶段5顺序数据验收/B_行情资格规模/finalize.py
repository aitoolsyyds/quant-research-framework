"""Write local B5 review entry/contract after actual audit;does not alter formal project status."""
import json,hashlib,datetime,sys,platform
from pathlib import Path
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');BOARD=ROOT/'因子研究与量化选股';B=BOARD/'研究推进_2026-12-01/B_数据适配'
def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(OUT/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
now=datetime.datetime.now(datetime.timezone.utc).isoformat();v=read(OUT/'validation.json');assert v['status']=='PASS_WITH_PURPOSE_LIMITS';assert read(OUT/'calendar_qc.json')['status']=='PASS'
vm=read(B/'full_vendor_size_v1/run_manifest.json');assert vm['status']=='COMPLETE' and vm['data_complete'] and vm['source_scan_complete']
assert all(sha(p)==h for p,h in vm['code_sha256'].items())
assert sha(vm['checkpoint_path'])==vm['checkpoint_sha256'] and sha(vm['output_path'])==vm['output_sha256']
s=Path(vm['source']['path']);assert s.stat().st_size==vm['source']['bytes'] and s.stat().st_mtime_ns==vm['source']['mtime_ns']
f=pq.ParquetFile(s);assert f.metadata.num_rows==40067363 and f.num_row_groups==327
put('vendor_input_binding_check.json',{'status':'PASS','code_sha256':vm['code_sha256'],'checkpoint_and_9MB_panel_sha256_match_frozen_manifest':True,'source_stat_footer_match':True,'no_737MB_source_hash':True,'time':now})
contract={'version':'B5-purpose-data-contract-1.0','stage':5,'scope_status':'PARTIAL_PURPOSE_SPECIFIC','controller_acceptance':'PENDING','no_stage6_authorization':True,
 'canonical_qualification_entry':str(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'),
 'identity':{'key':'SHARADAR:permaticker','meaning':'native security/share-class ID,not company/PERMNO','exact_id_guard':'frozen size_adapter_v1_1 Decimal-based positive integer;no bool/fraction/nonfinite/ambiguous string','mapping':'exact snapshot ticker lookup;NA literal retained;unknown isolated;no current exchange membership substitution'},
 'purposes':{
  'daily_close_OHLCV':{'status':'PASS','coverage':'45634071 mapped observations over21050 native IDs;source spans retained including pre2010','availability':'first exchange session strictly after source date at its actual close;available_at<=aware UTC consumption clock','quality':'purpose_field_quality_ready is field-only;available filter separate;bits0..6 values,7OHLC-order,8session,9availability','units':'OHLC/volume source split-adjusted;closeadj additionally dividends/spinoffs;closeunadj nominal;never apply second adjustment','zero_volume':'2192671 retained observations,not tradability/fill proof','exclusions':'1289 unknown-ticker source rows quarantined;38qualified canonical keys have no mapped history;no fabricated warmup','economic_returns':'not certified here,C owns rights/terminal proceeds'},
  'weekly_monthly_bars':{'status':'PASS_INTERFACE_AND_21_CASES','method':'per native ID and fixed snapshot;first open/maxhigh/minlow/lastclose/sameunit volume sum;actual sessions;missing or partial periods not usable','source':'complete single-security daily history,not sparse512-row sample;week calendar from sessions,not monthly boundary table','time':'max source availability per bar;complete alone insufficient;asof<=bound calendar required','coverage':'global index/calendar sufficiency counts only;not generated full-market synthesized panel'},
  'historical_qualification':{'status':'PASS_CONDITIONAL','canonical_keys':489882,'backcast_assumption_keys':330288,'paired_subset_keys':159594,'rules':'historically Nasdaq-listed ordinary under vendor reconstruction;source lasttrade inclusive,explicit unit separation not backfilled,ADR unknown excluded,SIC6798proxy explicitly limited','basis':'effective date-state reconstruction;not certified event announcement-known-at;paired subset not entire population','delayed':'query actual aware date using C frozen v1.1;489677delayed keys,201added406removed vsoriginal;calendar period guard checked'},
  'vendor_marketcap':{'status':'PASS_CANONICAL_SNAPSHOT_DIAGNOSTIC','field':'vendor_reported_marketcap_snapshot_USD','keys':489882,'values':480622,'unit':'daily.marketcap source USDmillions times1000000 once','clock':'original canonical monthendclose+1sec ONLY','selection':'latest available source first,then finite positive andage<=10sessions;invalid latest never fallback;source date/ordinal retained even stale','availability':'date-only first strictly-next exchange sessionclose;not measured vendor delivery','lastupdated':'330630late warnings retained;not strict vintage PIT','not_claimed':'exact classME/companyME or independently certified sharefactor;ARproxy not mixed','other_clocks':'WAIT_SCOPE;cannot infer later-clock latest input from old canonical checkpoint'},
  'historical_named_industry':{'status':'WAIT_SCOPE','value':'null UNKNOWN_HISTORICAL_INDUSTRY','reason':'current sector/industry/Fama/SIC labels do not establish historical known taxonomy;conditional SIC effective reconstruction only','needed':'historical industry taxonomy/effective dates with availability/version evidence'},
  'strict_vintage_or_exact_class_company_ME':{'status':'WAIT_SCOPE','reason':'source snapshot revisions/MEentity scope not certified;scalemarketcap current max never backfilled'},
  'calendar':{'status':'PASS_ENGINEERING_REFERENCE','source':'bound XNAS alias to XNYS exchange_calendars4.13.3','checked_sessions':7295,'scope':'1997-12-31..2026-12-31 native open/close equality,halfday,DST,nextsession;future schedule not observed prices;not security tradability'}},
 'interfaces':{'file':str(OUT/'interfaces.py'),'functions':['canonical_keys()','prices_asof(permaticker,as_of,start=None,end=None,fields=(close,))','bars_asof(permaticker,as_of,frequency,start=None)','qualification_at(as_of,period_id,permatickers=None)','vendor_size_snapshot(score_month,as_of=None,permaticker=None)'],'historical_industry':'no invented interface;null retained'},
 'unaffected_domains':'C actions/economic returns and D financials/holdings remain separately owned','not_run':['factor raw values','scores','IC','labels','groups','backtests','effect comparisons','new scans of737MB daily or multiGB stocks','new cross-provider jobs']}
put('cleaning_qualification_size_contract.json',contract)
coverage=read(OUT/'coverage_qc.json');qual=read(OUT/'qualification_qc.json');size=read(OUT/'vendor_size_qc.json')
rows=[['quote_source',45635360,45634071,1289,'mapped observations;quarantine local'],['canonical_qualification',qual['source_rows'],489882,qual['source_rows']-489882,'source rules/exclusion reasons qualification_qc.json'],['mapped_history_for_qualified_keys',489882,489844,38,'two native IDs have no mapped store history'],['available_at_least1_daily',489882,489714,168,'first-next-close policy andobserved start'],['vendor_snapshot_value',489882,480622,9260,'9140no available,70stale,50invalid'],['historical_named_industry',489882,0,489882,'WAIT_SCOPE,null;does not remove rows from other uses']]
pd.DataFrame(rows,columns=['purpose','before','usable_or_retained','excluded_or_null','reason']).to_csv(OUT/'data_funnel.csv',index=False)
issues=[{'id':'B5-PRICE-001','status':'OPEN_LOCAL_ISOLATION','severity':'local coverage','object':'native641563(current VESI) /641950(current EVRL);38qualified keys,dates inwarmup_coverage','evidence':'coverage_qc.json;quote_qc.json','fact':'1289unknown source ticker rows BKHA/MACI remain quarantined;separately these2native IDs have no mapped complete history;no unverified alias linkage asserted','action':'mark affected history/warmup unusable;no guessed remap','closure':'source-native identity mapping for these exact source rows plus separate corrected derivative and regression;not authorized extra provenance hunt'},
 {'id':'B5-QUAL-001','status':'CONDITIONAL_ACCEPTANCE_REQUESTED','severity':'material interpretation','object':'330288backcast keys/159594paired keys2010..2025','evidence':'qualification_qc.json;qualification_by_month.csv','fact':'no omitted exchange/SIC changes assumed;paired does not certify original disclosure time','action':'retain basis andpaired sensitivity dimension,no whole-population claim','closure':'controller adopts conditional purpose or supplies broader historical evidence'},
 {'id':'B5-IND-001','status':'WAIT_SCOPE','severity':'blocks historical industry attribution only','object':'all489882canonical keys','evidence':'industry_qc.json','fact':'named historical industry not verified,current names notbackfilled','action':'null;noindustry attribution/neutralization','closure':'historicaltaxonomy/effective/availabilitydata reviewed'},
 {'id':'B5-SIZE-001','status':'WAIT_SCOPE','severity':'blocks delayed-clock marketcap use only','object':'C489677delayed keys','evidence':'vendor_size_qc.json;boundary_checks.json','fact':'canonicalcheckpoint loses some intervening daily rows;cannotcertify latest at laterclock','action':'consumer rejects noncanonicalclock','closure':'separate authorized delayed-clock extraction/checkpoint;no scanstarted'},
 {'id':'B5-SIZE-002','status':'LIMITED_TO_SNAPSHOT_DIAGNOSTIC','severity':'material interpretation','object':'480622numeric values,330630lateupdated warnings','evidence':'vendor_size_qc.json','fact':'exactclass/companyME andstrictvintage notcertified','action':'namedvendor_reported_marketcap_snapshot_USD;warn/no backfill current bins','closure':'scope-specificentity/versionevidence if required'},
 {'id':'B5-QA-001','status':'FIXED_AND_RECHECKED','severity':'local audit harness','object':'audit_stage5.py/interfaces.py','evidence':'audit_attempt1_failed.log;audit_attempt1.py.txt;validation.json','fact':'initial import path and missing-history NaN handling corrected;full attempt1 later failed comparing python date toTimestamp','action':'explicit module path/date normalization;missing native histories zero coverage;final117checks passed','closure':'observed final executablepass;does not alterolddata'},
 {'id':'QR-SIZE-BUILD-001','status':'RECOMMEND_CONTROLLER_CLOSE_TECHNICAL_FAILURE_ONLY','severity':'inherited','object':'old full_vendor_size_v1','evidence':'vendor_size_qc.json;vendor_input_binding_check.json','fact':'old retry count2andfailed manifest retained;currentcomplete panel/code/checkpoint actual checks pass','action':'nooldjob resumed,no40m scan inB5','closure':'controller independentacceptance,not B editingformalstate'},
 {'id':'QR-DELAY-PERIOD-001','status':'RECOMMEND_CONTROLLER_CLOSE','severity':'inherited','object':'C v1.1 periodguard','evidence':'delayed_qualification_qc.json;validation.json','fact':'202013rejected,legit201001atFeb1accepted','action':'frozenCcode unchanged','closure':'controller independentacceptance'}]
put('issues.json',{'task':'B5','recorded_at':now,'issues':issues,'formal_project_ledger_untouched':True})
entry=OUT/'REVIEW.md'
if entry.exists() and not (OUT/'REVIEW_initial.md').exists():(OUT/'REVIEW_initial.md').write_bytes(entry.read_bytes())
text=f'''# B5 行情、资格和规模数据验收入口

本批交付为 PARTIAL，按用途分别判断。实际程序检查通过，待中控独立验收；本页不是项目正式阶段状态。更新时间 {now}。

| 用途 | 执行检查结论 | 范围和限制 |
| --- | --- | --- |
| 日频 close/OHLCV | PASS | 45,634,071 行映射行情，21,050 类股。字段质量与可用时点分别检查。|
| 日周月合成 | PASS 接口和21案例 | 本批复核两个真实周期及缺日、零量扰动；全池只有覆盖统计，未合成全池周月面板。|
| 历史资格 | PASS 条件用途 | 489,882 原时钟键，其中330,288依赖回推假设，paired159,594不是完整总体。|
| 延期资格 | PASS 条件用途 | 489,677 键。实际日期状态查询和无效月份拦截已复核。|
| vendor snapshot 市值 | PASS 原时钟诊断 | 489,882 键完整，480,622数值，9,260局部缺失。保留330,630条late lastupdated警示。|
| 延期时钟市值、精准类股或公司ME、严格历史发布版本 | WAIT_SCOPE | 原市值面板不可直接替代。|
| 历史命名行业 | WAIT_SCOPE | 保持null，不以今日行业回填历史。|

## 当前有效

[用途合同]({OUT/'cleaning_qualification_size_contract.json'})规定单位、键、时间和排除规则。[只读接口]({OUT/'interfaces.py'})复用旧行情、合成、资格及规模读取器，不建立第二套数据仓库。价格读取保留字段质量标志；仅 `available_at <= as_of` 的记录进入返回值。字段质量通过仍不证明可以成交。

[验证明细]({OUT/'validation.json'})共 {v['check_count']} 项通过。[日历检查]({OUT/'calendar_qc.json'})逐项对比7,295个交易日的开收盘时钟。[输入绑定]({OUT/'input_bindings.json'})记录真实代码、规则和证据版本。[市值绑定]({OUT/'vendor_input_binding_check.json'})核现成代码、checkpoint及9MB面板hash，737MB源仅核stat/footer。

[清洗与排除数量]({OUT/'data_funnel.csv'})和[逐键预热覆盖]({OUT/'warmup_coverage.parquet'})保留局部缺失。168个合格键在原时钟没有至少一个已可用日观察；其中38个涉及两只未映射证券。预热历史按原源范围保留，未从2010年截断。全池源跨度内缺口为0的结论依赖已有全行唯一性和非交易日QA，加本批footer、首末日及日历数量核对，不冒称重新逐值扫描。

## 待中控验收和材料缺口

[问题明细]({OUT/'issues.json'})列出38键行情缺失、回推假设、历史行业、延期时钟市值和snapshot解释边界。历史行业不能进入归因或中性化；延期市值接口主动拒绝。上述用途等待所需材料或另派范围，不扩大为全项目停止。

`QR-SIZE-BUILD-001` 的旧构建失败现场与2次源扫描历史均保留，B5未恢复旧作业。现成完整面板的读回结果供中控判断是否关闭原技术问题。`QR-DELAY-PERIOD-001` 的修正行为已实际复核，正式问题台账由中控更新。

## 已被替代和未验证

[初始入口]({OUT/'REVIEW_initial.md'})的IN_PROGRESS状态由本页交付状态替代。旧v1资格入口不可用于本批资格；唯一入口是review_batch_v2_1。所有旧B、C产物保持只读。

未做因子原值、评分、未来收益、IC、分组或回测，未进入第6步。未生成全池技术指标或全池周月数值库。未验证严格vendor历史发布版本、官方逐股可交易日历、完整历史行业。没有新增跨厂商任务或付费原表外发；A公共定义审查未作为本批数据QA通过证据。

Beacon在本批未接入或验收。本页只提供独占技术入口；项目唯一正式状态仍为 [推进状态]({BOARD/'中控/新中控接手_2026-12-01/推进状态.json'})。本任务不配置Beacon、Hooks或全局自动化。

## 复现命令

从项目根目录执行以下命令。它们只写本独占目录；`audit_stage5.py` 读取现成库、投影小样及指定原始行组，不启动40m源扫描。

```sh
PYTHONDONTWRITEBYTECODE=1 因子研究与量化选股/.venv/bin/python '{OUT/'calendar_native_check.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'audit_stage5.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'finalize.py'}'
```

接口调用需要timezone-aware的 `as_of`。例如 `prices_asof('199059','2020-08-31T20:00:00Z',start='2020-08-28',end='2020-08-28')` 在恰可用时返回该观察；前一秒返回空。`vendor_size_snapshot(202008,permaticker='199059')` 只支持原月末clock。`qualification_at` 的时期标识与实际观察时钟分开，不能用原月末资格代替延期日期状态。
'''
entry.write_text(text)
with (OUT/'changes.jsonl').open('a') as f:f.write(json.dumps({'time':now,'actor':'B5','before':'IN_PROGRESS;old outputs read-only','after':'PARTIAL_PURPOSE_SPECIFIC;local actual checks complete,pending controller','reason':'stage5 assigned data QA completed;material uses explicitly WAIT_SCOPE','authorization':'controller B5 new stage5 delegation;latest2026-12-01AGENTS','evidence':['validation.json','calendar_qc.json','vendor_input_binding_check.json','issues.json'],'old_scope_not_resumed':True},ensure_ascii=False)+'\n')
with (OUT/'operations.jsonl').open('a') as f:f.write(json.dumps({'recorded_at':now,'actor':'B5','event':'delivered local review entry andcontract','result':'PARTIAL_PURPOSE_SPECIFIC_PENDING_CONTROLLER','evidence':'REVIEW.md;cleaning_qualification_size_contract.json;manifest.json'},ensure_ascii=False)+'\n')
files={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)} for p in OUT.iterdir() if p.is_file() and p.name!='manifest.json'}
put('manifest.json',{'version':'B5-1.0','data_audit_complete':True,'scope_status':'PARTIAL_PURPOSE_SPECIFIC','controller_acceptance':'PENDING','created_at':now,'input_binding':'input_bindings.json','snapshot':'sharadar-full-history-2026-12-01-fixed-snapshot','files':files,'executed':{'python':sys.executable,'python_version':platform.python_version(),'pandas':pd.__version__,'pyarrow':pa.__version__,'audit_exit_code':0,'calendar_exit_code':0},'checks':v['check_count'],'extra_vendor_jobs':0,'raw_source_full_scans_this_batch':0,'frozen_old_outputs_not_modified':True,'remaining':'issues.json;no next stage started'})
print(json.dumps({'status':'PARTIAL_PURPOSE_SPECIFIC_PENDING_CONTROLLER','checks':v['check_count'],'files':len(files),'entry':str(entry)},ensure_ascii=False))
