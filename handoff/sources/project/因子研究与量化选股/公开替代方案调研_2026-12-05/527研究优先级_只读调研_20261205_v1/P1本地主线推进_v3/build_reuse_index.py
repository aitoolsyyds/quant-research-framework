"""Locate existing P1 work and record adopted versions. No factor/check execution."""
import collections,csv,hashlib,json
from pathlib import Path
from datetime import datetime,timezone

H=Path(__file__).resolve().parent;B=H.parent
R=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股');C=R/'中控/新中控接手_2026-12-01';G=R/'Goal接手推进_2026-12-03';P=R/'本地自动流水线_2026-12-03'
cat=json.loads((R/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46/catalog.json').read_text())['records']
items=[r for r in json.loads((B/'527项完整证据.json').read_text())if r['研究优先级']=='P1'];assert len(items)==12
old=json.loads((B/'12代表指标只读盘点_20261205_v1/盘点证据.json').read_text())
inv=json.loads((P/'month61_autonomous_v1/inventory_v2.json').read_text())
fi=json.loads((C/'自动财报162阶段验收索引_v1.json').read_text())
shared_month_ids=[r['定义ID']for r in items if r['项目分支']in ['MONTH56','REFERENCE5']]
shared_fiscal_ids=[r['定义ID']for r in items if r['项目分支']=='FISCAL162']
assert (len(shared_month_ids),len(shared_fiscal_ids))==(5,7)

# This read adds usable pointers not preserved by the previous count-only inventory.
# Cache it here so later work does not need to re-read the source event log.
cache_path=H/'月度已验收定位缓存.json'
if cache_path.exists():
    saved=json.loads(cache_path.read_text());monthly={r['scope']:r for r in saved['entries']}
else:
    monthly={}
    for r in inv['rows']:
        if r['route']=='ACCEPTED_EXISTING_NO_RECOMPUTE':
            scope=f"month61.{r['bucket']:02d}.{r['year']}"
            monthly[scope]={'scope':scope,'bucket':r['bucket'],'year':r['year'],'keys_entire_MONTH61':r['keys'],
                'locator_type':'original acceptance metadata','metadata_refs':r['official_receipts']}
    log=C/'验收记录.jsonl';raw=log.read_bytes()
    # Bind to the already-inventoried source, do not silently adopt changed history.
    oldpin=old['sources'][str(log)];assert len(raw)==oldpin['bytes']and hashlib.sha256(raw).hexdigest()==oldpin['sha256']
    for line in raw.splitlines():
        e=json.loads(line);scopes=[s for s in e.get('slots',[])if isinstance(s,str)and s.startswith('month61.')]
        for scope in scopes:
            v=e['evidence'];slot=v.get('slots',{}).get(scope,v)
            refs=[x for x in slot.values()if isinstance(x,dict)and 'path'in x]
            _,bucket,year=scope.split('.')
            monthly[scope]={'scope':scope,'bucket':int(bucket),'year':int(year),'event':e['event'],'event_at':e['at'],
                'keys_entire_MONTH61':slot.get('formal_keys'), 'locator_type':'formal event evidence metadata',
                'metadata_refs':refs}
    assert set(monthly)==set(old['monthly']['slots'])and len(monthly)==640
    cache_path.write_text(json.dumps({'source_log':str(log),'source_log_pin':oldpin,'purpose':'new path locator extraction, not repeated value validation',
        'entries':list(monthly.values())},ensure_ascii=False,indent=2))

fiscal={p:{'period':p,'locator_type':'baseline fiscal acceptance index','metadata_refs':[{'path':str(C/'自动财报162阶段验收索引_v1.json')}]}
        for p in fi['baseline_periods']}
for pair in fi['pairs'].values():
    for period,meta in pair['months'].items():
        fiscal[period]={'period':period,'keys_entire_FISCAL162':meta['keys'],'locator_type':'formal fiscal month acceptance',
            'metadata_refs':[pair[k]for k in ['ready','producer_result','independent_receipt']if isinstance(pair.get(k),dict)]}
assert set(fiscal)==set(old['fiscal']['accepted_periods'])and len(fiscal)==88

# Inspect existence/size of UNIQUE metadata pointers, not raw payloads or hashes.
ref_status={}
for entry in list(monthly.values())+list(fiscal.values()):
    for ref in entry['metadata_refs']:
        path=Path(ref['path'])
        if path in ref_status:continue
        if path.name=='dependency_windows.json':raise RuntimeError('Forbidden dependency file')
        exists=path.is_file();ref_status[path]={'exists':exists,'expected_bytes':ref.get('bytes'),
            'observed_bytes':path.stat().st_size if exists else None}
for entry in list(monthly.values())+list(fiscal.values()):
    entry['selected_P1_sources']=shared_month_ids if 'scope'in entry else shared_fiscal_ids
    entry['metadata_pointer_exists']=all(ref_status[Path(x['path'])]['exists']for x in entry['metadata_refs'])
    entry['not_revalidated']=True

owners=[G/'month61_remaining_native',G/'month61_legacy_transfer_v1',P/'month61_execution_E_v1']
monthly_gaps=[]
for r in inv['rows']:
    scope=f"month61.{r['bucket']:02d}.{r['year']}"
    if scope in monthly:continue
    ready=[];partial=[]
    for owner in owners:
        q=owner/'runs'/scope
        if not q.is_dir():continue
        ready.extend(str(x)for x in q.glob('producer_attempts/*/RESULT_READY.json'))
        commits=list(q.glob('baseline/*/commit.json'))
        if commits:partial.append({'root':str(q),'commit_files':len(commits),'retained_partial_dir':(q/'retained_partial').is_dir()})
    state='已生成待验收候选'if ready else'已有部分提交，先保留现场'if partial else'已查的三个现有入口未见完整生成回执'
    monthly_gaps.append({'分支':'月度P1共享5项','范围':scope,'年度':r['year'],'股票组':r['bucket'],
        '状态':state,'现有回执或部分结果':json.dumps(ready or partial,ensure_ascii=False),'处理':'不直接重算；准备启动前先按原责任入口核剩余量'})
months=[f'{y}{m:02d}'for y in range(2010,2026)for m in range(1,13)]
fiscal_gaps=[];rundir=P/'adapters/runs'
fiscal_candidates_by_period=collections.defaultdict(list)
for q in rundir.glob('fiscal162.*'):
    if q.is_dir():
        for period in q.name.split('.')[1:]:fiscal_candidates_by_period[period].append(q)
for period in months:
    if period in fiscal:continue
    yy=int(period[:4])
    # Read the existing run-directory list once, then use exact period membership.
    candidates=fiscal_candidates_by_period[period]
    ready=[];commit=[];partial=[]
    for q in candidates:
        cp=q/f'commit_{period}.json'
        if cp.is_file():commit.append(str(cp))
        if (q/'RESULT_READY.json').is_file():ready.append(str(q/'RESULT_READY.json'))
        parts=list((q/f'period={period}').glob('bucket=*/commit.json'))
        if parts:partial.append({'root':str(q/f'period={period}'),'bucket_commits':len(parts)})
    state='整月已生成待正式验收'if commit else'已有部分股票组提交'if partial else'现有执行目录未见该月提交'
    fiscal_gaps.append({'分支':'财报P1共享7项','范围':period,'年度':yy,'股票组':'整月',
        '状态':state,'现有回执或部分结果':json.dumps(commit or partial or ready,ensure_ascii=False),'处理':'先复用已有提交；缺口不是立即启动或重算授权'})

# Observed in the prior tool read of two small existing metadata/state partitions.
observed={
 'JKP153:cash_at':'SHARADAR_JKP_NATIVE_BALANCE_ANNQTR_cash_at_V5_PROPOSED',
 'JKP153:gp_at':'SHARADAR_JKP_NATIVE_STRICT4Q_gp_at_V10',
 'JKP153:ocf_at':'SHARADAR_JKP_NATIVE_EXPECTED_CASHFLOW_ocf_at_V14',
 'JKP153:op_at':'SHARADAR_JKP_ACCEPTED_NATIVE_OPERATING_op_at_V20',
 'JKP153:saleq_su':'SHARADAR_JKP_NATIVE_LONG_QUARTER_saleq_su_V18',
 'OSAP:2026.10:AssetGrowth':'SHARADAR_NASDAQ_OSAP_STYLE_ANNUAL_MONTHGRID_DIRECT_v2_SESSION_MAPPED_PROPOSED',
 'OSAP:2026.10:ChInv':'SHARADAR_NATIVE_OSAP_ARY_FIELDQA_ChInv_V2_PROPOSED',
 'OSAP:2026.10:Mom12m':'PROJECT_FIXEDSNAP_MONTHLY_RETURN_INPUT_OSAP16_WINDOWS_v1',
 'OSAP:2026.10:High52':'HIGH52_REGISTERED_ADJUSTED_P_SUBEXPRESSION_FIXEDCASE_v1',
 'OSAP:2026.10:MaxRet':'PROJECT_FIXEDSNAP_DAILY_PRICE_INDEX_MAX_AND_POPULATION_SKEW_v1',
 'OSAP:2026.10:ReturnSkew':'PROJECT_FIXEDSNAP_DAILY_PRICE_INDEX_MAX_AND_POPULATION_SKEW_v1',
 'JKP153:ami_126d':'PROJECT_SHARADAR_PRICEINDEX_FF3_DATE_MASK_MONTHLY_FF_RF21_JKP_DAILY_v1'}
registry=[]
for item in items:
    sid=item['定义ID'];c=cat[sid];v=observed[sid];registered=c.get('registration_scope_project_version');assert v in [c['effective_project_version'],registered]
    is_month=sid in shared_month_ids
    registry.append({'指标':item['中文说明'],'定义ID':sid,'本轮采用决定':'沿用已登记Sharadar本地项目版；作者版仅作对照候选',
      '实际已有结果版本':v,'目录有效版本':c['effective_project_version'],'目录登记范围版本':registered,
      '样本版本关系':'与登记范围版本对应；不是新发现数值等价'if v!=c['effective_project_version']else'与目录有效版本一致；仅抽样版本核对',
      '输出选择':'raw'if is_month else'raw_exact，保留精确分子分母；不先损失精度',
      '共享复用索引':'MONTH61_ACCEPTED_INDEX.json'if is_month else'FISCAL162_ACCEPTED_INDEX.json',
      '已验收范围':'2010—2025部分股票组，共640组年度的61项共享结果'if is_month else'2010年1月—2017年3月及2020年12月，88个月的162项共享结果',
      '后续处理':'先按缺口表识别已生成或部分提交，只补真正剩余部分；当前不启动',
      '新外部数据依赖':'本地主线不新增WRDS或PERMNO身份桥依赖；已有数据许可与质量边界仍须遵守',
      '状态政策':'保留FINITE/VALID、SOURCE_NULL和HELD的区别，不以0填补缺失',
      '进入有效性前条件':'完整需要范围、时间可得性和原检查证据满足要求；冻结检验方法及测试时段；当前不检验'})

for filename,rows in [('P1采用与复用决定.csv',registry),('P1待处理范围.csv',monthly_gaps+fiscal_gaps)]:
    with (H/filename).open('w',encoding='utf-8-sig',newline='')as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
(H/'MONTH61_ACCEPTED_INDEX.json').write_text(json.dumps({'selected_sources':shared_month_ids,'entries':list(monthly.values()),'coverage_meaning':'shared accepted bucket-years, not finite values for every source/security','consumer_must_select_source_and_version':True},ensure_ascii=False,indent=2))
(H/'FISCAL162_ACCEPTED_INDEX.json').write_text(json.dumps({'selected_sources':shared_fiscal_ids,'entries':list(fiscal.values()),'coverage_meaning':'shared accepted periods, not all individual values independently recalculated','consumer_must_select_source_and_version':True},ensure_ascii=False,indent=2))
summary={'P1_sources':12,'monthly_sources':5,'fiscal_sources':7,'accepted_monthly_bucket_years':len(monthly),'accepted_fiscal_months':len(fiscal),
 'monthly_gaps':len(monthly_gaps),'fiscal_gaps':len(fiscal_gaps),
 'gap_states':dict(collections.Counter(r['状态']for r in monthly_gaps+fiscal_gaps)),
 'unique_metadata_refs':len(ref_status),'missing_metadata_refs':sum(not v['exists']for v in ref_status.values()),
 'metadata_size_mismatches':sum(v['exists']and v['expected_bytes']is not None and v['expected_bytes']!=v['observed_bytes']for v in ref_status.values()),
 'version_samples':12,'numeric_rechecks':0,'factor_computations':0,'new_remote_fetches':0,
 'adoption':'existing local registered versions; no replacement of official source definitions','P2_not_advanced':True}
(H/'SUMMARY.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
(H/'元数据指针存在性.json').write_text(json.dumps({str(k):v for k,v in ref_status.items()},ensure_ascii=False,indent=2))
simple='\n'.join('| '+r['指标']+' | 本地项目版 | '+('月度共享结果'if r['定义ID']in shared_month_ids else'财报共享结果')+' |'for r in registry)
states='\n'.join('| '+k+' | '+str(v)+' |'for k,v in summary['gap_states'].items())
doc=f'''# P1本地主线：已执行的准备工作

2026年12月5日。主线已定为沿用当前登记的12项Sharadar项目版本，已有通过结果保留复用。OpenAP、JKP作者版只作外部对照候选；本轮不切换主源、不等待新增WRDS权限、不采购。

## 已经做了什么

- 12项都核到已有结果中的实际版本。11项与目录有效版本名一致；High52对应目录明确登记的范围版本，名称差异已有合同依据，不因此重算。
- 建立640个已验收月度股票分组年度和88个已验收财报月份的共享定位索引。只存一次，由5项月度与7项财报指标分别按source_id筛选使用，不给每项重复整理同样的历史。
- 将未见正式完成的384个月度分组年度与104个财报月份列成待处理表，并只检查已知原执行目录里的提交和回执。目录存在、提交存在均不等于验收通过。
- 只对唯一元数据指针检查存在和大小，没有读取或重算历史数值。共{summary['unique_metadata_refs']}个唯一指针，缺失{summary['missing_metadata_refs']}个，大小不符{summary['metadata_size_mismatches']}个；这些检查不替代原验收。

| 指标 | 采用路线 | 复用入口 |
| --- | --- | --- |
{simple}

## 缺口怎样处理

| 已查入口中的状态 | 数量 |
| --- | ---: |
{states}

以上数量是共享任务单位，不是股票数或指标数。未见提交仅指已查的现有责任入口，不断言所有目录都不存在零散产物。部分任务可能受原暂停或失败影响，必须沿原责任入口核剩余量，不能重新启动旧进程或从头算。

## 已经可以自主确定的规则

1. 保留旧数据源、冻结参数、实际版本和原容差。High52按照登记范围版本读取；不因标签不同自造新版本。
2. 只消费正式通过范围。整月已生成但未验收、部分提交另列，不混入已验收索引。
3. 按精确source_id和component选择。财报raw_exact保留原精确表示，月度raw保留原口径；不直接混成新评分。
4. HELD、SOURCE_NULL和真实0分开。缺失不通过零填变成有效值。
5. 沿用结果自带的signal_available_at及来源时点，不自行把信号提前。严格历史可得性未全验的限制继续保留。
6. 本地主线不需要先解决外部PERMNO身份桥。如果以后明确采用作者数据，再做带有效期的身份对应，不为当前路线增加无用前置工程。

## 下一步与边界

版本选择、共享复用入口和待处理范围已经落地。接下来有价值的是沿原执行入口处理待验收或部分结果，并按冻结规则补真正缺少的范围；这属于恢复检查或计算，本轮没有执行。

进入有效性检验前，还需明确历史时点、完整需要范围、验证规则和保留测试时段。历史可超过五年，但不能用更多年份代替这些条件。

本轮没有联网、取得新面板、登录账号、计算指标、重新独验、生成标签或做回测，也未改变主数据、正式台账或P2。

## 文件

- [12项采用与复用决定](P1采用与复用决定.csv)
- [逐范围待处理清单](P1待处理范围.csv)
- [月度共享索引](MONTH61_ACCEPTED_INDEX.json)
- [财报共享索引](FISCAL162_ACCEPTED_INDEX.json)
'''
(H/'P1推进结果.md').write_text(doc)
(H/'CHECKPOINT.json').write_text(json.dumps({'status':'P1_LOCAL_ROUTE_DECIDED_AND_REUSE_GAPS_INDEXED','summary':summary,
 'actual_version_sample_provenance':['fiscal162.201702.201703/period=201703/bucket=00/facts.parquet:source_id,project_version,source_version,component_id','month61.22.2021/baseline/H1_01/dictionaries.parquet:source'],
 'avoid_duplicate':'Reuse these cached locators and gap records; do not rescan event logs or inventories unless they change. Do not run this builder merely to refresh a date.',
 'resume_boundary':'All computations and independent checking remain paused. Metadata existence is not arithmetic verification.',
 'time':datetime.now(timezone.utc).isoformat()},ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False,indent=2))
