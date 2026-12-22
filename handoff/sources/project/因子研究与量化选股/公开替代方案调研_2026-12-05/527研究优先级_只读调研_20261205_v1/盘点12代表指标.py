"""Inventory existing acceptance records and bounded state columns. No calculators."""
import collections,csv,hashlib,json
from pathlib import Path
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
R=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
C=R/'中控/新中控接手_2026-12-01'
OUT=H/'12代表指标只读盘点_20261205_v1';OUT.mkdir(exist_ok=True)
read_pins={}
def doc(p):
    raw=p.read_bytes();read_pins[str(p)]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()};return json.loads(raw)
factors=[r for r in doc(H/'527项完整证据.json')if r['研究优先级']=='P1']
inv=doc(R/'本地自动流水线_2026-12-03/month61_autonomous_v1/inventory_v2.json')
progress=doc(C/'阶段进度百分比_当前.json')
fi=doc(C/'自动财报162阶段验收索引_v1.json')
log=C/'验收记录.jsonl';raw=log.read_bytes();read_pins[str(log)]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
events=[json.loads(l)for l in raw.splitlines()if l.strip()]
base={f"month61.{r['bucket']:02d}.{r['year']}"for r in inv['rows']if r['route']=='ACCEPTED_EXISTING_NO_RECOMPUTE'}
new={s for r in events for s in r.get('slots',[])if isinstance(s,str)and s.startswith('month61.')}
slots=base|new
assert len(slots)==progress['MONTH61_formal_axis_current']['accepted_bucket_years']==640
year_counts=dict(sorted(collections.Counter(int(s.split('.')[-1])for s in slots).items()))
periods=set(fi['baseline_periods'])
for pair in fi['pairs'].values():periods.update(pair['months'])
assert periods==set(progress['FISCAL162_formal_axis_current']['accepted_periods'])
assert len(periods)==88 and not any(p>='202101'for p in periods)

# Read state columns of two already-accepted small partitions, no numerical values.
fiscal_sample=R/'本地自动流水线_2026-12-03/adapters/runs/fiscal162.201702.201703/period=201703/bucket=00/facts.parquet'
fiscal_states=pq.ParquetFile(fiscal_sample).read(columns=['source_id','state']).to_pylist()
monthly_base=R/'Goal接手推进_2026-12-03/month61_remaining_native/runs/month61.22.2021/baseline/H1_01'
month_commit=doc(monthly_base/'commit.json')
monthly_dicts=pq.ParquetFile(monthly_base/'dictionaries.parquet').read().to_pylist()
src={r['index']:json.loads(r['bytes'])['source_id']for r in monthly_dicts if r['family']=='source'}
labels={r['index']:json.loads(r['bytes'])for r in monthly_dicts if r['family']=='state_label'}
monthly_states=pq.ParquetFile(monthly_base/'facts.parquet').read(columns=['source','state']).to_pylist()
assert 'month61.22.2021'in slots
unaccepted=R/'本地自动流水线_2026-12-03/adapters/runs/fiscal162.201704.201705'
unaccepted_commits={p:doc(unaccepted/f'commit_{p}.json')for p in ['201704','201705']}
assert all(p not in periods for p in unaccepted_commits)

rows=[];bounded={}
for r in factors:
    sid=r['定义ID'];fiscal=r['项目分支']=='FISCAL162'
    counts=collections.Counter(x['state']for x in fiscal_states if x['source_id']==sid)if fiscal else collections.Counter(labels[x['state']]for x in monthly_states if src[x['source']]==sid)
    assert sum(counts.values())>0 and (counts.get('FINITE',0)+counts.get('VALID',0))>0
    bounded[sid]={'partition':str(fiscal_sample if fiscal else monthly_base/'facts.parquet'),'state_counts':dict(counts),'scope':'one bounded existing partition only, not full-history finite coverage'}
    assert fiscal or sid in inv['formal_source_ids']
    public=r['来源']=='OSAP'
    rows.append({'指标':r['中文说明'],'定义ID':sid,
      '本地已经完成':'2010年1月—2017年3月及2020年12月，已正式验收；含缺值状态'if fiscal else'2010—2025年部分股票分组已正式验收；含缺值状态',
      '已生成但未正式验收':'2017年4—5月整批已生成，不计已验收'if fiscal else'本轮未逐项盘点未入账产物，不把未入账当已完成',
      '2021—2025覆盖':'未见正式验收月份'if fiscal else'2021/22/23各37组，2024年36组，2025年35组；每年计划64组',
      '现成组合研究结果':'有，OpenAP官方汇总实际条目'if public else'有，JKP美国官方发布清单',
      '现成逐股数据':'公开文件已有该字段；实际证券月份覆盖和口径未验'if public else'官方授权库候选；需WRDS及CRSP/Compustat，实际权限和表字段未验',
      '主要还缺什么':('补齐需要研究时期的财报指标；核财报可用时间和作者版差异'if fiscal else'补齐所需股票分组；核身份、价格口径及缺值')+('；导入前核公开值覆盖'if public else'；先核授权逐股数据是否可取'),
      '建议下一步':'先核现成逐股值是否适用，决定导入或补算；已通过部分保留'if public else'先核权限；无合适现成值则复用本地结果，仅补缺口',
      '有效性':'尚未检验','外部证据链接':r['现成结果证据URL'],'逐股入口':r['逐股数据入口URL']})
assert len(rows)==12 and len({r['定义ID']for r in rows})==12
with (OUT/'12项代表指标盘点.csv').open('w',encoding='utf-8-sig',newline='')as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

table='\n'.join('| '+' | '.join([r['指标'], '财报历史部分已通过'if r['定义ID']not in inv['formal_source_ids']else'月度历史部分已通过',
 '有公开逐股字段'if r['定义ID'].startswith('OSAP:')else'需核WRDS权限',r['主要还缺什么']])+' |'for r in rows)
text=f'''# 12个代表指标：只读盘点

核查日期：2026年12月5日。只读取已有结果、验收记录和此前取得的公开资料，不运行计算、检查器、收益标签或有效性检验。

用户已明确：为验证指标有效性，可以超出五年。本表保留已有全部历史，不把五年作为上限。2021—2025仅用来展示近期缺口，不是新的研究范围限制。

## 简单结论

12项都有本地实际结果，不能全部从头重算。其中6项找到公开逐股字段，另外6项需要先核WRDS等权限。12项都有外部组合结果证据，但尚不能直接当作我们的选股结论。

| 指标 | 已有本地结果 | 能否用现成逐股数据 | 还缺什么 |
| --- | --- | --- | --- |
{table}

## 表里的“部分已通过”具体是多少？

- **7项财报指标**：现金资产比、毛利润资产比、经营现金流资产比、经营利润资产比、季度收入意外、资产增长、存货增长。正式记录覆盖2010年1月至2017年3月，以及2020年12月，共88个月。另有2017年4—5月的生成结果，尚未正式验收，不混入已通过数量。2021—2025未见正式验收月份，不等于断言所有目录都没有零散产物。
- **5项月度指标**：非流动性、距离一年最高价、月内最大日收益、一年动量、收益偏斜。它们属于同一61项月度任务，2010—2025共640个股票分组年度已入账，计划1024个。2021、2022、2023各完成37/64组，2024完成36/64组，2025完成35/64组。分组大小不同，不能换算成相同比例的股票或有效数值。
- **“通过”含义**：在原定范围完成结构检查及预定数值样本核对，不代表所有输出都是有效数字，也不代表每个数字都独立重算，更不代表因子有效。

## 现成数据怎么用？

- OpenAP的6项：资产增长、存货增长、距离一年最高价、月内最大日收益、一年动量、收益偏斜。已在实际公开文件字段中找到，但还要核具体证券、日期和版本，才能决定是否省去本地计算。
- JKP的6项：非流动性、现金资产比、毛利润资产比、经营现金流资产比、经营利润资产比、季度收入意外。有公开美国组合证据；逐股值需先核WRDS及CRSP、Compustat权限。未登录账户，不推断已经可取。
- 所有12项：他人的组合结果可供外部参考，不能替代我们历史Nasdaq普通股范围的逐股检验。

## 下一步建议

1. 先核6项OpenAP公开字段的实际覆盖和口径，再决定是否采用作者版。
2. 只读核JKP权限是否具备；不购买、不换账户。
3. 根据需要研究的时期列出缺口，优先复用已有通过结果；2017年4—5月保留为待验收。
4. 确定数据版本、检验规则和独立测试时段后，再按后续授权计算或检验。研究时期可超过五年。

当前仍暂停计算。以上是建议顺序，没有启动这些步骤。

## 证据与盘点边界

正式月度覆盖由旧224个已验收分组年度与正式验收日志中的416个新增分组年度去重合并，合计640，与正式进度一致。财报索引中的月份合计88，与正式进度一致。

本轮另外读取一个2017年3月财报小分区，以及一个2021年月度小分区的指标身份与状态列，确认12项均有实际有效数字记录；没有读取数值列或重新计算。样本只证明该分区存在结果，不扩大为全历史有效值覆盖。

只核元数据及有限分区，不全盘重扫、不重算大文件哈希、不替代原验收。更细的逐证券月份有效值覆盖、作者版等价性、严格历史可用时点和有效性仍待验证。

参考：[527项证据说明](../研究优先级与证据说明.md)。完整12行字段、来源入口见[盘点表](12项代表指标盘点.csv)。具体读取证据见[盘点证据](盘点证据.json)。
'''
(OUT/'12项代表指标盘点.md').write_text(text)
unchanged=all(Path(p).stat().st_size==v['bytes']and hashlib.sha256(Path(p).read_bytes()).hexdigest()==v['sha256']for p,v in read_pins.items())
evidence={'date':'2026-12-05 Australia/Melbourne','sources':read_pins,'metadata_sources_unchanged':unchanged,
 'monthly':{'base':len(base),'new':len(new),'union':len(slots),'by_year':year_counts,'scope_source_ids':inv['formal_source_ids'],'slots':sorted(slots)},
 'fiscal':{'accepted_periods':sorted(periods),'unaccepted_produced_periods':list(unaccepted_commits)},'bounded_state_readback':bounded,
 'no_new_factor_calculation':True,'no_new_independent_check':True,'no_labels_or_efficacy':True,'scope_update':'User explicitly allows history beyond five years for efficacy validation; current task remains read-only',
 'unverified':['full per-security finite-value coverage','public stock-month panel completeness','WRDS user access','author/project numerical equivalence','strict point-in-time history','efficacy']}
(OUT/'盘点证据.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2));assert unchanged
print(json.dumps({'rows':len(rows),'monthly_accepted_bucket_years':len(slots),'monthly_by_year':year_counts,'fiscal_months':len(periods),'source_metadata_unchanged':unchanged,'report':str(OUT/'12项代表指标盘点.md')},ensure_ascii=False,indent=2))
